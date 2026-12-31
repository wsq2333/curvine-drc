// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Retain the same budget while consuming a multi-page logical read.
use super::{
    pool::{AttemptError, Pool, Target},
    transport::{Answer, Request},
};
use curvine_model::read_cache::{
    ring::Snapshot,
    wire::Failure::{self, *},
};
use futures::future::BoxFuture;
use std::{sync::Arc, time::Duration};
use tokio::time::{timeout_at, Instant};

pub trait ViewProvider: Send + Sync {
    fn refresh(&self) -> BoxFuture<'_, Result<(Snapshot, Instant), Failure>>;
}

pub struct Router {
    pub pool: Arc<Pool>,
    views: Arc<dyn ViewProvider>,
    timeout: Duration,
}

pub enum Decision {
    Reply(Answer),
    Direct,
}

pub struct AttemptBudget {
    deadline: Instant,
    route: Option<curvine_model::read_cache::RouteKey>,
    refresh_used: bool,
    attempts: u8,
    selected: Option<Target>,
    failed: Option<u32>,
    direct: bool,
}

impl AttemptBudget {
    pub fn new(deadline: Instant) -> Self {
        Self {
            deadline,
            route: None,
            refresh_used: false,
            attempts: 0,
            selected: None,
            failed: None,
            direct: false,
        }
    }
    pub fn deadline(&self) -> Instant {
        self.deadline
    }
    pub fn attempts(&self) -> u8 {
        self.attempts
    }
    pub fn refreshed(&self) -> bool {
        self.refresh_used
    }
}

impl Router {
    pub fn new(pool: Arc<Pool>, views: Arc<dyn ViewProvider>, timeout: Duration) -> Option<Self> {
        if timeout.is_zero() {
            return None;
        }
        Instant::now().checked_add(timeout)?;
        Some(Self {
            pool,
            views,
            timeout,
        })
    }

    async fn refresh(&self, b: &mut AttemptBudget) -> Result<(), Failure> {
        if b.refresh_used {
            return Err(DrcStaleView);
        }
        b.refresh_used = true;
        b.selected = None;
        let (snapshot, until) = timeout_at(b.deadline, self.views.refresh())
            .await
            .map_err(|_| DrcDeadline)??;
        if !self.pool.replace(snapshot, until) {
            return Err(DrcStaleView);
        }
        Ok(())
    }

    pub async fn request(
        &self,
        request: Request<'_>,
        b: &mut AttemptBudget,
    ) -> Result<Decision, Failure> {
        let key = self
            .pool
            .binding()
            .route(request.scope().ok_or(DrcInvalid)?)
            .ok_or(DrcDenied)?;
        if b.route.get_or_insert_with(|| key.clone()) != &key {
            return Err(DrcDenied);
        }
        loop {
            if !self.pool.active() {
                return Err(DrcDenied);
            }
            if Instant::now() >= b.deadline {
                return Err(DrcDeadline);
            }
            if b.direct {
                return Ok(Decision::Direct);
            }
            if b.selected.is_none() {
                let candidates = match self.pool.select(&key) {
                    Err(DrcStaleView) => {
                        self.refresh(b).await?;
                        continue;
                    }
                    other => other?,
                };
                let next = candidates.and_then(|(p, q)| {
                    if Some(p.member.id) == b.failed {
                        q
                    } else {
                        Some(p)
                    }
                });
                let Some(next) = next.filter(|_| b.attempts < 2) else {
                    b.direct = true;
                    return Ok(Decision::Direct);
                };
                b.selected = Some(next);
                b.attempts += 1;
            }
            let t = b.selected.as_ref().ok_or(DrcInvalid)?;
            let end = b
                .deadline
                .min(Instant::now().checked_add(self.timeout).ok_or(DrcInvalid)?);
            match self.pool.once(t, request, end).await {
                Ok(answer) => return Ok(Decision::Reply(answer)),
                Err(AttemptError::Rejected(DrcStaleView)) => {
                    if b.attempts >= 2 {
                        return Err(DrcStaleView);
                    }
                    self.refresh(b).await?;
                }
                Err(AttemptError::Rejected(e)) => return Err(e),
                Err(AttemptError::Unavailable) => {
                    b.failed = Some(t.member.id);
                    b.selected = None;
                    if b.attempts >= 2 {
                        b.direct = true;
                    }
                }
            }
        }
    }
}
#[cfg(all(test, feature = "drc-test-support"))]
mod tests {
    use super::*;
    use crate::read_cache::pool::tests::pair;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Refresh(AtomicUsize);
    impl ViewProvider for Refresh {
        fn refresh(&self) -> BoxFuture<'_, Result<(Snapshot, Instant), Failure>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Box::pin(async {
                Ok((
                    Snapshot {
                        cluster: "c".into(),
                        epoch: 3,
                        members: vec![],
                    },
                    Instant::now() + Duration::from_secs(5),
                ))
            })
        }
    }
    #[tokio::test]
    async fn no_second_backup_and_one_refresh() {
        let (p, t, l, _) = pair().await;
        let provider = Arc::new(Refresh(AtomicUsize::new(0)));
        let r = Router::new(p.clone(), provider.clone(), Duration::from_secs(2)).unwrap();
        let scope = p.binding().scope("p").unwrap();
        let mut q = t.member.clone();
        let l2 = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        q.id = 2;
        q.endpoint = l2.local_addr().unwrap();
        let until = Instant::now() + Duration::from_secs(5);
        assert!(p.replace(
            Snapshot {
                cluster: "c".into(),
                epoch: 2,
                members: vec![t.member, q]
            },
            until
        ));
        drop((l, l2));
        let mut b = AttemptBudget::new(until);
        assert!(matches!(
            r.request(Request::Stat(&scope), &mut b).await,
            Ok(Decision::Direct)
        ));
        assert_eq!(b.attempts(), 2);
        assert_eq!(provider.0.load(Ordering::Relaxed), 0);
        let mut expired = AttemptBudget::new(Instant::now());
        assert!(matches!(
            r.request(Request::Stat(&scope), &mut expired).await,
            Err(DrcDeadline)
        ));
        assert_eq!(expired.attempts(), 0);
        r.refresh(&mut b).await.unwrap();
        assert_eq!(r.refresh(&mut b).await, Err(DrcStaleView));
        assert_eq!(provider.0.load(Ordering::Relaxed), 1);
        assert_eq!(b.attempts(), 2);
        p.revoke();
        assert!(matches!(
            r.request(Request::Stat(&scope), &mut b).await,
            Err(DrcDenied)
        ));
    }

    #[tokio::test]
    async fn authenticated_failures_are_not_transport_failover() {
        use curvine_io::DataSlice;
        use curvine_proto::{DrcError, DrcStatRequest, DrcStatResponse};
        use curvine_rpc::{
            message::ResponseStatus,
            read_cache::frame::{self, Frame, STAT},
        };
        use prost::Message as _;
        for code in [
            DrcDenied,
            DrcChanged,
            DrcInvalid,
            DrcBusy,
            DrcThrottled,
            DrcOriginUnavailable,
            DrcNotFound,
            DrcStaleView,
        ] {
            let (p, _, l, s) = pair().await;
            let provider = Arc::new(Refresh(AtomicUsize::new(0)));
            let router = Router::new(p.clone(), provider.clone(), Duration::from_secs(2)).unwrap();
            let scope = p.binding().scope("p").unwrap();
            let server = async {
                let mut f = Frame::new(s.accept(l.accept().await.unwrap().0).await.unwrap());
                let req = f.receive(|_, _, _| Ok(())).await.unwrap();
                let r = DrcStatResponse {
                    request: Some(DrcStatRequest::decode(req.header_bytes().unwrap()).unwrap()),
                    error: Some(DrcError {
                        code: Some(code as i32),
                    }),
                    ..Default::default()
                };
                let msg = frame::message(
                    STAT,
                    req.req_id(),
                    ResponseStatus::Error,
                    &r.encode_to_vec(),
                    DataSlice::Empty,
                )
                .unwrap();
                f.send(&msg).await.unwrap();
            };
            let mut b = AttemptBudget::new(p.expires());
            let (result, _) = tokio::join!(router.request(Request::Stat(&scope), &mut b), server);
            if code == DrcStaleView {
                assert!(matches!(result, Ok(Decision::Direct)));
                assert!(b.refreshed());
            } else {
                assert!(matches!(result,Err(e) if e==code));
                assert!(!b.refreshed());
            }
            assert_eq!(b.attempts(), 1);
            assert_eq!(p.usage(), (0, 0, 0));
        }
    }
}
