// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Validate the entire response binding before allocating the raw page.
use super::pool::{
    AttemptError::{self, *},
    Pool, Target,
};
use bytes::Bytes;
use curvine_io::DataSlice;
use curvine_model::read_cache::wire::{
    Binding,
    Failure::{self, *},
};
use curvine_proto::{
    DrcError, DrcPage, DrcReadPageRequest, DrcReadPageResponse, DrcScope, DrcStatRequest,
    DrcStatResponse, DrcTarget,
};
use curvine_rpc::{
    message::ResponseStatus,
    read_cache::frame::{self, PAGE, STAT},
};
use prost::Message as _;
use std::{io, sync::Arc, time::Duration};
use tokio::{
    sync::OwnedSemaphorePermit,
    time::{timeout_at, Instant},
};

#[derive(Clone, Copy)]
pub enum Request<'a> {
    Stat(&'a DrcScope),
    Page(&'a DrcPage),
}
impl Request<'_> {
    pub fn scope(&self) -> Option<&DrcScope> {
        match self {
            Self::Stat(s) => Some(s),
            Self::Page(p) => p.object.as_ref()?.scope.as_ref(),
        }
    }
}

pub enum Answer {
    Stat {
        length: u64,
        modified_ms: Option<i64>,
        etag: Option<String>,
        expires: Instant,
    },
    Page(Bytes),
}

struct Buffer {
    bytes: Bytes,
    _permit: OwnedSemaphorePermit,
}
impl AsRef<[u8]> for Buffer {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
pub fn charged(bytes: Bytes, permit: OwnedSemaphorePermit) -> Result<Bytes, Failure> {
    if bytes.len() != permit.num_permits() {
        return Err(DrcInvalid);
    }
    Ok(Bytes::from_owner(Buffer {
        bytes,
        _permit: permit,
    }))
}

fn bad() -> io::Error {
    io::ErrorKind::InvalidData.into()
}
fn classify(e: io::Error) -> AttemptError {
    use io::ErrorKind::*;
    match e.kind() {
        UnexpectedEof | ConnectionAborted | ConnectionReset | BrokenPipe | TimedOut
        | NotConnected => Unavailable,
        PermissionDenied => Rejected(DrcDenied),
        _ => Rejected(DrcInvalid),
    }
}
fn error(e: Option<DrcError>, status: ResponseStatus, len: usize) -> io::Result<Option<Failure>> {
    match (e, status) {
        (None, ResponseStatus::Success) => Ok(None),
        (Some(e), ResponseStatus::Error) if len == 0 => {
            let code = e
                .code
                .and_then(Failure::from_i32)
                .filter(|v| *v != DrcUndefined)
                .ok_or_else(bad)?;
            Ok(Some(code))
        }
        _ => Err(bad()),
    }
}

enum Wire {
    Stat(DrcStatRequest),
    Page(DrcReadPageRequest, u32),
}
impl Wire {
    fn validate(
        &self,
        b: &Binding,
        status: ResponseStatus,
        h: &[u8],
        n: usize,
        start: Instant,
    ) -> io::Result<Result<Answer, Failure>> {
        match self {
            Self::Stat(request) => {
                let r = DrcStatResponse::decode(h).map_err(|_| bad())?;
                if r.request.as_ref() != Some(request) || n != 0 {
                    return Err(bad());
                }
                if let Some(e) = error(r.error, status, n)? {
                    if r.length.is_some()
                        || r.modified_ms.is_some()
                        || r.valid_ms.is_some()
                        || r.etag.is_some()
                    {
                        return Err(bad());
                    }
                    return Ok(Err(e));
                }
                let length = r.length.ok_or_else(bad)?;
                if length > 0 && length <= b.block_size {
                    b.page(
                        &curvine_proto::DrcObject {
                            scope: request.scope.clone(),
                            length: Some(length),
                            etag: r.etag.clone(),
                        },
                        0,
                    )
                    .ok_or_else(bad)?;
                } else if r.etag.is_some() {
                    return Err(bad());
                }
                let expires = start
                    .checked_add(Duration::from_millis(r.valid_ms.ok_or_else(bad)?))
                    .ok_or_else(bad)?;
                if expires <= Instant::now() {
                    return Ok(Err(DrcDeadline));
                }
                Ok(Ok(Answer::Stat {
                    length,
                    modified_ms: r.modified_ms,
                    etag: r.etag,
                    expires,
                }))
            }
            Self::Page(request, length) => {
                let r = DrcReadPageResponse::decode(h).map_err(|_| bad())?;
                if r.request.as_ref() != Some(request) {
                    return Err(bad());
                }
                if let Some(e) = error(r.error, status, n)? {
                    return Ok(Err(e));
                }
                if n != *length as usize {
                    return Err(bad());
                }
                Ok(Ok(Answer::Page(Bytes::new())))
            }
        }
    }
}

impl Pool {
    pub async fn once(
        self: &Arc<Self>,
        t: &Target,
        request: Request<'_>,
        deadline: Instant,
    ) -> Result<Answer, AttemptError> {
        let deadline = deadline.min(self.expires());
        let b = self.binding();
        if request.scope().and_then(|s| b.route(s)).is_none() {
            return Err(Rejected(DrcDenied));
        }
        let mut lease = self.checkout(t, deadline).await?;
        let deadline = deadline.min(lease.frame.expires());
        if !self.is_current(t) {
            return Err(Rejected(DrcStaleView));
        }
        let start = Instant::now();
        let ms = deadline
            .saturating_duration_since(start)
            .as_millis()
            .min(30000) as u64;
        if ms == 0 {
            return Err(Rejected(DrcDeadline));
        }
        let target = Some(DrcTarget {
            version: Some(1),
            worker_id: Some(t.member.id),
            session: Some(t.member.session),
            epoch: Some(t.epoch),
            remaining_ms: Some(ms),
        });
        let (code, wire, header, permit) = match request {
            Request::Stat(scope) => {
                let r = DrcStatRequest {
                    target,
                    scope: Some(scope.clone()),
                };
                let bytes = r.encode_to_vec();
                (STAT, Wire::Stat(r), bytes, None)
            }
            Request::Page(page) => {
                let range = b.range(page).ok_or(Rejected(DrcInvalid))?;
                let len = (range.end - range.start) as u32;
                let r = DrcReadPageRequest {
                    target,
                    page: Some(page.clone()),
                };
                let bytes = r.encode_to_vec();
                (
                    PAGE,
                    Wire::Page(r, len),
                    bytes,
                    Some(self.reserve(len).map_err(Rejected)?),
                )
            }
        };
        let id = lease.sequence.checked_add(1).ok_or(Rejected(DrcInvalid))?;
        lease.sequence = id;
        let msg = frame::message(
            code,
            id,
            ResponseStatus::Undefined,
            &header,
            DataSlice::Empty,
        )
        .map_err(classify)?;
        let mut outcome = None;
        let response = timeout_at(deadline, async {
            lease.frame.send(&msg).await?;
            lease
                .frame
                .receive(|p, h, n| {
                    if p.code != code || p.req_id != id {
                        return Err(bad());
                    }
                    outcome = Some(wire.validate(b, p.status.1, h, n, start)?);
                    Ok(())
                })
                .await
        })
        .await
        .map_err(|_| Unavailable)?
        .map_err(classify)?;
        let mut answer = outcome.ok_or(Rejected(DrcInvalid))?.map_err(Rejected)?;
        if !self.active() || Instant::now() >= lease.frame.expires() {
            return Err(Rejected(DrcDenied));
        }
        if Instant::now() >= deadline {
            return Err(Rejected(DrcDeadline));
        }
        if !self.is_current(t) {
            return Err(Rejected(DrcStaleView));
        }
        if let Some(permit) = permit {
            answer = Answer::Page(charged(response.data.to_bytes(), permit).map_err(Rejected)?);
        }
        lease.release();
        Ok(answer)
    }
}

#[cfg(all(test, feature = "drc-test-support"))]
mod tests {
    use super::*;
    use crate::read_cache::pool::tests::pair;
    use curvine_rpc::read_cache::frame::Frame;
    #[tokio::test]
    async fn wrong_correlation_is_terminal_and_drops_connection() {
        let (pool, t, l, auth) = pair().await;
        let scope = pool.binding().scope("p").unwrap();
        let server = async {
            let mut f = Frame::new(auth.accept(l.accept().await.unwrap().0).await.unwrap());
            let req = f.receive(|_, _, _| Ok(())).await.unwrap();
            let msg = frame::message(
                STAT,
                req.req_id() + 1,
                ResponseStatus::Success,
                b"bad",
                DataSlice::Empty,
            )
            .unwrap();
            f.send(&msg).await.unwrap();
        };
        let (r, _) = tokio::join!(pool.once(&t, Request::Stat(&scope), pool.expires()), server);
        assert!(matches!(r, Err(Rejected(DrcInvalid))));
        assert_eq!(pool.usage(), (0, 0, 0));
    }

    #[tokio::test]
    async fn validate_page_echo_size_and_unknown_error() {
        let (p, _, _, _) = pair().await;
        let req = DrcReadPageRequest::default();
        let wire = Wire::Page(req.clone(), 4);
        let mut r = DrcReadPageResponse {
            request: Some(req),
            error: None,
        };
        let check = |r: &DrcReadPageResponse, n, status| {
            wire.validate(p.binding(), status, &r.encode_to_vec(), n, Instant::now())
        };
        assert!(check(&r, 4, ResponseStatus::Success).is_ok());
        assert!(check(&r, 3, ResponseStatus::Success).is_err());
        r.error = Some(DrcError { code: Some(1234) });
        assert!(check(&r, 0, ResponseStatus::Error).is_err());
        r.error = Some(DrcError {
            code: Some(DrcChanged as i32),
        });
        assert!(matches!(
            check(&r, 0, ResponseStatus::Error),
            Ok(Err(DrcChanged))
        ));
        r.request = None;
        assert!(check(&r, 0, ResponseStatus::Error).is_err());
    }

    #[tokio::test]
    async fn cancelling_mid_frame_discards_the_socket() {
        let (pool, t, l, auth) = pair().await;
        let scope = pool.binding().scope("p").unwrap();
        let end = Instant::now() + Duration::from_secs(3);
        let mut server = {
            let exchange = pool.once(&t, Request::Stat(&scope), end);
            tokio::pin!(exchange);
            let serve = async {
                let mut f = Frame::new(auth.accept(l.accept().await.unwrap().0).await.unwrap());
                let req = f.receive(|_, _, _| Ok(())).await.unwrap();
                let msg = frame::message(
                    STAT,
                    req.req_id(),
                    ResponseStatus::Success,
                    b"partial",
                    DataSlice::Empty,
                )
                .unwrap();
                f.send_prefix(&msg, 23).await.unwrap();
                f
            };
            let f = tokio::select! {f=serve=>f,_=&mut exchange=>panic!("early response")};
            assert!(futures::poll!(&mut exchange).is_pending());
            f
        };
        timeout_at(end, server.disconnected()).await.unwrap();
        assert_eq!(pool.usage(), (0, 0, 0));
    }
}
