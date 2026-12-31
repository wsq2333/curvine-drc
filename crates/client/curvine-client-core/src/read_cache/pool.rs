// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! A pool belongs to one authenticated subject, authorization lifetime,
//! protocol and immutable binding. Connections never migrate between pools.
use curvine_model::read_cache::{
    ring::{Member, Ring, Snapshot},
    wire::{
        Binding,
        Failure::{self, *},
    },
    RouteKey,
};
use curvine_rpc::read_cache::{
    auth::{ClientAuth, Peer},
    frame::Frame,
};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{timeout_at, Instant},
};

#[derive(Clone)]
pub struct Target {
    pub epoch: u64,
    pub member: Member,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum AttemptError {
    Unavailable,
    Rejected(Failure),
}

pub struct Limits {
    pub connections: usize,
    pub idle: usize,
    pub idle_time: Duration,
    pub bytes: usize,
}

struct State {
    ring: Ring,
    until: Instant,
    idle: Vec<Lease>,
}

pub struct Pool {
    binding: Binding,
    auth: ClientAuth,
    expires: Instant,
    revoked: AtomicBool,
    state: Mutex<State>,
    slots: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    limits: Limits,
    reaper: tokio::task::AbortHandle,
}

pub struct Lease {
    pool: Weak<Pool>,
    target: Target,
    pub frame: Frame,
    pub sequence: i64,
    until: Instant,
    _slot: OwnedSemaphorePermit,
}

impl Pool {
    pub fn new(
        binding: Binding,
        auth: ClientAuth,
        expires: Instant,
        snapshot: Snapshot,
        view_until: Instant,
        limits: Limits,
    ) -> Option<Arc<Self>> {
        if !binding.valid()
            || binding.cluster != snapshot.cluster
            || limits.connections == 0
            || limits.idle > limits.connections
            || limits.idle_time.is_zero()
            || limits.connections.max(limits.bytes) > Semaphore::MAX_PERMITS
        {
            return None;
        }
        let ring = Ring::new(snapshot)?;
        let expires = expires.min(auth.identity().expires);
        let interval = limits.idle_time.min(Duration::from_secs(1));
        Instant::now().checked_add(limits.idle_time)?;
        Some(Arc::new_cyclic(|weak: &Weak<Self>| {
            let w = weak.clone();
            let reaper = tokio::spawn(async move {
                loop {
                    tokio::time::sleep(interval).await;
                    let Some(owner) = w.upgrade() else { break };
                    let mut state = owner.state.lock().unwrap();
                    let now = Instant::now();
                    state.idle.retain(|l| l.until > now && l.frame.valid());
                }
            })
            .abort_handle();
            Self {
                binding,
                auth,
                expires,
                revoked: AtomicBool::new(false),
                state: Mutex::new(State {
                    ring,
                    until: view_until,
                    idle: Vec::new(),
                }),
                slots: Arc::new(Semaphore::new(limits.connections)),
                bytes: Arc::new(Semaphore::new(limits.bytes)),
                limits,
                reaper,
            }
        }))
    }
    pub fn binding(&self) -> &Binding {
        &self.binding
    }
    pub fn active(&self) -> bool {
        Instant::now() < self.expires && !self.revoked.load(Ordering::Acquire)
    }
    pub fn expires(&self) -> Instant {
        self.expires
    }
    pub fn revoke(&self) {
        self.revoked.store(true, Ordering::Release);
        self.state.lock().unwrap().idle.clear();
    }
    pub fn replace(&self, next: Snapshot, until: Instant) -> bool {
        let mut s = self.state.lock().unwrap();
        if until <= Instant::now() || !s.ring.replace(next) {
            return false;
        }
        s.until = until;
        s.idle.clear();
        true
    }
    pub fn select(&self, route: &RouteKey) -> Result<Option<(Target, Option<Target>)>, Failure> {
        if !self.active() {
            return Err(DrcDenied);
        }
        let s = self.state.lock().unwrap();
        if Instant::now() >= s.until {
            return Err(DrcStaleView);
        }
        let target = |m: &Member| Target {
            epoch: s.ring.epoch(),
            member: m.clone(),
        };
        Ok(s.ring
            .select(route)
            .map(|(p, q)| (target(p), q.map(target))))
    }
    fn current(&self, s: &State, t: &Target) -> bool {
        self.active()
            && Instant::now() < s.until
            && s.ring.is_current(&self.binding.cluster, t.epoch, &t.member)
    }
    pub fn is_current(&self, t: &Target) -> bool {
        self.current(&self.state.lock().unwrap(), t)
    }
    pub fn reserve(&self, n: u32) -> Result<OwnedSemaphorePermit, Failure> {
        self.bytes
            .clone()
            .try_acquire_many_owned(n)
            .map_err(|_| DrcBusy)
    }
    pub fn usage(&self) -> (usize, usize, usize) {
        (
            self.limits.connections - self.slots.available_permits(),
            self.state.lock().unwrap().idle.len(),
            self.limits.bytes - self.bytes.available_permits(),
        )
    }
    pub async fn checkout(
        self: &Arc<Self>,
        t: &Target,
        deadline: Instant,
    ) -> Result<Lease, AttemptError> {
        use AttemptError::*;
        if !self.active() {
            return Err(Rejected(DrcDenied));
        }
        if deadline <= Instant::now() {
            return Err(Rejected(DrcDeadline));
        }
        let idle = {
            let mut s = self.state.lock().unwrap();
            if !self.current(&s, t) {
                return Err(Rejected(DrcStaleView));
            }
            s.idle
                .retain(|l| l.until > Instant::now() && l.frame.valid());
            s.idle
                .iter()
                .position(|l| l.target.member == t.member)
                .map(|idx| s.idle.swap_remove(idx))
        };
        if let Some(mut lease) = idle {
            if lease.frame.idle() {
                return Ok(lease);
            }
        }
        if self.slots.available_permits() == 0 {
            let old = self.state.lock().unwrap().idle.pop();
            drop(old);
        }
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Rejected(DrcBusy))?;
        let endpoint = t.member.endpoint;
        let peer = Peer::Worker {
            cluster: self.binding.cluster.clone(),
            id: t.member.id,
            session: t.member.session,
            endpoint,
        };
        let socket = timeout_at(deadline, TcpStream::connect(endpoint))
            .await
            .map_err(|_| Unavailable)?
            .map_err(|_| Unavailable)?;
        let channel = timeout_at(deadline, self.auth.connect(socket, &peer))
            .await
            .map_err(|_| Rejected(DrcDeadline))?
            .map_err(|_| Rejected(DrcDenied))?;
        if !self.is_current(t) {
            return Err(Rejected(DrcDenied));
        }
        Ok(Lease {
            pool: Arc::downgrade(self),
            target: t.clone(),
            frame: Frame::new(channel),
            sequence: 0,
            until: deadline,
            _slot: slot,
        })
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.reaper.abort();
    }
}

impl Lease {
    /// Dropping a lease always closes it. Only a fully validated exchange returns it.
    pub fn release(mut self) {
        let Some(pool) = self.pool.upgrade() else {
            return;
        };
        if !self.frame.idle() {
            return;
        }
        let mut s = pool.state.lock().unwrap();
        if !pool.current(&s, &self.target) || s.idle.len() >= pool.limits.idle {
            return;
        }
        self.until = (Instant::now() + pool.limits.idle_time)
            .min(pool.expires)
            .min(s.until)
            .min(self.frame.expires());
        s.idle.push(self);
    }
}

#[cfg(all(test, feature = "drc-test-support"))]
pub(super) mod tests {
    use super::*;
    use curvine_rpc::read_cache::{auth::ServerAuth, fixture::directory};
    use tokio::net::TcpListener;

    pub async fn pair() -> (Arc<Pool>, Target, TcpListener, ServerAuth) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let worker = Peer::Worker {
            cluster: "c".into(),
            id: 1,
            session: 1,
            endpoint,
        };
        let end = Instant::now() + Duration::from_secs(30);
        let mut credentials = directory(vec![worker, Peer::Reader("r".into())], end);
        let auth = ClientAuth::new(
            credentials.pop().unwrap(),
            "worker.invalid".try_into().unwrap(),
        )
        .unwrap();
        let server = ServerAuth::new(credentials.pop().unwrap()).unwrap();
        let binding = Binding {
            cluster: "c".into(),
            domain: "d".into(),
            mount_id: 1,
            generation: 1,
            mapping_id: "alias".into(),
            block_size: 8 << 20,
            page_size: 4 << 20,
        };
        let member = Member {
            id: 1,
            endpoint,
            session: 1,
            weight: 1,
            ready: true,
            protocol: 1,
        };
        let snapshot = Snapshot {
            cluster: "c".into(),
            epoch: 1,
            members: vec![member.clone()],
        };
        let pool = Pool::new(
            binding,
            auth,
            end,
            snapshot,
            end,
            Limits {
                connections: 1,
                idle: 1,
                idle_time: Duration::from_secs(5),
                bytes: 4 << 20,
            },
        )
        .unwrap();
        (pool, Target { epoch: 1, member }, listener, server)
    }

    #[tokio::test]
    async fn only_explicit_return_reuses_current_session() {
        let (p, t, l, s) = pair().await;
        let end = Instant::now() + Duration::from_secs(5);
        let (lease, server) = tokio::join!(p.checkout(&t, end), async {
            s.accept(l.accept().await.unwrap().0).await
        });
        let _server = server.unwrap();
        let mut lease = lease.unwrap();
        assert!(matches!(
            p.checkout(&t, end).await,
            Err(AttemptError::Rejected(DrcBusy))
        ));
        lease.sequence = 9;
        lease.release();
        assert_eq!(p.usage(), (1, 1, 0));
        let lease = p.checkout(&t, end).await.unwrap();
        assert_eq!(lease.sequence, 9);
        assert!(p.replace(
            Snapshot {
                cluster: "c".into(),
                epoch: 2,
                members: vec![]
            },
            end
        ));
        lease.release();
        assert_eq!(p.usage(), (0, 0, 0));
        assert!(matches!(
            p.checkout(&t, end).await,
            Err(AttemptError::Rejected(DrcStaleView))
        ));
        p.revoke();
        assert!(matches!(
            p.checkout(&t, end).await,
            Err(AttemptError::Rejected(DrcDenied))
        ));
    }

    #[tokio::test]
    async fn borrower_does_not_keep_owner_alive() {
        let (p, t, l, s) = pair().await;
        let end = Instant::now() + Duration::from_secs(5);
        let (lease, server) = tokio::join!(p.checkout(&t, end), async {
            s.accept(l.accept().await.unwrap().0).await
        });
        let weak = Arc::downgrade(&p);
        drop(p);
        lease.unwrap().release();
        assert!(weak.upgrade().is_none());
        let mut peer = Frame::new(server.unwrap());
        timeout_at(end, peer.disconnected()).await.unwrap();
    }
}
