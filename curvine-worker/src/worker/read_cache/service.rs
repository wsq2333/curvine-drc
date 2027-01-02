// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Dedicated read-only dispatch. Nothing here creates a listener or looks up
//! an object through the Master, BlockStore or Transfer.
use super::{
    budget::Budget,
    flight::Subscription,
    page::Pages,
    stat::{Metadata, Stats},
};
use curvine_model::read_cache::{
    wire::{
        valid_target, Binding,
        Failure::{self, *},
    },
    PageKey,
};
use curvine_proto::{DrcPage, DrcScope, DrcTarget};
use curvine_rpc::read_cache::auth::Peer;
use curvine_ufs_opendal::read_cache::PageSource;
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::time::Instant;

pub struct Grant {
    pub subject: String,
    pub expires: Instant,
}

pub struct Mount {
    pub source: Arc<PageSource>,
    pub binding: Binding,
    pub grants: Vec<Grant>,
}

pub struct Partition {
    mount: Mount,
    pub stats: Stats,
    pub pages: Pages,
}

#[cfg(feature = "drc-test-support")]
#[derive(Default)]
pub struct Faults {
    pub cut: AtomicBool,
    pub pause: AtomicBool,
    pub pause_stop: AtomicBool,
    pub pause_wait: AtomicBool,
    pub pause_dispatch: AtomicBool,
    pub stopped: tokio::sync::Notify,
    pub drain: tokio::sync::Notify,
    pub paused: tokio::sync::Notify,
    pub resume: tokio::sync::Notify,
}

pub struct Service {
    #[cfg(target_os = "linux")]
    storage: Option<Arc<super::store::Storage>>,
    #[cfg(feature = "drc-test-support")]
    pub faults: Faults,
    pub(crate) budget: Arc<Budget>,
    pub(crate) worker: Peer,
    epoch: u64,
    partitions: Vec<Partition>,
    live: AtomicBool,
    pub(super) stop: tokio::sync::watch::Sender<bool>,
}

pub struct PageReply {
    pub data: bytes::Bytes,
    pub(super) target: DrcTarget,
    pub(super) scope: DrcScope,
    _hold: Subscription<PageKey, bytes::Bytes>,
}

impl Service {
    pub fn new(
        worker: Peer,
        epoch: u64,
        mounts: Vec<Mount>,
        budget: Arc<Budget>,
        ttl: Duration,
        load_limit: Duration,
    ) -> Option<Self> {
        let Peer::Worker {
            cluster,
            id,
            session,
            ..
        } = &worker
        else {
            return None;
        };
        if epoch == 0 || *id == 0 || *session == 0 || mounts.is_empty() {
            return None;
        }
        let mut seen = std::collections::HashSet::new();
        let mut partitions = Vec::new();
        for m in mounts {
            let b = &m.binding;
            if b.cluster != *cluster
                || m.source
                    .mount()
                    .binding(&b.mapping_id, b.page_size)
                    .as_ref()
                    != Some(b)
                || !seen.insert((b.mount_id, b.domain.clone()))
                || m.grants.is_empty()
            {
                return None;
            }
            let mut subjects = std::collections::HashSet::new();
            if m.grants
                .iter()
                .any(|g| g.subject.is_empty() || !subjects.insert(g.subject.clone()))
            {
                return None;
            }
            partitions.push(Partition {
                stats: Stats::new(m.source.clone(), budget.clone(), 1024, ttl, load_limit)?,
                pages: Pages::new(m.source.clone(), budget.clone(), load_limit),
                mount: m,
            });
        }
        Some(Self {
            budget,
            worker,
            epoch,
            partitions,
            #[cfg(feature = "drc-test-support")]
            faults: Faults::default(),
            #[cfg(target_os = "linux")]
            storage: None,
            live: AtomicBool::new(true),
            stop: tokio::sync::watch::channel(false).0,
        })
    }

    /// Consumes a fresh service. Run on the startup thread before accepting
    /// connections. Recovery performs synchronous filesystem checks.
    #[cfg(target_os = "linux")]
    pub fn with_storage(mut self, opts: super::store::StoreOptions) -> std::io::Result<Self> {
        let fail = || std::io::Error::from(std::io::ErrorKind::InvalidInput);
        let Peer::Worker { cluster, id, .. } = &self.worker else {
            return Err(fail());
        };
        if !self.active()
            || self.storage.is_some()
            || opts.volume.worker != *id
            || opts.volume.cluster != *cluster
        {
            return Err(fail());
        }
        let mut grants = vec![];
        for p in &self.partitions {
            let size = p.mount.binding.page_size;
            let minimum = opts
                .limits
                .retained_bytes
                .checked_add(2 * size as usize)
                .ok_or_else(fail)?;
            if !self.budget.bytes.can_fit(minimum) {
                return Err(fail());
            }
            let until = p
                .mount
                .grants
                .iter()
                .map(|g| g.expires)
                .max()
                .ok_or_else(fail)?;
            if until <= Instant::now() {
                return Err(fail());
            }
            grants.push((p.mount.source.clone(), size, until));
        }
        let storage = super::store::Storage::open(
            opts,
            Arc::new(move |k| {
                let o = k.object();
                grants.iter().any(|(source, size, until)| {
                    if Instant::now() >= *until {
                        return false;
                    }
                    let number = k.range().start / u64::from(*size);
                    source
                        .mount()
                        .object(o.route(), o.length(), o.etag())
                        .and_then(|obj| obj.page(*size, number))
                        .as_ref()
                        == Some(k)
                })
            }),
        )?;
        for p in &mut self.partitions {
            p.pages.attach(storage.clone());
        }
        self.storage = Some(storage);
        Ok(self)
    }

    fn storage_ready(&self) -> bool {
        #[cfg(target_os = "linux")]
        if let Some(s) = &self.storage {
            return s.ready();
        }
        true
    }

    #[cfg(all(feature = "drc-test-support", target_os = "linux"))]
    pub fn probe(&self) -> Option<Arc<super::store::Probe>> {
        self.storage.as_ref()?.probe()
    }
    pub fn budget(&self) -> &Arc<Budget> {
        &self.budget
    }
    pub fn worker(&self) -> &Peer {
        &self.worker
    }
    pub fn active(&self) -> bool {
        self.live.load(Ordering::Acquire) && self.storage_ready()
    }
    pub fn partition(&self, b: &Binding) -> Option<&Partition> {
        self.partitions.iter().find(|p| &p.mount.binding == b)
    }

    pub fn authorize(
        &self,
        peer: &Peer,
        t: &DrcTarget,
        scope: &DrcScope,
    ) -> Result<(&Partition, Instant), Failure> {
        if !self.active() {
            return Err(DrcCancelled);
        }
        self.delivery(peer, t, scope)
    }

    // Storage health gates admission only. A real shutdown closes accepting
    // before it clears live, so both lifecycle flags must still be checked.
    pub(super) fn delivery(
        &self,
        peer: &Peer,
        t: &DrcTarget,
        scope: &DrcScope,
    ) -> Result<(&Partition, Instant), Failure> {
        if !self.live.load(Ordering::Acquire) {
            return Err(DrcCancelled);
        }
        #[cfg(target_os = "linux")]
        if self.storage.as_ref().is_some_and(|s| !s.accepting()) {
            return Err(DrcCancelled);
        }
        if !valid_target(t) {
            return Err(DrcInvalid);
        }
        let (Peer::Reader(subject), Peer::Worker { id, session, .. }) = (peer, &self.worker) else {
            return Err(DrcDenied);
        };
        if t.worker_id != Some(*id) || t.session != Some(*session) {
            return Err(DrcDenied);
        }
        let p = self
            .partitions
            .iter()
            .find(|p| p.mount.binding.route(scope).is_some())
            .ok_or(DrcDenied)?;
        let grant = p
            .mount
            .grants
            .iter()
            .find(|g| g.subject == *subject && Instant::now() < g.expires)
            .ok_or(DrcDenied)?;
        if t.epoch != Some(self.epoch) {
            return Err(DrcStaleView);
        }
        Ok((p, grant.expires))
    }

    pub async fn handle_stat(
        &self,
        peer: &Peer,
        t: &DrcTarget,
        scope: &DrcScope,
        deadline: Instant,
    ) -> Result<Arc<Metadata>, Failure> {
        let (p, expires) = self.authorize(peer, t, scope)?;
        let route = p.mount.binding.route(scope).ok_or(DrcDenied)?;
        p.mount.source.mount().source(&route).ok_or(DrcDenied)?;
        let meta = p.stats.stat(&route, deadline.min(expires)).await;
        self.authorize(peer, t, scope)?;
        meta
    }

    pub async fn handle_page(
        &self,
        peer: &Peer,
        t: &DrcTarget,
        page: &DrcPage,
        deadline: Instant,
    ) -> Result<PageReply, Failure> {
        let desc = page.object.as_ref().ok_or(DrcInvalid)?;
        let scope = desc.scope.as_ref().ok_or(DrcInvalid)?;
        let (p, expires) = self.authorize(peer, t, scope)?;
        let deadline = deadline.min(expires);
        let b = &p.mount.binding;
        let range = b.range(page).ok_or(DrcInvalid)?;
        let route = b.route(scope).ok_or(DrcDenied)?;
        let object = p
            .mount
            .source
            .mount()
            .object(
                &route,
                desc.length.ok_or(DrcInvalid)?,
                desc.etag.as_deref().ok_or(DrcInvalid)?,
            )
            .ok_or(DrcInvalid)?;
        let meta = self.handle_stat(peer, t, scope, deadline).await?;
        if meta.value.object.as_ref() != Some(&object) {
            return Err(DrcChanged);
        }
        let key = object
            .page(b.page_size, page.number.ok_or(DrcInvalid)?)
            .ok_or(DrcInvalid)?;
        if key.range() != range {
            return Err(DrcInvalid);
        }
        self.authorize(peer, t, scope)?;
        if Instant::now() >= deadline {
            return Err(DrcDeadline);
        }
        let mut hold = p.pages.read_or_join(key)?;
        let result = hold.wait(deadline).await;
        #[cfg(feature = "drc-test-support")]
        if result.is_ok() && self.faults.pause_wait.swap(false, Ordering::AcqRel) {
            self.faults.paused.notify_one();
            tokio::time::timeout_at(deadline, self.faults.resume.notified())
                .await
                .map_err(|_| DrcDeadline)?;
        }
        self.delivery(peer, t, scope)?;
        if Instant::now() >= deadline {
            return Err(DrcDeadline);
        }
        Ok(PageReply {
            target: t.clone(),
            scope: scope.clone(),
            data: result?,
            _hold: hold,
        })
    }

    pub async fn shutdown(&self) {
        #[cfg(target_os = "linux")]
        if let Some(s) = &self.storage {
            s.stop();
            #[cfg(feature = "drc-test-support")]
            if self.faults.pause_stop.swap(false, Ordering::AcqRel) {
                self.faults.stopped.notify_one();
                self.faults.drain.notified().await;
            }
        }
        self.live.store(false, Ordering::Release);
        self.stop.send_replace(true);
        for p in &self.partitions {
            tokio::join!(p.stats.shutdown(), p.pages.shutdown());
        }
        #[cfg(target_os = "linux")]
        if let Some(s) = &self.storage {
            self.stop.closed().await;
            let s = s.clone();
            if !matches!(
                tokio::task::spawn_blocking(move || s.drain()).await,
                Ok(Ok(()))
            ) {
                log::error!("DRC storage failed to drain cleanly");
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::worker::read_cache::budget::fixture;
    use curvine_config::{read_cache::ReadCachePolicy, MasterConf};
    use curvine_model::{MountInfo, Provider};

    pub fn service(worker: Peer) -> (Service, Binding) {
        service_with_budget(worker, fixture())
    }
    pub fn service_with_budget(worker: Peer, budget: Arc<Budget>) -> (Service, Binding) {
        let m = MountInfo {
            cv_path: "/cache".into(),
            ufs_path: "oss://bucket/root".into(),
            provider: Some(Provider::Opendal),
            block_size: Some(8 << 20),
            properties: [
                ("oss.endpoint", "https://example.invalid"),
                ("oss.accessKeyId", "fixture"),
                ("oss.accessKeySecret", "fixture"),
            ]
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect(),
            ..Default::default()
        };
        let view = ReadCachePolicy {
            enabled: true,
            immutable: true,
            cluster: "c".into(),
            domain: "d".into(),
            generation: 1,
        }
        .validate(&m, &MasterConf::default(), false)
        .unwrap()
        .unwrap();
        let binding = view.binding("m", 4 << 20).unwrap();
        let ttl = Duration::from_secs(30);
        let mount = Mount {
            source: Arc::new(PageSource::new(view).unwrap()),
            binding: binding.clone(),
            grants: vec![Grant {
                subject: "r".into(),
                expires: Instant::now() + ttl,
            }],
        };
        (
            Service::new(worker, 1, vec![mount], budget, ttl, ttl).unwrap(),
            binding,
        )
    }
    pub fn target() -> DrcTarget {
        DrcTarget {
            version: Some(1),
            worker_id: Some(1),
            session: Some(2),
            epoch: Some(1),
            remaining_ms: Some(5000),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn verify_before_origin() {
        let (s, b) = service(Peer::Worker {
            cluster: "c".into(),
            id: 1,
            session: 2,
            endpoint: "127.0.0.1:1".parse().unwrap(),
        });
        let mut t = target();
        let mut scope = b.scope("key").unwrap();
        let peer = Peer::Reader("r".into());
        assert!(s.authorize(&peer, &t, &scope).is_ok());
        assert!(matches!(
            s.authorize(&Peer::Reader("x".into()), &t, &scope),
            Err(DrcDenied)
        ));
        assert!(s.delivery(&peer, &t, &scope).is_ok());
        assert!(matches!(
            s.delivery(&Peer::Reader("x".into()), &t, &scope),
            Err(DrcDenied)
        ));
        t.epoch = Some(2);
        assert!(matches!(s.delivery(&peer, &t, &scope), Err(DrcStaleView)));
        assert!(matches!(s.authorize(&peer, &t, &scope), Err(DrcStaleView)));
        t = target();
        scope.relative = Some("../outside".into());
        assert!(matches!(
            s.handle_stat(&peer, &t, &scope, Instant::now()).await,
            Err(DrcDenied)
        ));
        let mut p = b
            .page(
                &curvine_proto::DrcObject {
                    scope: b.scope("key"),
                    length: Some(9),
                    etag: Some("\"v1\"".into()),
                },
                0,
            )
            .unwrap();
        p.size = Some(8 << 20);
        assert!(matches!(
            s.handle_page(&peer, &t, &p, Instant::now()).await,
            Err(DrcInvalid)
        ));
        tokio::time::advance(Duration::from_secs(31)).await;
        assert!(matches!(
            s.authorize(&peer, &t, &b.scope("key").unwrap()),
            Err(DrcDenied)
        ));
        assert!(matches!(
            s.delivery(&peer, &t, &b.scope("key").unwrap()),
            Err(DrcDenied)
        ));
        s.shutdown().await;
        assert!(matches!(
            s.delivery(&peer, &t, &b.scope("key").unwrap()),
            Err(DrcCancelled)
        ));
        assert!(s.budget().idle());
    }
}
