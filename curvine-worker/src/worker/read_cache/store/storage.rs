// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! An isolated storage service. No filesystem access on RPC executor threads.
use super::super::{
    budget::{Budget, Usage},
    flight::{FillHold, Handoff},
    page::Visible,
};
use super::{
    coordinator::{Catalog, Coordinator},
    executor::{Access, Driver, Fill, Lane, Submit},
    invalid,
    read::{Lookup, Pin},
    require,
    volume::VolumeGuard,
};
use bytes::Bytes;
use curvine_model::read_cache::{
    wire::Failure::{self, *},
    PageKey,
};
use std::{
    io,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc, Weak,
    },
    thread,
    time::{Duration, Instant},
};

#[derive(Clone, Copy)]
pub struct StorageLimits {
    pub readers: usize,
    pub writers: usize,
    pub depth: usize,
    pub retained_bytes: usize,
    pub fill_timeout: Duration,
}

struct Running {
    _lease: Arc<VolumeGuard>,
    readers: Lane,
    coordinator: thread::JoinHandle<io::Result<()>>,
}

pub struct Storage {
    pub(super) map: Catalog,
    volume: Weak<VolumeGuard>,
    healthy: Arc<AtomicBool>,
    accepting: Arc<AtomicBool>,
    dirty: Arc<parking_lot::Mutex<std::collections::BTreeSet<u64>>>,
    read: Submit,
    fill: mpsc::SyncSender<Fill>,
    retained: Usage,
    timeout: Duration,
    running: parking_lot::Mutex<Option<Running>>,
}

impl Storage {
    pub(super) fn start(
        c: Coordinator,
        limits: StorageLimits,
        allowed: Access,
    ) -> io::Result<Arc<Self>> {
        require(
            limits.retained_bytes > 0
                && !limits.fill_timeout.is_zero()
                && Instant::now().checked_add(limits.fill_timeout).is_some(),
        )?;
        let healthy = c.healthy.clone();
        let accepting = Arc::new(AtomicBool::new(true));
        let map = c.catalog.clone();
        let volume = Arc::downgrade(&c.volume);
        let lease = c.volume.clone();
        let readers = Lane::new("drc-read", limits.readers, limits.depth, healthy.clone())?;
        let read = readers.sender.clone();
        let driver = Driver::new(c, limits.writers, allowed, accepting.clone())?;
        let dirty = driver.dirty.clone();
        let (fill, rx) = mpsc::sync_channel(limits.depth);
        let coordinator = thread::Builder::new()
            .name("drc-index".into())
            .spawn(move || driver.serve(rx))?;
        Ok(Arc::new(Self {
            map,
            volume,
            healthy,
            accepting,
            dirty,
            read,
            fill,
            retained: Usage::new(limits.retained_bytes),
            timeout: limits.fill_timeout,
            running: parking_lot::Mutex::new(Some(Running {
                readers,
                coordinator,
                _lease: lease,
            })),
        }))
    }

    #[cfg(feature = "drc-test-support")]
    pub(crate) fn probe(&self) -> Option<Arc<super::Probe>> {
        Some(self.volume.upgrade()?.probe.clone())
    }
    pub fn accepting(&self) -> bool {
        self.accepting.load(Ordering::Acquire)
    }
    pub fn ready(&self) -> bool {
        self.healthy.load(Ordering::Acquire) && self.accepting.load(Ordering::Acquire)
    }

    pub fn stop(&self) {
        self.accepting.store(false, Ordering::Release);
    }
    pub fn drain(&self) -> io::Result<()> {
        self.stop();
        let mut running = self.running.lock();
        if let Some(owner) = running.take() {
            drop(owner.readers);
            owner.coordinator.join().map_err(|_| invalid())??;
        }
        Ok(())
    }
}
impl Drop for Storage {
    fn drop(&mut self) {
        let _ = self.drain();
    }
}

#[async_trait::async_trait]
impl Visible for Storage {
    fn can_load(&self) -> bool {
        self.ready()
    }
    async fn lookup(&self, key: &PageKey, budget: Arc<Budget>) -> Result<Option<Bytes>, Failure> {
        if !self.ready() {
            return Err(DrcCancelled);
        }
        let Some(pin) = Pin::acquire(&self.map, key) else {
            return Ok(None);
        };
        let volume = self.volume.upgrade().ok_or(DrcCancelled)?;
        let dirty = self.dirty.clone();
        let healthy = self.healthy.clone();
        let job = self
            .read
            .run(move || {
                let id = pin.id();
                let result = pin.read(&volume, &budget);
                match &result {
                    Ok(Lookup::Invalidated) => {
                        dirty.lock().insert(id);
                    }
                    Err(DrcCancelled) => healthy.store(false, Ordering::Release),
                    _ => {}
                }
                result
            })
            .ok_or(DrcBusy)?;
        let value = job.await.map_err(|_| DrcCancelled)??;
        if !self.accepting() || (!self.ready() && !matches!(value, Lookup::Hit(_))) {
            return Err(DrcCancelled);
        }
        Ok(match value {
            Lookup::Hit(data) => Some(data),
            Lookup::Invalidated => None,
        })
    }

    fn offer(&self, key: &PageKey, bytes: &Bytes) -> Option<Handoff<PageKey, Bytes>> {
        if !self.ready() {
            return None;
        }
        let reserved = self.retained.reserve(bytes.len())?;
        let (key, bytes, tx) = (key.clone(), bytes.clone(), self.fill.clone());
        let until = Instant::now().checked_add(self.timeout)?;
        Some(Box::new(move |hold: FillHold<PageKey, Bytes>| {
            let _ = tx.try_send(Fill {
                key,
                bytes,
                until,
                hold: Box::new(hold),
                reserved,
            });
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::{
        budget::fixture as budget,
        page::{Get, Pages},
    };
    use super::super::{coordinator::fixture, record::specimen};
    use super::*;
    use curvine_ufs_opendal::read_cache::SourceError;
    use std::sync::atomic::AtomicUsize;
    struct Origin(AtomicUsize);
    #[async_trait::async_trait]
    impl Get for Origin {
        async fn get(&self, _: &PageKey) -> Result<Bytes, SourceError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(Bytes::from_static(b"abc"))
        }
    }
    #[tokio::test]
    async fn published_read_and_rejected_fill() -> io::Result<()> {
        for retained_bytes in [2, 3] {
            let (_tmp, c) = fixture();
            let store = Storage::start(
                c,
                StorageLimits {
                    readers: 1,
                    writers: 1,
                    depth: 2,
                    retained_bytes,
                    fill_timeout: Duration::from_secs(4),
                },
                Arc::new(|_| true),
            )?;
            let origin = Arc::new(Origin(AtomicUsize::new(0)));
            let budget = budget();
            let mut pages = Pages::new(origin.clone(), budget.clone(), Duration::from_secs(4));
            pages.attach(store.clone());
            let key = specimen(1).key;
            let until = tokio::time::Instant::now() + Duration::from_secs(5);
            for _ in 0..2 {
                let mut r = pages.read_or_join(key.clone()).unwrap();
                assert_eq!(r.wait(until).await.unwrap().as_ref(), b"abc");
                drop(r);
                tokio::time::timeout_at(until, async {
                    while budget.bytes.used() != 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            }
            assert_eq!(
                origin.0.load(Ordering::Relaxed),
                if retained_bytes == 3 { 1 } else { 2 }
            );
            assert_eq!(store.map.lock().contains_key(&key), retained_bytes == 3);
            pages.shutdown().await;
            store.drain()?;
            assert!(budget.idle());
        }
        Ok(())
    }
}
