// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Synchronous metadata state machine, owned by one coordinator thread.
use super::{
    index::{file_key, Index, META, SEQ},
    invalid,
    ledger::{Ledger, Quota, Stage},
    record::{Owner, Record, State},
    require, seal,
    volume::VolumeGuard,
};
use curvine_model::read_cache::PageKey;
use curvine_rocksdb::WriteBatch;
use std::{
    collections::HashMap,
    io,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

pub(super) struct Coordinator {
    pub catalog: Catalog,
    pub clock: super::eviction::Clock,
    pub physical: std::collections::HashSet<u64>,
    pub deletes: super::reclaim::Deletes,
    pub retired: HashMap<u64, std::sync::Weak<Entry>>,
    pub index: Index,
    pub volume: Arc<VolumeGuard>,
    pub ledger: Ledger,
    pub owners: HashMap<u64, Owner>,
    pub files: HashMap<u64, Record>,
    pub current: HashMap<PageKey, u64>,
    pub healthy: Arc<AtomicBool>,
}

impl Coordinator {
    pub fn empty(index: Index, volume: Arc<VolumeGuard>, limits: Quota) -> io::Result<Self> {
        Ok(Self {
            index,
            volume,
            ledger: Ledger::new(limits)?,
            owners: HashMap::new(),
            files: HashMap::new(),
            current: HashMap::new(),
            catalog: Catalog::default(),
            clock: Default::default(),
            physical: Default::default(),
            deletes: Default::default(),
            retired: HashMap::new(),
            healthy: Arc::new(AtomicBool::new(true)),
        })
    }

    pub fn ensure(&self) -> io::Result<()> {
        require(self.healthy.load(Ordering::Acquire))?;
        self.volume
            .check()
            .inspect_err(|_| self.healthy.store(false, Ordering::Release))
    }

    /// An error after submission can mean that the batch actually committed.
    pub fn persist(&self, w: WriteBatch<'_>) -> io::Result<()> {
        self.ensure()?;
        #[cfg(all(test, feature = "drc-test-support"))]
        super::crash::checkpoint("intent_submit", &self.healthy)?;
        let result = w.commit_and_flush_wal(true);
        #[cfg(all(test, feature = "drc-test-support"))]
        super::crash::checkpoint("intent_ack", &self.healthy)?;
        result.map_err(|e| {
            self.healthy.store(false, Ordering::Release);
            io::Error::other(e)
        })
    }

    /// A sequence number identifies both the file and its single-use writer.
    /// The volume id is implicit in the database and explicit in the page header.
    #[cfg(any(test, feature = "drc-test-support"))]
    pub fn begin(&mut self, key: PageKey, bytes: &[u8]) -> io::Result<Option<Record>> {
        self.begin_until(
            key,
            bytes,
            std::time::Instant::now() + std::time::Duration::from_secs(10),
        )
    }
    pub fn begin_until(
        &mut self,
        key: PageKey,
        bytes: &[u8],
        until: std::time::Instant,
    ) -> io::Result<Option<Record>> {
        self.ensure()?;
        if self.pressured() || self.current.contains_key(&key) {
            return Ok(None);
        }
        let id = self.index.high.checked_add(1).ok_or_else(invalid)?;
        let mut rec = Record {
            id,
            key,
            charge: u64::MAX,
            crc: crc32c::crc32c(bytes),
            state: State::Writing,
        };
        require(bytes.len() == rec.len())?;
        rec.charge = self
            .volume
            .allocation(rec.file_size()?)
            .ok_or_else(invalid)?;
        let mut w = WriteBatch::new(&self.index.db);
        w.put_cf(META, file_key(id), rec.encode()?)
            .map_err(io::Error::other)?;
        w.put_cf(META, SEQ, seal(id.to_be_bytes().to_vec()))
            .map_err(io::Error::other)?;
        if let Err(reason) = self.ledger.reserve(id, rec.charge, self.volume.free()?) {
            if reason == super::ledger::Refusal::Quota {
                self.clock
                    .request(rec.charge, until, std::time::Instant::now());
            }
            return Ok(None);
        }

        #[cfg(feature = "drc-test-support")]
        super::crash::cut("reserved");
        self.persist(w)?;
        // Latch the peak at admission. Both deletion slots can be busy, and
        // a refund may arrive before CLOCK next samples the ledger.
        self.pressured();
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("intent");
        self.index.high = id;
        self.ledger
            .change(id, Stage::Reserved, Some(Stage::Writing))?;
        self.current.insert(rec.key.clone(), id);
        self.files.insert(id, rec.clone());
        Ok(Some(rec))
    }
}

use super::{index::PAGES, page_store::Staged};
use parking_lot::Mutex;
pub(super) type Catalog = Arc<Mutex<HashMap<PageKey, Arc<Entry>>>>;
pub(super) struct Entry {
    pub record: Record,
    pub owner: Owner,
    pub blocked: AtomicBool,
    pub recent: AtomicBool,
}
impl Entry {
    pub fn new(record: Record, owner: Owner) -> Arc<Self> {
        Arc::new(Self {
            record,
            owner,
            blocked: AtomicBool::new(false),
            recent: AtomicBool::new(true),
        })
    }
}

impl Coordinator {
    pub fn bind(&mut self, p: &super::page_store::Prepared) -> io::Result<()> {
        let r = &p.record;
        require(
            r.state == State::Writing
                && self.current.get(&r.key) == Some(&r.id)
                && self.files.get(&r.id) == Some(r)
                && !self.owners.contains_key(&r.id),
        )?;
        let mut batch = WriteBatch::new(&self.index.db);
        batch
            .put_cf(META, super::index::owner_key(r.id), p.owner.encode()?)
            .map_err(io::Error::other)?;
        #[cfg(all(test, feature = "drc-test-support"))]
        super::crash::checkpoint("bind_submit", &self.healthy)?;
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("binding");
        self.persist(batch)?;
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("bound");
        #[cfg(all(test, feature = "drc-test-support"))]
        super::crash::checkpoint("bind_ack", &self.healthy)?;
        self.owners.insert(r.id, p.owner);
        Ok(())
    }

    #[cfg(any(test, feature = "drc-test-support"))]
    pub fn stage(&mut self, r: Record, data: &[u8]) -> io::Result<Staged> {
        let p = self.volume.prepare(r, data)?;
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("prepared");
        self.bind(&p)?;
        self.volume.assign(p)
    }

    /// The authorization check is the last action before entering Committing.
    /// Revocation after that point is ordered behind this operation.
    pub fn publish(
        &mut self,
        staged: Staged,
        authorized: impl FnOnce() -> bool,
    ) -> io::Result<bool> {
        let mut r = staged.into_record();
        self.ensure()?;
        if self.current.get(&r.key) != Some(&r.id) || self.files.get(&r.id) != Some(&r) {
            return Ok(false);
        }
        let key = r.key.encode_local_v1().ok_or_else(invalid)?;
        require(!self.catalog.lock().contains_key(&r.key))?;
        require(
            self.index
                .db
                .get_cf(PAGES, &key)
                .map_err(io::Error::other)?
                .is_none(),
        )?;
        let owner = *self.owners.get(&r.id).ok_or_else(invalid)?;
        require(
            self.volume
                .evidence(&r, Some(owner))?
                .is_some_and(|e| !e.temp && e.complete),
        )?;
        r.state = State::Live;
        let raw = r.encode()?;
        let mut batch = WriteBatch::new(&self.index.db);
        batch
            .put_cf(META, file_key(r.id), &raw)
            .map_err(io::Error::other)?;
        batch.put_cf(PAGES, key, &raw).map_err(io::Error::other)?;
        if !authorized() {
            return Ok(false);
        }
        #[cfg(feature = "drc-test-support")]
        {
            self.ensure()?;
            #[cfg(test)]
            super::crash::checkpoint("publish_submit", &self.healthy)?;
            batch
                .commit()
                .map_err(io::Error::other)
                .and_then(|_| {
                    super::crash::cut("batch");
                    self.volume.probe.check_io(3)?;
                    self.index.db.flush_wal(true).map_err(io::Error::other)
                })
                .inspect_err(|_| {
                    self.healthy.store(false, Ordering::Release);
                })?;
            #[cfg(test)]
            super::crash::checkpoint("publish_ack", &self.healthy)?;
            super::crash::cut("published");
        }
        #[cfg(not(feature = "drc-test-support"))]
        self.persist(batch)?;
        let mut map = self.catalog.lock();
        self.ledger
            .change(r.id, Stage::Writing, Some(Stage::Used))?;
        self.files.insert(r.id, r.clone());
        self.clock.track(r.id);
        map.insert(r.key.clone(), Entry::new(r, owner));
        drop(map);
        #[cfg(feature = "drc-test-support")]
        {
            self.volume
                .probe
                .publications
                .fetch_add(1, Ordering::Release);
            self.volume.probe.sealed.notify_one();
        }
        Ok(true)
    }
}
impl Coordinator {
    /// Only the current generation may remove the lookup row. Keep the file
    /// record (and its full charge) even when no name has been created yet.
    pub fn retire(&mut self, id: u64) -> io::Result<bool> {
        self.ensure()?;
        let Some(mut r) = self.files.get(&id).cloned() else {
            return Ok(false);
        };
        if r.state == State::Retiring || self.current.get(&r.key) != Some(&r.id) {
            return Ok(false);
        }
        let mut w = WriteBatch::new(&self.index.db);
        let from = match r.state {
            State::Writing => Stage::Writing,
            State::Live => {
                if let Some(e) = self.catalog.lock().get(&r.key) {
                    require(e.record.id == r.id)?;
                    e.blocked.store(true, Ordering::Release);
                }
                let key = r.key.encode_local_v1().ok_or_else(invalid)?;
                let row = self
                    .index
                    .db
                    .get_cf(PAGES, &key)
                    .map_err(io::Error::other)?
                    .ok_or_else(invalid)?;
                require(Record::decode(&row)? == r)?;
                w.delete_cf(PAGES, key).map_err(io::Error::other)?;
                Stage::Used
            }
            State::Retiring => return Ok(false),
        };

        #[cfg(feature = "drc-test-support")]
        super::crash::cut("blocked");
        r.state = State::Retiring;
        w.put_cf(META, file_key(id), r.encode()?)
            .map_err(io::Error::other)?;
        self.persist(w)?;
        self.ledger.change(id, from, Some(Stage::Deleting))?;
        self.clock.forget(id);
        self.current.remove(&r.key);
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("retired");

        if let Some(e) = self.catalog.lock().remove(&r.key) {
            self.retired.insert(id, Arc::downgrade(&e));
        }
        self.files.insert(id, r);
        self.deletes.enqueue(id, std::time::Instant::now())?;
        if let Some(task) = self.reclaimable(id) {
            self.deletes.project(id, task.record.charge);
        }
        Ok(true)
    }
}
#[cfg(test)]
mod retirement {
    use super::super::record::specimen;
    use super::*;
    #[test]
    fn late_completion_cannot_displace_successor() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        let key = specimen(1).key;
        let a = c.begin(key.clone(), b"abc")?.unwrap();
        let old = c.stage(a.clone(), b"abc")?;
        assert!(c.retire(a.id)?);
        let b = c.begin(key.clone(), b"abc")?.unwrap();
        assert!(b.id > a.id);
        let staged = c.stage(b.clone(), b"abc")?;
        assert!(c.publish(staged, || true)?);
        assert!(!c.publish(old, || true)?);
        assert!(!c.retire(a.id)?);
        let live = c.catalog.lock()[&key].clone();
        assert_eq!(live.record.id, b.id);
        assert_eq!(c.ledger.total().inodes, 2);
        assert!(c.retire(b.id)?);
        assert!(live.blocked.load(Ordering::Acquire));
        assert!(c.catalog.lock().is_empty());
        assert_eq!(c.ledger.buckets[Stage::Deleting as usize].inodes, 2);
        Ok(())
    }
}
#[cfg(test)]
mod publication {
    use super::super::record::specimen;
    use super::*;
    #[test]
    fn publish_only_current_and_authorized() -> io::Result<()> {
        for allow in [true, false] {
            let (_tmp, mut c) = fixture();
            let key = specimen(1).key;
            let rec = c.begin(key.clone(), b"abc")?.unwrap();
            let staged = c.stage(rec.clone(), b"abc")?;
            assert!(c.catalog.lock().is_empty());
            assert_eq!(c.publish(staged, || allow)?, allow);
            let live = c
                .index
                .db
                .get_cf(PAGES, key.encode_local_v1().unwrap())
                .unwrap();
            assert_eq!(live.is_some(), allow);
            if let Some(raw) = live {
                assert_eq!(raw, c.index.db.get(file_key(rec.id)).unwrap().unwrap());
                let visible = c.catalog.lock();
                assert!(Record::decode(&raw)? == visible[&key].record);
                assert_eq!(c.ledger.buckets[Stage::Used as usize].inodes, 1);
            }
        }
        Ok(())
    }
}
#[cfg(test)]
pub(super) fn fixture() -> (tempfile::TempDir, Coordinator) {
    use super::{
        ledger::quota,
        volume::{self, Mode},
    };
    let (tmp, s) = volume::fixture();
    let g = Arc::new(VolumeGuard::acquire(s, Mode::InitEmpty).unwrap());
    let index = Index::open(&g, Mode::InitEmpty, false).unwrap();
    (tmp, Coordinator::empty(index, g, quota()).unwrap())
}
#[cfg(test)]
mod tests {
    use super::super::record::specimen;
    use super::*;
    #[test]
    fn refusal_never_allocates_a_generation() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        c.ledger.limits.pages.bytes = 1;
        assert!(c.begin(specimen(1).key, b"abc")?.is_none());
        assert_eq!(c.index.high, 0);
        assert!(c.index.db.get(file_key(1)).unwrap().is_none());
        assert!(c.current.is_empty() && c.files.is_empty());
        assert_eq!(c.ledger.total().inodes, 0);
        Ok(())
    }
    #[test]
    fn intent_precedes_creation() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        let key = specimen(1).key;
        let r = c.begin(key.clone(), b"abc")?.unwrap();
        assert!(c.begin(key.clone(), b"abc")?.is_none());
        assert!(Record::decode(&c.index.db.get(file_key(r.id)).unwrap().unwrap())? == r);
        assert_eq!(c.volume.pages.read_dir()?.count(), 0);
        assert_eq!(c.ledger.total().bytes, r.charge);
        c.healthy.store(false, Ordering::Release);
        assert!(c.begin(key, b"abc").is_err());
        Ok(())
    }
}
