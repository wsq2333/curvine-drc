// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Synchronous metadata state machine, owned by one coordinator thread.
use super::{
    index::{file_key, Index, META, SEQ},
    invalid,
    ledger::{Ledger, Quota, Stage},
    record::{Record, State},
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
    pub index: Index,
    pub volume: Arc<VolumeGuard>,
    pub ledger: Ledger,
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
            files: HashMap::new(),
            current: HashMap::new(),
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
        w.commit_and_flush_wal(true).map_err(|e| {
            self.healthy.store(false, Ordering::Release);
            io::Error::other(e)
        })
    }

    /// A sequence number identifies both the file and its single-use writer.
    /// The volume id is implicit in the database and explicit in the page header.
    pub fn begin(&mut self, key: PageKey, bytes: &[u8]) -> io::Result<Option<Record>> {
        self.ensure()?;
        if self.current.contains_key(&key) {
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
        if !self.ledger.reserve(id, rec.charge, self.volume.free()?) {
            return Ok(None);
        }
        self.persist(w)?;
        self.index.high = id;
        self.ledger
            .change(id, Stage::Reserved, Some(Stage::Writing))?;
        self.current.insert(rec.key.clone(), id);
        self.files.insert(id, rec.clone());
        Ok(Some(rec))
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
