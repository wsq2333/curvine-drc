// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Reclamation is by file generation, never by the current page key.
use super::{
    coordinator::Coordinator,
    index::{file_key, META},
    ledger::Stage,
    record::{Record, State},
    require,
    volume::VolumeGuard,
};
use curvine_rocksdb::WriteBatch;
use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
};

pub(super) struct Reclaimed(u64);
impl VolumeGuard {
    pub fn remove(&self, r: &Record) -> io::Result<Reclaimed> {
        require(r.state == State::Retiring)?;
        self.check()?;
        self.check_entry(&self.pages, true)?;
        for temp in [true, false] {
            let path = self.pages.join(r.name(temp));
            match path.symlink_metadata() {
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
                Ok(_) => self.check_entry(&path, false)?,
            }
            let handle = OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(&path)?;
            let m = handle.metadata()?;
            require(
                m.nlink() == 1
                    && m.dev() == self.spec.device
                    && m.ino() == path.symlink_metadata()?.ino(),
            )?;
            fs::remove_file(&path)?;
            #[cfg(feature = "drc-test-support")]
            super::crash::cut("unlinked");

            require(handle.metadata()?.nlink() == 0)?;
            drop(handle);
        }
        File::open(&self.pages)?.sync_all()?;
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("deletion_sync");

        self.check()?;
        self.check_entry(&self.pages, true)?;
        for temp in [true, false] {
            require(
                matches!(self.pages.join(r.name(temp)).symlink_metadata(),Err(e) if e.kind()==io::ErrorKind::NotFound),
            )?;
        }
        self.free()?;
        Ok(Reclaimed(r.id))
    }
}

impl Coordinator {
    pub fn reclaimable(&self, id: u64) -> Option<Record> {
        if self.physical.contains(&id)
            || self.retired.get(&id).is_some_and(|w| w.strong_count() != 0)
        {
            return None;
        }
        self.files
            .get(&id)
            .filter(|r| r.state == State::Retiring)
            .cloned()
    }
    pub fn release(&mut self, proof: Reclaimed) -> io::Result<()> {
        let id = proof.0;
        require(self.reclaimable(id).is_some())?;
        let mut w = WriteBatch::new(&self.index.db);
        w.delete_cf(META, file_key(id)).map_err(io::Error::other)?;
        self.persist(w)?;
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("forget");

        self.ledger.change(id, Stage::Deleting, None)?;
        self.files.remove(&id);
        self.retired.remove(&id);
        #[cfg(feature = "drc-test-support")]
        self.volume.probe.reclaimed.notify_one();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::{coordinator::fixture, read::Pin, record::specimen};
    use super::*;
    #[test]
    fn last_pin_and_last_job_precede_refund() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        let r = c.begin(specimen(1).key, b"abc")?.unwrap();
        let stage = c.volume.stage(r.clone(), b"abc")?;
        c.publish(stage, || true)?;
        let pin = Pin::acquire(&c.catalog, &r.key).unwrap();
        c.retire(r.id)?;
        assert!(c.reclaimable(r.id).is_none());
        drop(pin);
        c.physical.insert(r.id);
        assert!(c.reclaimable(r.id).is_none());
        c.physical.remove(&r.id);
        let dead = c.reclaimable(r.id).unwrap();
        let link = c.volume.pages.join("extra");
        fs::hard_link(c.volume.pages.join(r.name(false)), &link)?;
        assert!(c.volume.remove(&dead).is_err());
        fs::remove_file(link)?;
        let done = c.volume.remove(&dead)?;
        assert_eq!(c.ledger.total().inodes, 1);
        c.release(done)?;
        assert!(c.release(Reclaimed(r.id)).is_err());
        assert_eq!(c.ledger.total().inodes, 0);
        Ok(())
    }
}
