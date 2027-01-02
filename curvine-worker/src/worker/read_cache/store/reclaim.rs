// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Reclamation is by file generation, never by the current page key.
use super::{
    coordinator::Coordinator,
    index::{file_key, META},
    ledger::{Space, Stage},
    record::{Owner, Record, State},
    require,
    volume::VolumeGuard,
};
use curvine_rocksdb::WriteBatch;
use std::{
    collections::{BTreeSet, HashMap},
    io,
    os::fd::AsRawFd,
    time::{Duration, Instant},
};

#[derive(Default)]
pub(super) struct Deletes {
    next: u64,
    due: BTreeSet<(Instant, u64, u64)>,
    items: HashMap<u64, Retry>,
    pub expected: Space,
}

struct Retry {
    ticket: u64,
    due: Option<Instant>,
    failures: u32,
    projected: u64,
}
impl Deletes {
    pub fn enqueue(&mut self, id: u64, now: Instant) -> io::Result<()> {
        require(!self.items.contains_key(&id))?;
        self.schedule(id, now, 0)
    }
    fn schedule(&mut self, id: u64, due: Instant, failures: u32) -> io::Result<()> {
        self.next = self.next.checked_add(1).ok_or_else(super::invalid)?;
        self.due.insert((due, self.next, id));
        self.items.insert(
            id,
            Retry {
                ticket: self.next,
                due: Some(due),
                failures,
                projected: 0,
            },
        );
        Ok(())
    }
    // A projection can suppress excessive eviction. It never changes the ledger.
    pub fn project(&mut self, id: u64, bytes: u64) {
        let item = self.items.get_mut(&id).expect("registered retirement");
        if item.projected != 0 {
            self.expected.bytes -= item.projected;
            self.expected.inodes -= 1;
        }
        item.projected = bytes;
        if bytes != 0 {
            self.expected.bytes += bytes;
            self.expected.inodes += 1;
        }
    }
    fn take(&mut self, now: Instant) -> Option<(u64, u64)> {
        let &(at, ticket, id) = self.due.first()?;
        if at > now {
            return None;
        }
        self.due.pop_first();
        self.items.get_mut(&id).expect("queued deletion").due = None;
        Some((id, ticket))
    }
    pub fn running(&self, id: u64, ticket: u64) -> bool {
        self.items
            .get(&id)
            .is_some_and(|r| r.due.is_none() && r.ticket == ticket)
    }
    pub fn defer(&mut self, id: u64, ticket: u64, now: Instant, failed: bool) -> io::Result<()> {
        require(self.running(id, ticket))?;
        self.project(id, 0);
        let mut failures = self.items[&id].failures;
        let delay = if failed {
            let secs = (1u64 << failures).min(30);
            failures = (failures + 1).min(5);
            Duration::from_secs(secs)
        } else {
            Duration::from_millis(10)
        };
        self.schedule(
            id,
            now.checked_add(delay).ok_or_else(super::invalid)?,
            failures,
        )
    }
    fn forget(&mut self, id: u64) {
        if self.items.contains_key(&id) {
            self.project(id, 0);
        }
        if let Some(item) = self.items.remove(&id) {
            if let Some(at) = item.due {
                self.due.remove(&(at, item.ticket, id));
            }
        }
    }
}

pub(super) struct Removal {
    pub record: Record,
    owner: Option<Owner>,
}

pub(super) struct Reclaimed(u64);
impl VolumeGuard {
    pub fn remove(&self, target: &Removal) -> io::Result<Reclaimed> {
        let r = &target.record;
        require(r.state == State::Retiring)?;
        let dir = self.open_page_dir()?;
        if let Some(e) = self.evidence(r, target.owner)? {
            let name = r.name(e.temp);
            let current = self.checked_file(&self.pages.join(&name))?;
            require(Some(self.owner(&current, r.id, 1)?) == target.owner)?;
            let name = std::ffi::CString::new(name).map_err(|_| super::invalid())?;
            #[cfg(feature = "drc-test-support")]
            self.probe.deletion_point(r.id, false);
            #[cfg(feature = "drc-test-support")]
            if self
                .probe
                .fail_delete
                .load(std::sync::atomic::Ordering::Acquire)
                == r.id
            {
                return Err(io::Error::from_raw_os_error(libc::EBUSY));
            }
            // SAFETY: name is a single generated component in the pinned directory.
            if unsafe { libc::unlinkat(dir.as_raw_fd(), name.as_ptr(), 0) } != 0 {
                return Err(io::Error::last_os_error());
            }
            #[cfg(feature = "drc-test-support")]
            super::crash::cut("unlinked");
            use std::os::unix::fs::MetadataExt;
            require(e.file.metadata()?.nlink() == 0)?;
        }
        #[cfg(feature = "drc-test-support")]
        self.probe.deletion_point(r.id, true);
        dir.sync_all()?;
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("deletion_sync");

        self.check()?;
        self.page_dir()?;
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
    pub fn next_delete(&mut self, now: Instant) -> io::Result<Option<(Removal, u64)>> {
        for _ in 0..32 {
            let Some((id, ticket)) = self.deletes.take(now) else {
                break;
            };
            if let Some(r) = self.reclaimable(id) {
                self.deletes.project(id, r.record.charge);
                return Ok(Some((r, ticket)));
            }
            self.deletes.defer(id, ticket, now, false)?;
        }
        Ok(None)
    }
    pub fn reclaimable(&self, id: u64) -> Option<Removal> {
        if self.physical.contains(&id)
            || self.retired.get(&id).is_some_and(|w| w.strong_count() != 0)
        {
            return None;
        }
        self.files
            .get(&id)
            .filter(|r| r.state == State::Retiring)
            .map(|r| Removal {
                record: r.clone(),
                owner: self.owners.get(&id).copied(),
            })
    }
    pub fn release(&mut self, proof: Reclaimed) -> io::Result<()> {
        let id = proof.0;
        require(self.reclaimable(id).is_some())?;
        let mut w = WriteBatch::new(&self.index.db);
        w.delete_cf(META, file_key(id)).map_err(io::Error::other)?;
        w.delete_cf(META, super::index::owner_key(id))
            .map_err(io::Error::other)?;
        self.persist(w)?;
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("forget");

        self.ledger.change(id, Stage::Deleting, None)?;
        self.files.remove(&id);
        self.owners.remove(&id);
        self.retired.remove(&id);
        self.deletes.forget(id);
        self.clock.refunded(id);
        #[cfg(feature = "drc-test-support")]
        self.volume.probe.reclaimed.notify_one();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::{coordinator::fixture, read::Pin, record::specimen};
    use super::*;
    use std::fs;
    #[test]
    fn backoff_is_per_generation() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        for _ in 0..2 {
            let r = c.begin(specimen(1).key, b"abc")?.unwrap();
            c.retire(r.id)?;
            assert!(!c.retire(r.id)?);
        }
        let mut now = Instant::now();
        let (a, mut ticket) = c.next_delete(now)?.unwrap();
        let id = a.record.id;
        for (i, seconds) in [1, 2, 4, 8, 16, 30, 30].into_iter().enumerate() {
            c.deletes.defer(id, ticket, now, true)?;
            assert!(c.deletes.defer(id, ticket, now, true).is_err());
            if i == 0 {
                let (b, _) = c.next_delete(now)?.unwrap();
                assert_ne!(b.record.id, id);
                let proof = c.volume.remove(&b)?;
                c.release(proof)?;
            }
            assert_eq!(c.ledger.total().inodes, 1);
            now += Duration::from_secs(seconds);
            assert!(c.next_delete(now - Duration::from_nanos(1))?.is_none());
            let (same, new) = c.next_delete(now)?.unwrap();
            assert_eq!(same.record.id, id);
            assert!(!c.deletes.running(id, ticket));
            ticket = new;
        }
        let proof = c.volume.remove(&a)?;
        c.release(proof)?;
        assert_eq!(c.ledger.total().inodes, 0);
        assert!(c.deletes.items.is_empty() && c.deletes.due.is_empty());
        Ok(())
    }
    #[test]
    fn blocked_work_is_bounded_and_fair() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        for id in 1..=33 {
            let r = c.begin(specimen(1).key, b"abc")?.unwrap();
            c.retire(r.id)?;
            if id <= 32 {
                c.physical.insert(r.id);
            }
        }
        let now = Instant::now();
        assert!(c.next_delete(now)?.is_none());
        assert_eq!(c.deletes.due.len(), 33);
        assert_eq!(c.next_delete(now)?.unwrap().0.record.id, 33);
        assert!(c.next_delete(now)?.is_none());
        c.physical.clear();
        assert_eq!(
            c.next_delete(now + Duration::from_millis(10))?
                .unwrap()
                .0
                .record
                .id,
            1
        );
        Ok(())
    }
    #[test]
    fn last_pin_and_last_job_precede_refund() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        let r = c.begin(specimen(1).key, b"abc")?.unwrap();
        let stage = c.stage(r.clone(), b"abc")?;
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
