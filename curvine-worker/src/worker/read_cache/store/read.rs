// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

use super::super::budget::Budget;
use super::{
    coordinator::{Catalog, Entry},
    invalid,
    volume::VolumeGuard,
};
use bytes::Bytes;
use curvine_model::read_cache::{
    wire::Failure::{self, *},
    PageKey,
};
use std::{
    io,
    sync::{atomic::Ordering, Arc},
};

pub(super) struct Pin(Arc<Entry>);
pub(super) enum Lookup {
    Invalidated,
    Hit(Bytes),
}

impl Pin {
    pub fn id(&self) -> u64 {
        self.0.record.id
    }
    pub fn acquire(map: &Catalog, key: &PageKey) -> Option<Self> {
        let locked = map.lock();
        let entry = locked.get(key)?;
        (!entry.blocked.load(Ordering::Acquire)).then(|| Self(entry.clone()))
    }
    pub fn read(self, volume: &VolumeGuard, budget: &Budget) -> Result<Lookup, Failure> {
        #[cfg(feature = "drc-test-support")]
        if !volume.probe.before_read() {
            return Err(DrcCancelled);
        }
        let r = &self.0.record;
        let ticket = budget.local_page(r.len()).ok_or(DrcBusy)?;
        match volume.verify(r, false) {
            Ok(data) => {
                let page = ticket.finish(Bytes::from(data)).ok_or(DrcInvalid)?;
                self.0.recent.store(true, Ordering::Relaxed);
                #[cfg(feature = "drc-test-support")]
                volume.probe.disk_reads.fetch_add(1, Ordering::Release);
                Ok(Lookup::Hit(page))
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound
                        | io::ErrorKind::InvalidData
                        | io::ErrorKind::UnexpectedEof
                ) =>
            {
                // Distinguish volume identity loss and unsafe file types from a bad page.
                let check = || -> io::Result<()> {
                    volume.check()?;
                    volume.check_entry(&volume.pages, true)?;
                    let p = volume.pages.join(r.name(false));
                    match p.symlink_metadata() {
                        Ok(_) => volume.check_entry(&p, false),
                        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
                        _ => Err(invalid()),
                    }
                };
                check().map_err(|_| DrcCancelled)?;
                self.0.blocked.store(true, Ordering::Release);
                Ok(Lookup::Invalidated)
            }
            Err(_) => Err(DrcCancelled),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::budget::fixture as budget;
    use super::super::{coordinator::fixture, record::specimen};
    use super::*;
    #[test]
    fn pins_survive_retirement_and_hold_no_get_slot() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        let budget = budget();
        let key = specimen(1).key;
        assert!(Pin::acquire(&c.catalog, &key).is_none());
        let r = c.begin(key.clone(), b"abc")?.unwrap();
        let file = c.volume.stage(r.clone(), b"abc")?;
        c.publish(file, || true)?;
        let pin = Pin::acquire(&c.catalog, &key).unwrap();
        c.retire(r.id)?;
        assert!(Pin::acquire(&c.catalog, &key).is_none());
        let get = budget.gets.reserve(1).unwrap();
        let Lookup::Hit(bytes) = pin.read(&c.volume, &budget).unwrap() else {
            panic!()
        };
        assert_eq!(bytes.as_ref(), b"abc");
        assert_eq!(budget.bytes.used(), 3);
        drop((get, bytes));
        assert!(budget.idle());
        Ok(())
    }
    #[test]
    fn corruption_blocks_further_pins() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        let key = specimen(1).key;
        let r = c.begin(key.clone(), b"abc")?.unwrap();
        let file = c.volume.stage(r.clone(), b"abc")?;
        c.publish(file, || true)?;
        let p = c.volume.pages.join(r.name(false));
        let mut raw = std::fs::read(&p)?;
        *raw.last_mut().unwrap() ^= 1;
        std::fs::write(p, raw)?;
        let pin = Pin::acquire(&c.catalog, &key).unwrap();
        assert!(matches!(
            pin.read(&c.volume, &budget()),
            Ok(Lookup::Invalidated)
        ));
        assert!(Pin::acquire(&c.catalog, &key).is_none());
        Ok(())
    }
}
