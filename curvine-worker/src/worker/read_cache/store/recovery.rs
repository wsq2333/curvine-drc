// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Read-only inventory. No mutation is allowed until all three inventories agree.
use super::{
    index::{file_key, Index, HEAD, META, PAGES, SEQ},
    invalid,
    record::{Owner, Record, State},
    require,
    volume::VolumeGuard,
};
use curvine_model::read_cache::PageKey;
use std::{
    collections::{HashMap, HashSet},
    io,
};

#[derive(Default, PartialEq, Eq)]
pub(super) struct Plan {
    pub owners: HashMap<u64, Owner>,
    pub files: HashMap<u64, Record>,
    pub retire: HashSet<u64>,
}

impl Index {
    pub fn inspect(
        &self,
        g: &VolumeGuard,
        bound: usize,
        allowed: &impl Fn(&PageKey) -> bool,
    ) -> io::Result<Plan> {
        g.validate_layout()?;
        let mut plan = Plan::default();
        let mut names = HashMap::new();
        let mut current = HashSet::new();
        let mut entities = HashSet::new();
        let mut volume_rows = 0;
        for pair in self.db.bulk_scan(META).map_err(io::Error::other)? {
            let (k, v) = pair.map_err(io::Error::other)?;
            if k.as_ref() == HEAD || k.as_ref() == SEQ {
                volume_rows += 1;
                continue;
            }
            if k.first() == Some(&b'o') {
                require(plan.owners.len() < bound)?;
                let owner = Owner::decode(&v)?;
                require(
                    k.as_ref() == super::index::owner_key(owner.id)
                        && owner.volume == g.spec.id
                        && owner.device == g.spec.device
                        && entities.insert((owner.inode, owner.seconds, owner.nanos))
                        && plan.owners.insert(owner.id, owner).is_none(),
                )?;
                continue;
            }
            require(plan.files.len() < bound)?;
            let r = Record::decode(&v)?;
            require(
                k.as_ref() == file_key(r.id)
                    && r.id <= self.high
                    && g.allocation(r.file_size()?) == Some(r.charge),
            )?;
            if r.state != State::Retiring {
                require(current.insert(r.key.clone()))?;
            }
            if r.state != State::Live || !allowed(&r.key) {
                plan.retire.insert(r.id);
            }
            for tmp in [true, false] {
                names.insert(r.name(tmp), (r.id, tmp));
            }
            require(plan.files.insert(r.id, r).is_none())?;
        }
        require(volume_rows == 2 && plan.owners.keys().all(|id| plan.files.contains_key(id)))?;
        let mut published = HashSet::new();
        for pair in self.db.bulk_scan(PAGES).map_err(io::Error::other)? {
            let (key, value) = pair.map_err(io::Error::other)?;
            let r = Record::decode(&value)?;
            require(
                r.state == State::Live
                    && Some(r.key.clone()) == PageKey::decode_local_v1(&key)
                    && plan.files.get(&r.id) == Some(&r)
                    && published.insert(r.id),
            )?;
        }
        let mut seen = HashSet::new();
        let mut scratch = g
            .bytes
            .scratch(super::super::budget::VERIFY_CHUNK)
            .ok_or_else(invalid)?;
        for file in g.pages.read_dir()? {
            let e = file?;
            let name = e.file_name();
            let (id, temp) = *names
                .get(name.to_str().ok_or_else(invalid)?)
                .ok_or_else(invalid)?;
            require(seen.insert(id))?;
            g.check_entry(&e.path(), false)?;
            let r = plan.files.get(&id).ok_or_else(invalid)?;
            let owner = *plan.owners.get(&id).ok_or_else(invalid)?;
            if r.state == State::Live {
                require(!temp)?;
                if !g.verify_stream(r, owner, &mut scratch.data)? {
                    plan.retire.insert(id);
                }
            } else {
                require(g.evidence(r, Some(owner))?.is_some_and(|e| e.temp == temp))?;
            }
        }
        for r in plan.files.values().filter(|r| r.state == State::Live) {
            require(published.contains(&r.id) && plan.owners.contains_key(&r.id))?;
            if !seen.contains(&r.id) {
                plan.retire.insert(r.id);
            }
        }
        g.validate_layout()?;
        Ok(plan)
    }
}

use super::{
    coordinator::{Coordinator, Entry},
    ledger::{Quota, Space, Stage},
    volume::{Mode, VolumeSpec},
};
use std::sync::Arc;

impl Coordinator {
    /// Construction is the readiness barrier. Neither the private map nor the
    /// database is handed to a reader before the second complete inventory.
    #[cfg(any(test, feature = "drc-test-support"))]
    pub fn recover(
        spec: VolumeSpec,
        mode: Mode,
        limits: Quota,
        max_records: usize,
        allowed: impl Fn(&PageKey) -> bool,
    ) -> io::Result<Self> {
        Self::recover_metered(
            super::super::budget::Usage::new(super::super::budget::VERIFY_CHUNK),
            spec,
            mode,
            limits,
            max_records,
            allowed,
        )
    }

    pub fn recover_metered(
        bytes: super::super::budget::Usage,
        spec: VolumeSpec,
        mode: Mode,
        limits: Quota,
        max_records: usize,
        allowed: impl Fn(&PageKey) -> bool,
    ) -> io::Result<Self> {
        require(max_records >= limits.entries)?;
        let volume = Arc::new(VolumeGuard::metered(spec, mode, bytes)?);
        let (index, plan) = match mode {
            Mode::InitEmpty => (Index::open(&volume, mode, false)?, Plan::default()),
            Mode::OpenExisting => {
                let inspect = Index::open(&volume, mode, true)?;
                let preview = inspect.inspect(&volume, max_records, &allowed)?;
                let high = inspect.high;
                drop(inspect);
                let index = Index::open(&volume, mode, false)?;
                require(
                    index.high == high && index.inspect(&volume, max_records, &allowed)? == preview,
                )?;
                (index, preview)
            }
        };
        let mut c = Self::empty(index, volume, limits)?;
        c.files = plan.files;
        c.owners = plan.owners;
        for r in c.files.values() {
            let stage = match r.state {
                State::Writing => Stage::Writing,
                State::Live => Stage::Used,
                State::Retiring => Stage::Deleting,
            };
            c.ledger.insert(r.id, stage, Space::file(r.charge))?;
            if r.state != State::Retiring {
                require(c.current.insert(r.key.clone(), r.id).is_none())?;
            }
        }
        let mut ids: Vec<_> = c.files.keys().copied().collect();
        ids.sort_unstable();
        for id in ids.iter().copied().filter(|i| plan.retire.contains(i)) {
            c.recover_delete(id)?;
        }
        for id in ids {
            if c.ledger.total().fits(limits.pages) && c.files.len() <= limits.entries {
                break;
            }
            if c.files.contains_key(&id) {
                c.recover_delete(id)?;
            }
        }
        require(limits.margin.fits(c.volume.free()?))?;
        let verified = c.index.inspect(&c.volume, max_records, &allowed)?;
        require(
            verified.retire.is_empty()
                && verified.files == c.files
                && verified.owners == c.owners
                && c.ledger.total().fits(limits.pages)
                && c.files.len() <= limits.entries,
        )?;
        {
            let mut view = c.catalog.lock();
            for r in c.files.values() {
                c.clock.track(r.id);
                require(
                    view.insert(r.key.clone(), Entry::new(r.clone(), c.owners[&r.id]))
                        .is_none(),
                )?;
            }
        }
        Ok(c)
    }
    fn recover_delete(&mut self, id: u64) -> io::Result<()> {
        self.retire(id)?;
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("replay");

        let r = self.reclaimable(id).ok_or_else(invalid)?;
        let done = self.volume.remove(&r)?;
        self.release(done)
    }
}

#[cfg(test)]
mod replay {
    use super::super::{ledger::quota, record::specimen, volume::fixture};
    use super::*;
    #[test]
    fn startup_repairs_are_idempotent() -> io::Result<()> {
        for phase in 0..6 {
            let (_tmp, s) = fixture();
            let mut c = Coordinator::recover(s.clone(), Mode::InitEmpty, quota(), 64, |_| true)?;
            let r = c.begin(specimen(1).key, b"abc")?.unwrap();
            if phase > 0 {
                let staged = c.stage(r.clone(), b"abc")?;
                if phase > 1 {
                    c.publish(staged, || true)?;
                }
                if phase == 3 {
                    c.retire(r.id)?;
                }
                if phase == 4 {
                    std::fs::remove_file(c.volume.pages.join(r.name(false)))?;
                }
            }
            drop(c);
            for _ in 0..2 {
                let c = Coordinator::recover(s.clone(), Mode::OpenExisting, quota(), 64, |_| {
                    phase != 5
                })?;
                let n = usize::from(phase == 2);
                assert_eq!(c.files.len(), n);
                assert_eq!(c.catalog.lock().len(), n);
                assert_eq!(c.ledger.total().inodes, n as u64);
                assert_eq!(c.volume.pages.read_dir()?.count(), n);
                assert_eq!(c.index.high, r.id);
            }
        }
        Ok(())
    }
    #[test]
    fn shrinking_quota_precedes_ready() -> io::Result<()> {
        let (_tmp, s) = fixture();
        let mut c = Coordinator::recover(s.clone(), Mode::InitEmpty, quota(), 64, |_| true)?;
        let r = c.begin(specimen(1).key, b"abc")?.unwrap();
        let staged = c.stage(r, b"abc")?;
        c.publish(staged, || true)?;
        drop(c);
        let mut small = quota();
        small.pages.bytes = 1;
        let c = Coordinator::recover(s, Mode::OpenExisting, small, 64, |_| true)?;
        assert!(c.files.is_empty());
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::super::{coordinator::fixture, record::specimen};
    use super::*;
    #[test]
    fn inspect_before_repair() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        let r = c.begin(specimen(1).key, b"abc")?.unwrap();
        let staged = c.stage(r.clone(), b"abc")?;
        let scan =
            |c: &super::super::coordinator::Coordinator| c.index.inspect(&c.volume, 32, &|_| true);
        let p = scan(&c)?;
        assert!(p.retire.contains(&r.id));
        c.publish(staged, || true)?;
        assert!(scan(&c)?.retire.is_empty());
        assert_eq!(c.index.inspect(&c.volume, 32, &|_| false)?.retire.len(), 1);
        assert!(c.index.inspect(&c.volume, 0, &|_| true).is_err());
        let name = c.volume.pages.join(r.name(false));
        std::fs::write(&name, b"bad")?;
        assert_eq!(scan(&c)?.retire.len(), 1);
        let extra = c.volume.pages.join("unowned");
        std::fs::write(&extra, b"preserve")?;
        assert!(scan(&c).is_err());
        assert_eq!(std::fs::read(&extra)?, b"preserve");
        assert_eq!(std::fs::read(name)?, b"bad");
        assert!(c.index.db.get(file_key(r.id)).unwrap().is_some());
        Ok(())
    }
    #[test]
    fn unsafe_names_never_authorize_deletion() -> io::Result<()> {
        for case in [
            "unbound",
            "collision",
            "replaced",
            "future",
            "dual",
            "retiring",
            "missing_owner",
            "wrong_key",
            "orphan",
        ] {
            let (_tmp, mut c) = fixture();
            let s = c.volume.spec.clone();
            let q = c.ledger.limits;
            let r = c.begin(specimen(1).key, b"abc")?.unwrap();
            let tmp = c.volume.pages.join(r.name(true));
            let dst = c.volume.pages.join(r.name(false));
            let mut path = dst.clone();
            match case {
                "unbound" | "collision" => {
                    std::fs::write(&tmp, b"foreign")?;
                    if case == "collision" {
                        assert!(c.stage(r.clone(), b"abc").is_err());
                    }
                    path = tmp.clone();
                }
                _ => {
                    let st = c.stage(r.clone(), b"abc")?;
                    c.publish(st, || true)?;
                    match case {
                        "replaced" => {
                            let original = std::fs::File::open(&dst)?;
                            let bytes = std::fs::read(&dst)?;
                            std::fs::remove_file(&dst)?;
                            std::fs::write(&dst, bytes)?;
                            drop(original);
                        }
                        "dual" => {
                            std::fs::write(&tmp, b"extra")?;
                        }
                        "wrong_key" => {
                            let mut bytes = std::fs::read(&dst)?;
                            bytes[38] ^= 1;
                            std::fs::write(&dst, bytes)?;
                        }
                        "missing_owner" => {
                            c.index
                                .db
                                .delete_cf(META, super::super::index::owner_key(r.id))
                                .unwrap();
                        }
                        "orphan" => {
                            let mut owner = c.owners[&r.id];
                            owner.id += 1;
                            owner.inode += 1;
                            let mut w = curvine_rocksdb::WriteBatch::new(&c.index.db);
                            w.put_cf(
                                META,
                                super::super::index::owner_key(owner.id),
                                owner.encode()?,
                            )
                            .unwrap();
                            c.persist(w)?;
                        }
                        _ => {
                            std::fs::write(&dst, b"DRCP\x02")?;
                            if case == "retiring" {
                                c.retire(r.id)?;
                                assert!(c.volume.remove(&c.reclaimable(r.id).unwrap()).is_err());
                            }
                        }
                    }
                }
            }
            let before = std::fs::read(&path)?;
            drop(c);
            for _ in 0..2 {
                assert!(
                    Coordinator::recover(s.clone(), Mode::OpenExisting, q, 64, |_| true).is_err(),
                    "{case}"
                );
                assert_eq!(std::fs::read(&path)?, before);
                if case == "dual" {
                    assert_eq!(std::fs::read(&tmp)?, b"extra");
                }
            }
        }
        Ok(())
    }
    #[test]
    fn unpaired_row_is_quarantined() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        let r = c.begin(specimen(1).key, b"abc")?.unwrap();
        let stage = c.stage(r.clone(), b"abc")?;
        c.publish(stage, || true)?;
        c.index
            .db
            .delete_cf(PAGES, r.key.encode_local_v1().unwrap())
            .unwrap();
        assert!(c.index.inspect(&c.volume, 32, &|_| true).is_err());
        assert!(c.volume.pages.join(r.name(false)).exists());
        Ok(())
    }
}
