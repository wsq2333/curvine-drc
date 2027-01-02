// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Read-only inventory. No mutation is allowed until all three inventories agree.
use super::{
    index::{file_key, Index, HEAD, META, PAGES, SEQ},
    invalid,
    record::{Record, State},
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
        let mut volume_rows = 0;
        for pair in self.db.bulk_scan(META).map_err(io::Error::other)? {
            let (k, v) = pair.map_err(io::Error::other)?;
            if k.as_ref() == HEAD || k.as_ref() == SEQ {
                volume_rows += 1;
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
        require(volume_rows == 2)?;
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
        for file in g.pages.read_dir()? {
            let e = file?;
            let name = e.file_name();
            let (id, temp) = *names
                .get(name.to_str().ok_or_else(invalid)?)
                .ok_or_else(invalid)?;
            require(seen.insert(id))?;
            g.check_entry(&e.path(), false)?;
            let r = plan.files.get(&id).ok_or_else(invalid)?;
            if r.state == State::Live {
                require(!temp)?;
                if let Err(e) = g.verify(r, false) {
                    if !matches!(
                        e.kind(),
                        io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof
                    ) {
                        return Err(e);
                    }
                    plan.retire.insert(id);
                }
            }
        }
        for r in plan.files.values().filter(|r| r.state == State::Live) {
            require(published.contains(&r.id))?;
            if !seen.contains(&r.id) {
                plan.retire.insert(r.id);
            }
        }
        g.validate_layout()?;
        Ok(plan)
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
        let staged = c.volume.stage(r.clone(), b"abc")?;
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
    fn unpaired_row_is_quarantined() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        let r = c.begin(specimen(1).key, b"abc")?.unwrap();
        let stage = c.volume.stage(r.clone(), b"abc")?;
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
