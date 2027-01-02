// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

use super::{
    checked, invalid, require, seal,
    volume::{Mode, VolumeGuard},
};
use curvine_rocksdb::{DBConf, DBEngine, WriteBatch};
use std::{
    fs::{self, File},
    io,
};

pub(super) const META: &str = "default";
pub(super) const PAGES: &str = "pages";
pub(super) const HEAD: &[u8] = b"volume";
pub(super) const SEQ: &[u8] = b"sequence";

pub(super) fn file_key(id: u64) -> [u8; 9] {
    let mut k = [b'f'; 9];
    k[1..].copy_from_slice(&id.to_be_bytes());
    k
}

pub(super) fn owner_key(id: u64) -> [u8; 9] {
    let mut key = file_key(id);
    key[0] = b'o';
    key
}

pub(super) struct Index {
    pub db: DBEngine,
    pub high: u64,
}

impl Index {
    pub fn open(g: &VolumeGuard, mode: Mode, read_only: bool) -> io::Result<Self> {
        g.check()?;
        let base = g.spec.root.join("index");
        g.check_entry(&base, true)?;
        let conf = DBConf::new(base.to_str().ok_or_else(invalid)?)
            .add_cf(PAGES)
            .set_disable_wal(false)
            .set_block_cache_size("8MB")
            .set_write_buffer_size("4MB")
            .set_max_write_buffer_number(2)
            .set_max_background_jobs(2);
        let data = base.join(DBConf::DATA_DIR);
        if matches!(mode, Mode::InitEmpty) {
            require(!read_only && fs::read_dir(&base)?.next().is_none())?;
            let db = DBEngine::new(conf.clone(), false).map_err(io::Error::other)?;
            let mut w = WriteBatch::new(&db);
            w.put_cf(META, HEAD, g.manifest())
                .map_err(io::Error::other)?;
            w.put_cf(META, SEQ, seal(0u64.to_be_bytes().to_vec()))
                .map_err(io::Error::other)?;
            w.commit_and_flush_wal(true).map_err(io::Error::other)?;
            drop(db);
            File::open(&data)?.sync_all()?;
            File::open(&base)?.sync_all()?;
            #[cfg(feature = "drc-test-support")]
            super::crash::cut("init_db");

            g.complete_init()?;
        }
        g.validate_layout()?;
        require(fs::read_dir(&base)?.count() == 1)?;
        g.check_entry(&data, true)?;
        for e in fs::read_dir(&data)? {
            g.check_entry(&e?.path(), false)?;
        }
        let db = DBEngine::open_existing_strict(conf, read_only, 64).map_err(io::Error::other)?;
        g.check()?;
        let header = db
            .get(HEAD)
            .map_err(io::Error::other)?
            .ok_or_else(invalid)?;
        require(header == g.manifest())?;
        let seq = db.get(SEQ).map_err(io::Error::other)?.ok_or_else(invalid)?;
        let high = u64::from_be_bytes(checked(&seq)?.try_into().map_err(|_| invalid())?);
        Ok(Self { db, high })
    }
}

#[cfg(test)]
mod tests {
    use super::super::{
        record::{specimen, Record},
        volume::fixture,
    };
    use super::*;
    #[test]
    fn reopen_strict_index() -> io::Result<()> {
        let (_tmp, s) = fixture();
        let g = VolumeGuard::acquire(s.clone(), Mode::InitEmpty)?;
        let index = Index::open(&g, Mode::InitEmpty, false)?;
        let item = specimen(1);
        let mut w = WriteBatch::new(&index.db);
        w.put_cf(META, file_key(1), item.encode()?).unwrap();
        w.put_cf(META, SEQ, seal(1u64.to_be_bytes().to_vec()))
            .unwrap();
        w.commit_and_flush_wal(true).unwrap();
        drop(index);
        drop(g);
        let g = VolumeGuard::acquire(s, Mode::OpenExisting)?;
        let index = Index::open(&g, Mode::OpenExisting, true)?;
        assert_eq!(index.high, 1);
        let b = index.db.get(file_key(1)).unwrap().unwrap();
        assert!(Record::decode(&b)? == item);
        assert!(index
            .db
            .get_cf(PAGES, item.key.encode_local_v1().unwrap())
            .unwrap()
            .is_none());
        Ok(())
    }
}
