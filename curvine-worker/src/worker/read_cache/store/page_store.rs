// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

use super::{
    invalid,
    record::{Record, State},
    require,
    volume::VolumeGuard,
};
use std::{
    ffi::CString,
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    os::{
        fd::AsRawFd,
        unix::{
            ffi::OsStrExt,
            fs::{MetadataExt, OpenOptionsExt},
        },
    },
    path::Path,
};

/// Only a successful read-back and durable rename can produce a Staged value.
pub(super) struct Staged(Record);
impl Staged {
    pub fn into_record(self) -> Record {
        self.0
    }
}

fn header(g: &VolumeGuard, r: &Record) -> io::Result<Vec<u8>> {
    let mut immutable = r.clone();
    immutable.state = State::Writing;
    let record = immutable.encode()?;
    let mut h = b"DRCP\x01".to_vec();
    h.extend(g.spec.id.to_be_bytes());
    h.extend((record.len() as u32).to_be_bytes());
    h.extend(record);
    Ok(h)
}

/// Only classify truncation after proving ownership independently.
#[cfg(test)]
fn known_header(actual: &[u8], expected: &[u8]) -> io::Result<bool> {
    if actual.starts_with(b"DRCP") && actual.len() >= 5 {
        require(actual[4] == 1)?;
    }
    if actual.len() < 25 {
        return Ok(false);
    }
    require(expected.starts_with(actual))?;
    Ok(actual.len() == expected.len())
}

fn rename_new(src: &Path, dst: &Path) -> io::Result<()> {
    let a = CString::new(src.as_os_str().as_bytes()).map_err(|_| invalid())?;
    let b = CString::new(dst.as_os_str().as_bytes()).map_err(|_| invalid())?;
    // SAFETY: both paths are live C strings and the two names are in one private directory.
    if unsafe {
        libc::renameat2(
            libc::AT_FDCWD,
            a.as_ptr(),
            libc::AT_FDCWD,
            b.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

impl VolumeGuard {
    pub fn verify(&self, r: &Record, temp: bool) -> io::Result<Vec<u8>> {
        self.check()?;
        self.check_entry(&self.pages, true)?;
        let path = self.pages.join(r.name(temp));
        let mut file = self.checked_file(&path)?;
        let m = file.metadata()?;
        require(
            m.is_file()
                && m.dev() == self.spec.device
                && m.nlink() == 1
                && m.len() == r.file_size()?
                && m.blocks().checked_mul(512) == Some(r.charge),
        )?;
        let h = header(self, r)?;
        let mut actual = vec![0; h.len()];
        file.read_exact(&mut actual)?;
        require(h == actual)?;
        let mut data = vec![0; r.len()];
        file.read_exact(&mut data)?;
        require(file.read(&mut [0])? == 0 && crc32c::crc32c(&data) == r.crc)?;
        self.check()?;
        Ok(data)
    }

    pub fn stage(&self, r: Record, data: &[u8]) -> io::Result<Staged> {
        self.check()?;
        self.check_entry(&self.pages, true)?;
        require(
            r.state == State::Writing
                && data.len() == r.len()
                && self.allocation(r.file_size()?) == Some(r.charge),
        )?;
        #[cfg(feature = "drc-test-support")]
        if self
            .probe
            .deny_space
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(io::Error::from_raw_os_error(libc::ENOSPC));
        }
        #[cfg(feature = "drc-test-support")]
        if self
            .probe
            .deny_quota
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(io::Error::from_raw_os_error(libc::EDQUOT));
        }
        let tmp = self.pages.join(r.name(true));
        let dst = self.pages.join(r.name(false));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)?;
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("created");

        // SAFETY: this private regular file is open and sizes are bounded by the page format.
        let err = unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, r.file_size()? as i64) };
        if err != 0 {
            return Err(io::Error::from_raw_os_error(err));
        }
        file.write_all(&header(self, &r)?)?;
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("partial");

        file.write_all(data)?;
        file.sync_all()?;
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("file_sync");

        drop(file);
        require(self.verify(&r, true)? == data)?;
        rename_new(&tmp, &dst)?;
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("renamed");

        File::open(&self.pages)?.sync_all()?;
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("dir_sync");

        self.check()?;
        #[cfg(feature = "drc-test-support")]
        self.probe.after_stage()?;
        Ok(Staged(r))
    }
}

#[cfg(test)]
mod tests {
    use super::super::{coordinator::fixture, record::specimen};
    use super::*;
    #[test]
    fn version_precedes_length() -> io::Result<()> {
        let mut h = b"DRCP\x01".to_vec();
        h.resize(64, 0);
        for n in [0, 3, 5, 7, 24, 25, 63] {
            assert!(!known_header(&h[..n], &h)?);
        }
        assert!(known_header(&h, &h)?);
        assert!(!known_header(b"corrupt", &h)?);
        assert!(known_header(b"DRCP\x02", &h).is_err());
        assert!(known_header(&[0; 25], &h).is_err());
        Ok(())
    }
    #[test]
    fn staged_is_not_published() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        let r = c.begin(specimen(1).key, b"abc")?.unwrap();
        let staged = c.volume.stage(r.clone(), b"abc")?;
        assert!(staged.into_record() == r);
        assert_eq!(c.volume.verify(&r, false)?, b"abc");
        assert!(c.volume.stage(r.clone(), b"abc").is_err());
        assert_eq!(c.volume.verify(&r, false)?, b"abc");
        assert!(c
            .index
            .db
            .get_cf("pages", r.key.encode_local_v1().unwrap())
            .unwrap()
            .is_none());
        Ok(())
    }
    #[test]
    fn corrupted_staging_is_never_renamed() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        let r = c.begin(specimen(1).key, b"abc")?.unwrap();
        assert!(c.volume.stage(r.clone(), b"bad").is_err());
        assert!(!c.volume.pages.join(r.name(false)).exists());
        std::fs::write(c.volume.pages.join(r.name(true)), b"x")?;
        assert!(c.volume.verify(&r, true).is_err());
        Ok(())
    }
}
