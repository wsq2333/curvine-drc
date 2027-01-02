// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

use super::{
    invalid,
    record::{Owner, Record, State},
    require,
    volume::VolumeGuard,
};
use std::{
    ffi::CString,
    fs::{File, OpenOptions},
    io::{self, Read, Seek, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
};

pub(super) struct Evidence {
    pub file: File,
    pub temp: bool,
    pub complete: bool,
}

pub(super) struct Prepared {
    pub owner: Owner,
    file: File,
    pub record: Record,
}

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

fn rename_new(dir: &File, a: &CString, b: &CString) -> io::Result<()> {
    // SAFETY: both paths are live C strings and the two names are in one private directory.
    if unsafe {
        libc::renameat2(
            dir.as_raw_fd(),
            a.as_ptr(),
            dir.as_raw_fd(),
            b.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Distinguish a local accounting refusal from any actual filesystem error.
#[derive(Debug)]
pub(super) struct NoScratch;
impl std::fmt::Display for NoScratch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DRC verification budget exhausted")
    }
}
impl std::error::Error for NoScratch {}

fn compare(
    mut file: impl Read,
    len: usize,
    crc: u32,
    expected: Option<&[u8]>,
    buf: &mut [u8],
) -> io::Result<bool> {
    require(!buf.is_empty() && expected.is_none_or(|data| data.len() == len))?;
    let mut offset = 0;
    let mut actual = 0;
    while offset < len {
        let n = buf.len().min(len - offset);
        let chunk = &mut buf[..n];
        file.read_exact(chunk)?;
        if expected.is_some_and(|data| chunk != &data[offset..offset + n]) {
            return Ok(false);
        }
        actual = crc32c::crc32c_append(actual, chunk);
        offset += n;
    }
    Ok(file.read(&mut [0])? == 0 && actual == crc)
}

impl VolumeGuard {
    /// A missing file or damage to a known payload can be repaired. Foreign
    /// identity, conflicting names and unknown formats must stop the volume.
    pub fn evidence(&self, r: &Record, owner: Option<Owner>) -> io::Result<Option<Evidence>> {
        self.page_dir()?;
        let mut found = None;
        for temp in [true, false] {
            let path = self.pages.join(r.name(temp));
            match path.symlink_metadata() {
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
                Ok(m) => require(m.is_file() && m.nlink() == 1)?,
            }
            require(found.is_none() && (!temp || r.state != State::Live))?;
            let mut file = self.checked_file(&path)?;
            require(Some(self.owner(&file, r.id, 1)?) == owner)?;
            let expected = header(self, r)?;
            let m = file.metadata()?;
            let mut actual = vec![0; m.len().min(expected.len() as u64) as usize];
            file.read_exact(&mut actual)?;
            let complete = known_header(&actual, &expected)?
                && m.len() == r.file_size()?
                && m.blocks().checked_mul(512) == Some(r.charge);
            found = Some(Evidence {
                file,
                temp,
                complete,
            });
        }
        self.page_dir()?;
        Ok(found)
    }

    pub fn verify(&self, r: &Record, owner: Owner) -> io::Result<Option<Vec<u8>>> {
        let Some(mut e) = self.evidence(r, Some(owner))? else {
            return Ok(None);
        };
        if !e.complete {
            return Ok(None);
        }
        let mut data = vec![0; r.len()];
        e.file.read_exact(&mut data)?;
        self.page_dir()?;
        Ok((e.file.read(&mut [0])? == 0 && crc32c::crc32c(&data) == r.crc).then_some(data))
    }

    pub fn verify_stream(&self, r: &Record, owner: Owner, buf: &mut [u8]) -> io::Result<bool> {
        let Some(e) = self.evidence(r, Some(owner))? else {
            return Ok(false);
        };
        let ok = e.complete && compare(e.file, r.len(), r.crc, None, buf)?;
        self.page_dir()?;
        Ok(ok)
    }

    fn read_back(&self, r: &Record, mut file: &File, data: &[u8]) -> io::Result<()> {
        let m = file.metadata()?;
        require(
            m.is_file()
                && m.dev() == self.spec.device
                && m.nlink() == 0
                && m.len() == r.file_size()?
                && m.blocks().checked_mul(512) == Some(r.charge),
        )?;
        let h = header(self, r)?;
        let mut actual = vec![0; h.len()];
        file.read_exact(&mut actual)?;
        require(h == actual)?;
        let mut scratch = self
            .bytes
            .scratch(r.len())
            .ok_or_else(|| io::Error::other(NoScratch))?;
        #[cfg(feature = "drc-test-support")]
        if self
            .probe
            .pause_verify
            .load(std::sync::atomic::Ordering::Acquire)
        {
            self.probe
                .scratch_bytes
                .store(scratch.data.len(), std::sync::atomic::Ordering::Release);
            self.probe.after_stage()?;
        }
        require(compare(
            file,
            r.len(),
            r.crc,
            Some(data),
            &mut scratch.data,
        )?)?;
        self.page_dir()?;
        Ok(())
    }

    pub fn prepare(&self, r: Record, data: &[u8]) -> io::Result<Prepared> {
        self.check()?;
        self.page_dir()?;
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
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_TMPFILE | libc::O_NOFOLLOW)
            .mode(0o600)
            .open(&self.pages)?;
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

        #[cfg(feature = "drc-test-support")]
        self.probe.check_io(1)?;
        file.write_all(data)?;
        #[cfg(feature = "drc-test-support")]
        self.probe.check_io(2)?;
        file.sync_all()?;
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("file_sync");

        file.rewind()?;
        self.read_back(&r, &file, data)?;
        let owner = self.owner(&file, r.id, 0)?;
        Ok(Prepared {
            record: r,
            file,
            owner,
        })
    }

    pub fn assign(&self, prepared: Prepared) -> io::Result<Staged> {
        let Prepared {
            file,
            record: r,
            owner,
        } = prepared;
        let dir = self.page_dir()?;
        require(self.owner(&file, r.id, 0)? == owner)?;
        let source =
            CString::new(format!("/proc/self/fd/{}", file.as_raw_fd())).map_err(|_| invalid())?;
        let tmp = CString::new(r.name(true)).map_err(|_| invalid())?;
        let dst = CString::new(r.name(false)).map_err(|_| invalid())?;
        // SAFETY: the anonymous descriptor and directory stay open. Only the
        // procfs reference to our own descriptor may be followed.
        if unsafe {
            libc::linkat(
                libc::AT_FDCWD,
                source.as_ptr(),
                dir.as_raw_fd(),
                tmp.as_ptr(),
                libc::AT_SYMLINK_FOLLOW,
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("linked");
        let named = self.checked_file(&self.pages.join(r.name(true)))?;
        require(self.owner(&named, r.id, 1)? == owner)?;
        rename_new(dir, &tmp, &dst)?;
        #[cfg(feature = "drc-test-support")]
        super::crash::cut("renamed");

        file.sync_all()?;
        #[cfg(feature = "drc-test-support")]
        self.probe.check_io(4)?;
        dir.sync_all()?;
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
    fn streaming_verification() -> io::Result<()> {
        let mut scratch = vec![0; 64 << 10];
        for n in [1, 65535, 65536, 65537, 4 << 20] {
            let data = vec![42; n];
            let crc = crc32c::crc32c(&data);
            let check = |input: &[u8], buf: &mut [u8]| compare(input, n, crc, Some(&data), buf);
            assert!(check(&data, &mut scratch)?);
            assert!(compare(data.as_slice(), n, crc, None, &mut scratch)?);
            assert!(!compare(data.as_slice(), n, crc ^ 1, None, &mut scratch)?);
            assert!(check(&data[..n - 1], &mut scratch).is_err());
            let mut changed = data.clone();
            changed.push(1);
            assert!(!check(&changed, &mut scratch)?);
            changed[n - 1] ^= 1;
            assert!(!check(&changed[..n], &mut scratch)?);
        }
        Ok(())
    }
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
    fn anonymous_until_assignment() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        let r = c.begin(specimen(1).key, b"abc")?.unwrap();
        let p = c.volume.prepare(r.clone(), b"abc")?;
        assert_eq!(p.file.metadata()?.nlink(), 0);
        assert_eq!(c.volume.pages.read_dir()?.count(), 0);
        c.bind(&p)?;
        let sentinel = c.volume.pages.join(r.name(true));
        std::fs::write(&sentinel, b"other")?;
        assert_eq!(
            c.volume.assign(p).err().unwrap().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(std::fs::read(sentinel)?, b"other");
        assert!(!c.volume.pages.join(r.name(false)).exists());
        Ok(())
    }
    #[test]
    fn staged_is_not_published() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        let r = c.begin(specimen(1).key, b"abc")?.unwrap();
        let staged = c.stage(r.clone(), b"abc")?;
        assert!(staged.into_record() == r);
        assert_eq!(c.volume.verify(&r, c.owners[&r.id])?.unwrap(), b"abc");
        assert!(c.stage(r.clone(), b"abc").is_err());
        assert_eq!(c.volume.verify(&r, c.owners[&r.id])?.unwrap(), b"abc");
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
        assert!(c.stage(r.clone(), b"bad").is_err());
        assert!(!c.volume.pages.join(r.name(false)).exists());
        std::fs::write(c.volume.pages.join(r.name(true)), b"x")?;
        assert!(c.volume.evidence(&r, None).is_err());
        Ok(())
    }
}
