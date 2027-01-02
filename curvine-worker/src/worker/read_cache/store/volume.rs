// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

use super::{checked, invalid, require, seal};
use curvine_sys::FsStats;
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
};

#[derive(Clone)]
pub struct VolumeSpec {
    pub root: PathBuf,
    pub id: u128,
    pub cluster: String,
    pub worker: u32,
    pub device: u64,
    pub public_devices: Vec<u64>,
    pub unit: u64,
    #[cfg(any(test, feature = "drc-test-support"))]
    pub simulated: bool,
}
#[derive(Clone, Copy)]
pub enum Mode {
    InitEmpty,
    OpenExisting,
}

pub struct VolumeGuard {
    pub spec: VolumeSpec,
    pub bytes: super::super::budget::Usage,
    #[cfg(feature = "drc-test-support")]
    pub probe: std::sync::Arc<super::Probe>,
    pub(super) root: File,
    pub pages: PathBuf,
    mount: u64,
    pages_dir: Option<File>,
}

// Release the advisory lock on the last guard, even when another thread
// spawned a child that has not closed its inherited descriptors at exec yet.
// The coordinator drops its DB first and each physical job owns a guard.
impl Drop for VolumeGuard {
    fn drop(&mut self) {
        let _ = self.root.unlock();
    }
}

fn mount_id(f: &File) -> io::Result<u64> {
    let info = fs::read_to_string(format!("/proc/self/fdinfo/{}", f.as_raw_fd()))?;
    info.lines()
        .find_map(|s| s.strip_prefix("mnt_id:")?.trim().parse().ok())
        .ok_or_else(invalid)
}

fn directory(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
        .open(path)
}

impl VolumeGuard {
    #[cfg(any(test, feature = "drc-test-support"))]
    pub fn acquire(spec: VolumeSpec, mode: Mode) -> io::Result<Self> {
        Self::metered(
            spec,
            mode,
            super::super::budget::Usage::new(super::super::budget::VERIFY_CHUNK),
        )
    }
    pub fn metered(
        spec: VolumeSpec,
        mode: Mode,
        bytes: super::super::budget::Usage,
    ) -> io::Result<Self> {
        let p = &spec.root;
        require(
            p.is_absolute()
                && p.canonicalize()?.as_os_str() == p.as_os_str()
                && p.parent().is_some(),
        )?;
        require(
            spec.id != 0
                && spec.worker != 0
                && !spec.cluster.trim().is_empty()
                && spec.cluster.len() <= 256
                && spec.unit.is_power_of_two()
                && spec.unit >= 512
                && spec.device != 0
                && !spec.public_devices.contains(&spec.device),
        )?;
        let root = directory(p)?;
        let m = root.metadata()?;
        // SAFETY: geteuid has no preconditions.
        require(
            m.uid() == unsafe { libc::geteuid() }
                && m.mode() & 0o077 == 0
                && m.dev() == spec.device,
        )?;
        let mount = mount_id(&root)?;
        #[cfg(any(test, feature = "drc-test-support"))]
        let simulated = spec.simulated;
        #[cfg(not(any(test, feature = "drc-test-support")))]
        let simulated = false;
        if !simulated {
            let mut fs = std::mem::MaybeUninit::uninit();
            // SAFETY: valid root descriptor and writable statfs output.
            if unsafe { libc::fstatfs(root.as_raw_fd(), fs.as_mut_ptr()) } != 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: the syscall initialized fs on success.
            let fs = unsafe { fs.assume_init() };
            require(fs.f_type == libc::EXT4_SUPER_MAGIC)?;
            require(
                p.parent().ok_or_else(invalid)?.metadata()?.dev() != m.dev()
                    && m.blksize() == spec.unit,
            )?;
        }
        root.try_lock().map_err(io::Error::other)?;
        let mut guard = Self {
            pages_dir: None,
            bytes,
            #[cfg(feature = "drc-test-support")]
            probe: Default::default(),
            pages: p.join("pages"),
            root,
            spec,
            mount,
        };
        guard.check()?;
        let root = &guard.spec.root;
        match mode {
            Mode::InitEmpty => {
                require(fs::read_dir(root)?.next().is_none())?;
                let mut marker = File::create_new(root.join("INITIALIZING"))?;
                marker.write_all(&guard.manifest())?;
                marker.sync_all()?;
                #[cfg(feature = "drc-test-support")]
                super::crash::cut("init_marker");

                fs::create_dir(&guard.pages)?;
                fs::create_dir(root.join("index"))?;
                guard.root.sync_all()?;
            }
            Mode::OpenExisting => {
                let manifest = root.join("MANIFEST");
                guard.check_entry(&manifest, false)?;
                require(manifest.metadata()?.len() <= 512)?;
                let raw = fs::read(manifest)?;
                checked(&raw)?;
                require(raw == guard.manifest())?;
                guard.validate_layout()?;
            }
        }
        guard.pages_dir = Some(directory(&guard.pages)?);
        guard.page_dir()?;
        Ok(guard)
    }
    pub fn check(&self) -> io::Result<()> {
        let path = &self.spec.root;
        let dir = directory(path)?;
        let m = dir.metadata()?;
        require(
            m.ino() == self.root.metadata()?.ino()
                && m.dev() == self.spec.device
                && mount_id(&dir)? == self.mount
                && m.mode() & 0o077 == 0,
        )?;
        FsStats::new(path.to_str().ok_or_else(invalid)?)
            .check_dir()
            .map_err(|_| invalid())
    }
    pub fn check_entry(&self, p: &Path, dir: bool) -> io::Result<()> {
        let m = p.symlink_metadata()?;
        require(if dir {
            m.is_dir()
        } else {
            m.is_file() && m.nlink() == 1
        })?;
        let handle = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(p)?;
        require(handle.metadata()?.dev() == self.spec.device && mount_id(&handle)? == self.mount)
    }
    pub fn page_dir(&self) -> io::Result<&File> {
        self.open_page_dir()?;
        self.pages_dir.as_ref().ok_or_else(invalid)
    }
    /// Use an independent open file description for each deletion's directory sync.
    pub fn open_page_dir(&self) -> io::Result<File> {
        self.check()?;
        let pinned = self.pages_dir.as_ref().ok_or_else(invalid)?;
        let current = directory(&self.pages)?;
        require(
            current.metadata()?.ino() == pinned.metadata()?.ino()
                && mount_id(&current)? == self.mount
                && mount_id(pinned)? == self.mount,
        )?;
        Ok(current)
    }
    pub fn checked_file(&self, path: &Path) -> io::Result<File> {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let m = file.metadata()?;
        require(
            m.is_file()
                && m.nlink() == 1
                && m.dev() == self.spec.device
                && mount_id(&file)? == self.mount
                && path.symlink_metadata()?.ino() == m.ino(),
        )?;
        Ok(file)
    }

    pub fn owner(&self, file: &File, id: u64, links: u64) -> io::Result<super::record::Owner> {
        let m = file.metadata()?;
        require(
            m.is_file()
                && m.nlink() == links
                && m.dev() == self.spec.device
                && mount_id(file)? == self.mount,
        )?;
        let mask = libc::STATX_INO | libc::STATX_BTIME;
        let mut st = std::mem::MaybeUninit::<libc::statx>::uninit();
        // SAFETY: the file descriptor is borrowed, the empty path is terminated,
        // and statx writes the output structure on success.
        if unsafe {
            libc::statx(
                file.as_raw_fd(),
                c"".as_ptr(),
                libc::AT_EMPTY_PATH,
                mask,
                st.as_mut_ptr(),
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: successful statx initialized the result. Require both fields.
        let st = unsafe { st.assume_init() };
        require(st.stx_mask & mask == mask && st.stx_ino == m.ino())?;
        let owner = super::record::Owner {
            volume: self.spec.id,
            id,
            device: m.dev(),
            inode: m.ino(),
            seconds: st.stx_btime.tv_sec,
            nanos: st.stx_btime.tv_nsec,
        };
        owner.encode()?;
        Ok(owner)
    }

    pub fn validate_layout(&self) -> io::Result<()> {
        self.check()?;
        for e in fs::read_dir(&self.spec.root)? {
            require(matches!(
                e?.file_name().to_str(),
                Some("pages" | "index" | "MANIFEST")
            ))?;
        }
        self.check_entry(&self.pages, true)?;
        self.check_entry(&self.spec.root.join("index"), true)
    }
    pub fn manifest(&self) -> Vec<u8> {
        let s = &self.spec;
        let mut out = b"DRCV\x02".to_vec();
        out.extend(s.id.to_be_bytes());
        out.extend(s.worker.to_be_bytes());
        out.extend(s.unit.to_be_bytes());
        out.extend(s.cluster.as_bytes());
        seal(out)
    }
    pub fn complete_init(&self) -> io::Result<()> {
        self.check()?;
        let p = &self.spec.root;
        let target = p.join("MANIFEST");
        require(!target.try_exists()?)?;
        fs::rename(p.join("INITIALIZING"), target)?;
        self.root.sync_all()?;
        self.validate_layout()
    }
}

#[cfg(test)]
pub(super) fn fixture() -> (tempfile::TempDir, VolumeSpec) {
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().unwrap();
    fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let spec = VolumeSpec {
        device: root.metadata().unwrap().dev(),
        root,
        id: 1,
        worker: 1,
        cluster: "c".into(),
        unit: 4096,
        public_devices: vec![],
        simulated: true,
    };
    (tmp, spec)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn descriptor_evidence() -> io::Result<()> {
        let (_tmp, s) = fixture();
        let g = VolumeGuard::acquire(s, Mode::InitEmpty)?;
        let p = g.pages.join("evidence");
        fs::write(&p, b"x")?;
        let f = g.checked_file(&p)?;
        let owner = g.owner(&f, 1, 1)?;
        assert_eq!(g.owner(&g.checked_file(&p)?, 1, 1)?, owner);
        assert_ne!(
            super::super::record::Owner {
                seconds: owner.seconds + 1,
                ..owner
            },
            owner
        );
        assert!(g.owner(&f, 1, 0).is_err());
        let link = g.pages.join("link");
        std::os::unix::fs::symlink(&p, &link)?;
        assert!(g.checked_file(&link).is_err());
        fs::hard_link(&p, g.pages.join("alias"))?;
        assert!(g.checked_file(&p).is_err());
        Ok(())
    }
    #[test]
    fn exclusive_volume() {
        let (_tmp, s) = fixture();
        let g = VolumeGuard::acquire(s.clone(), Mode::InitEmpty).unwrap();
        g.complete_init().unwrap();
        assert!(VolumeGuard::acquire(s.clone(), Mode::OpenExisting).is_err());
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .env_clear()
            .env("DRC_TEST_LOCK", &s.root)
            .args([
                "--exact",
                "worker::read_cache::store::volume::tests::contender",
            ])
            .output()
            .unwrap();
        assert!(
            child.status.success() && String::from_utf8_lossy(&child.stdout).contains("1 passed")
        );
        // Model a transient inherited descriptor independently of fork timing.
        let inherited = g.root.try_clone().unwrap();
        drop(g);
        VolumeGuard::acquire(s.clone(), Mode::OpenExisting).unwrap();
        drop(inherited);
        let mut wrong = s.clone();
        wrong.id += 1;
        assert!(VolumeGuard::acquire(wrong, Mode::OpenExisting).is_err());
        assert!(VolumeGuard::acquire(s, Mode::InitEmpty).is_err());
    }
    #[test]
    fn contender() {
        if let Some(root) = std::env::var_os("DRC_TEST_LOCK") {
            assert!(directory(Path::new(&root)).unwrap().try_lock().is_err());
        }
    }
    #[test]
    fn reject_previous_volume_before_index_open() -> io::Result<()> {
        let (_tmp, s) = fixture();
        let g = VolumeGuard::acquire(s.clone(), Mode::InitEmpty)?;
        g.complete_init()?;
        let mut raw = checked(&g.manifest())?.to_vec();
        assert_eq!(&raw[..5], b"DRCV\x02");
        raw[4] = 1;
        let previous = seal(raw);
        let path = s.root.join("MANIFEST");
        fs::write(&path, &previous)?;
        drop(g);
        assert!(VolumeGuard::acquire(s, Mode::OpenExisting).is_err());
        assert_eq!(fs::read(path)?, previous);
        Ok(())
    }
    #[test]
    fn incomplete_and_public_volumes_fail_closed() {
        let (_tmp, mut s) = fixture();
        s.public_devices.push(s.device);
        assert!(VolumeGuard::acquire(s.clone(), Mode::InitEmpty).is_err());
        s.public_devices.clear();
        VolumeGuard::acquire(s.clone(), Mode::InitEmpty).unwrap();
        assert!(VolumeGuard::acquire(s, Mode::OpenExisting).is_err());
    }
}
