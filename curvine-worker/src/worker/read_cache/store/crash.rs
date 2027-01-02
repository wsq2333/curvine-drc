// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Deterministic test-only crash barriers. The parent process owns termination.
use super::{
    coordinator::Coordinator,
    ledger::{Quota, Space},
    require,
    volume::{Mode, VolumeSpec},
};
use curvine_model::read_cache::{ObjectKey, PageKey, RouteKey};
use std::{cell::Cell, io, os::unix::fs::MetadataExt, path::Path};

type Hook = fn(&'static str);
thread_local! {
 static HOOK:Cell<Option<Hook>>=const{Cell::new(None)};
}
pub(super) fn cut(point: &'static str) {
    if let Some(hook) = HOOK.get() {
        hook(point)
    }
}
fn spec(root: &Path) -> io::Result<VolumeSpec> {
    let s = VolumeSpec {
        root: root.into(),
        id: 7,
        cluster: "crash".into(),
        worker: 1,
        device: root.metadata()?.dev(),
        public_devices: vec![],
        unit: 4096,
        simulated: true,
    };
    Ok(s)
}
fn open(root: &Path, mode: Mode) -> io::Result<Coordinator> {
    let s = spec(root)?;
    let q = Quota {
        pages: Space {
            bytes: 16 << 20,
            inodes: 10,
        },
        margin: Space {
            bytes: 1 << 20,
            inodes: 10,
        },
        entries: 10,
    };
    Coordinator::recover(s, mode, q, 16, |_| true)
}
fn key(name: &str) -> PageKey {
    let route = RouteKey::new("crash", 1, "d", name).unwrap();
    ObjectKey::new(route, 1, &"c".repeat(32), "\"v1\"", 3)
        .unwrap()
        .page(1 << 20, 0)
        .unwrap()
}
pub(super) fn write(c: &mut Coordinator, name: &str) -> io::Result<u64> {
    let r = c.begin(key(name), b"abc")?.ok_or_else(super::invalid)?;
    let id = r.id;
    let staged = c.stage(r, b"abc").inspect_err(|e| {
        if e.kind() == io::ErrorKind::AlreadyExists {
            cut("collision");
        }
    })?;
    require(c.publish(staged, || true)?)?;
    cut("visible");
    Ok(id)
}
pub fn exercise_stalled_delete(root: &Path, after_unlink: bool, hook: Hook) -> io::Result<()> {
    use std::sync::{atomic::AtomicBool, Arc};
    use std::time::{Duration, Instant};

    let mut c = open(root, Mode::InitEmpty)?;
    write(&mut c, "control")?;
    let a = write(&mut c, "target")?;
    c.retire(a)?;
    write(&mut c, "target")?;
    let b = write(&mut c, "other")?;
    c.retire(b)?;
    let probe = c.volume.probe.clone();
    probe.pause_delete(a, after_unlink);
    let mut driver =
        super::executor::Driver::new(c, 1, Arc::new(|_| true), Arc::new(AtomicBool::new(true)))?;
    let until = Instant::now() + Duration::from_secs(10);
    while driver.c.files.contains_key(&b) || !probe.delete_held(a) {
        require(Instant::now() < until)?;
        driver.tick()?;
        std::thread::yield_now();
    }
    require(driver.c.physical.contains(&a) && driver.c.ledger.total().inodes == 3)?;
    hook(if after_unlink {
        "slow_sync"
    } else {
        "slow_unlink"
    });
    probe.resume_delete(a);
    Ok(())
}
pub fn exercise(root: &Path, init: bool, replay: bool, hook: Hook) -> io::Result<()> {
    if init || replay {
        HOOK.set(Some(hook));
    }
    let mut c = open(
        root,
        if replay {
            Mode::OpenExisting
        } else {
            Mode::InitEmpty
        },
    )?;
    if !replay {
        write(&mut c, "control")?;
        HOOK.set(Some(hook));
        let id = write(&mut c, "target")?;
        let pin =
            super::read::Pin::acquire(&c.catalog, &key("target")).ok_or_else(super::invalid)?;
        c.retire(id)?;
        require(c.reclaimable(id).is_none())?;
        drop(pin);
        cut("unpinned");
        let successor = write(&mut c, "target")?;
        require(successor > id)?;
        cut("successor");
        let proof = c.volume.remove(&c.reclaimable(id).unwrap())?;
        c.release(proof)?;
    }
    HOOK.set(None);
    Ok(())
}
/// Independent read-only inventory for the crash driver. Do not run repair
/// or use Coordinator accounting to establish the expected counts.
pub fn inventory(root: &Path) -> io::Result<(usize, usize, usize)> {
    inventory_for(spec(root)?)
}

pub(super) fn inventory_for(volume: VolumeSpec) -> io::Result<(usize, usize, usize)> {
    use super::{
        index::*,
        record::{Owner, Record, State},
        volume::VolumeGuard,
    };
    let g = VolumeGuard::acquire(volume, Mode::OpenExisting)?;
    let db = Index::open(&g, Mode::OpenExisting, true)?;
    let mut files = std::collections::HashMap::new();
    let mut owners = std::collections::HashMap::new();
    for pair in db.db.bulk_scan(META).map_err(io::Error::other)? {
        let (k, v) = pair.map_err(io::Error::other)?;
        if k.as_ref() == HEAD || k.as_ref() == SEQ {
            continue;
        }
        if k.starts_with(b"o") {
            let o = Owner::decode(&v)?;
            require(k.as_ref() == owner_key(o.id) && owners.insert(o.id, o).is_none())?;
        } else {
            let r = Record::decode(&v)?;
            require(k.as_ref() == file_key(r.id) && files.insert(r.id, r).is_none())?;
        }
    }
    let mut live = 0;
    for pair in db.db.bulk_scan(PAGES).map_err(io::Error::other)? {
        let (k, v) = pair.map_err(io::Error::other)?;
        let r = Record::decode(&v)?;
        require(
            r.state == State::Live
                && files.get(&r.id) == Some(&r)
                && PageKey::decode_local_v1(&k).as_ref() == Some(&r.key),
        )?;
        live += 1;
    }
    let mut count = 0;
    for e in g.pages.read_dir()? {
        let e = e?;
        let id = u64::from_str_radix(
            e.file_name()
                .to_str()
                .and_then(|s| s.split_once('.'))
                .ok_or_else(super::invalid)?
                .0,
            16,
        )
        .map_err(|_| super::invalid())?;
        let f = g.checked_file(&e.path())?;
        let blocks = e.metadata()?.blocks();
        require(
            owners.get(&id) == Some(&g.owner(&f, id, 1)?)
                && files.get(&id).is_some_and(|r| r.charge == blocks * 512),
        )?;
        count += 1;
    }
    require(
        owners.keys().all(|id| files.contains_key(id))
            && live == files.values().filter(|r| r.state == State::Live).count(),
    )?;
    Ok((files.len(), owners.len(), count))
}
pub fn inspect(root: &Path) -> io::Result<bool> {
    let c = open(root, Mode::OpenExisting)?;
    let catalog = c.catalog.lock();
    let target = catalog.contains_key(&key("target"));
    require(
        catalog.contains_key(&key("control"))
            && catalog.len() == 1 + usize::from(target)
            && c.ledger.total().inodes == catalog.len() as u64
            && c.ledger.total().bytes == 4096 * catalog.len() as u64
            && c.volume.pages.read_dir()?.count() == catalog.len(),
    )?;
    let mut allocated = 0;
    for f in c.volume.pages.read_dir()? {
        let e = f?;
        let bytes = std::fs::read(e.path())?;
        require(bytes.starts_with(b"DRCP\x01") && bytes.ends_with(b"abc"))?;
        allocated += e.metadata()?.blocks() * 512;
    }
    require(allocated == c.ledger.total().bytes)?;
    for entry in catalog.values() {
        require(c.volume.verify(&entry.record, entry.owner)?.as_deref() == Some(&b"abc"[..]))?;
    }
    Ok(target)
}
#[cfg(test)]
thread_local! {
 pub(super) static FAULT:Cell<Option<&'static str>>=const{ Cell::new(None) };
}
#[cfg(test)]
pub(super) fn checkpoint(step: &str, healthy: &std::sync::atomic::AtomicBool) -> io::Result<()> {
    if FAULT.get() == Some(step) {
        healthy.store(false, std::sync::atomic::Ordering::Release);
        return Err(io::Error::from_raw_os_error(libc::EIO));
    }
    Ok(())
}
#[test]
fn failed_submission_and_lost_confirmation() -> io::Result<()> {
    use super::coordinator::fixture;
    let cases = [
        "intent_submit",
        "intent_ack",
        "bind_submit",
        "bind_ack",
        "publish_submit",
        "publish_ack",
    ];
    for step in cases {
        let (_tmp, mut c) = fixture();
        let s = c.volume.spec.clone();
        let limits = c.ledger.limits;
        let k = key("target");
        FAULT.set(Some(step));
        let intent = c.begin(k.clone(), b"abc");
        let publishing = step.starts_with("publish");
        if step.starts_with("bind") {
            assert!(c.stage(intent?.unwrap(), b"abc").is_err());
        } else if publishing {
            let record = intent?.unwrap();
            let staged = c.stage(record, b"abc")?;
            assert!(c.publish(staged, || true).is_err());
        } else {
            assert!(intent.is_err());
        }
        FAULT.set(None);
        assert!(c.ensure().is_err());
        assert!(c.catalog.lock().is_empty());
        assert_eq!(c.ledger.total().inodes, 1);
        assert_eq!(c.volume.pages.read_dir()?.count(), usize::from(publishing));
        assert!(c.begin(k.clone(), b"abc").is_err());
        drop(c);
        let c = Coordinator::recover(s, Mode::OpenExisting, limits, 64, |_| true)?;
        assert_eq!(c.catalog.lock().contains_key(&k), step == "publish_ack");
        assert_eq!(c.ledger.total().inodes, u64::from(step == "publish_ack"));
    }
    Ok(())
}
