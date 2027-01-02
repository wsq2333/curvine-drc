// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Isolated, fail-closed local page storage.
use std::io;
fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}
fn require(ok: bool) -> io::Result<()> {
    if ok {
        Ok(())
    } else {
        Err(invalid())
    }
}
fn checked(bytes: &[u8]) -> io::Result<&[u8]> {
    let (body, tail) = bytes.split_last_chunk::<4>().ok_or_else(invalid)?;
    require(crc32c::crc32c(body) == u32::from_be_bytes(*tail))?;
    Ok(body)
}
fn seal(mut b: Vec<u8>) -> Vec<u8> {
    b.extend(crc32c::crc32c(&b).to_be_bytes());
    b
}
mod coordinator;
mod eviction;
mod executor;
mod index;
mod ledger;
mod page_store;
mod read;
mod reclaim;
mod record;
mod recovery;
mod storage;
mod volume;
pub use ledger::{Quota, Space};
pub(super) use storage::Storage;
pub use storage::StorageLimits;
pub use volume::{Mode, VolumeSpec};

/// Only used by an explicit, pre-traffic Service builder.
pub struct StoreOptions {
    pub volume: VolumeSpec,
    pub mode: Mode,
    pub quota: Quota,
    pub scan_limit: usize,
    pub limits: StorageLimits,
}

impl Storage {
    pub(super) fn open(
        opts: StoreOptions,
        bytes: super::budget::Usage,
        allowed: executor::Access,
    ) -> io::Result<std::sync::Arc<Self>> {
        let limits = opts.limits;
        require(
            (1..=64).contains(&limits.readers)
                && (1..=64).contains(&limits.writers)
                && (1..=4096).contains(&limits.depth)
                && limits.retained_bytes > 0
                && !limits.fill_timeout.is_zero()
                && std::time::Instant::now()
                    .checked_add(limits.fill_timeout)
                    .is_some(),
        )?;
        ledger::Ledger::new(opts.quota)?;
        let c = coordinator::Coordinator::recover_metered(
            bytes,
            opts.volume,
            opts.mode,
            opts.quota,
            opts.scan_limit,
            |k| allowed(k),
        )?;
        Self::start(c, opts.limits, allowed)
    }
}

#[cfg(test)]
mod lifecycle {
    use super::*;
    use crate::worker::read_cache::service::tests::service_with_budget;
    use curvine_rpc::read_cache::auth::Peer;
    use std::time::Duration;
    #[tokio::test]
    async fn drain_before_reopen() -> io::Result<()> {
        let (_tmp, s) = volume::fixture();
        let build = |mode, bytes| {
            let worker = Peer::Worker {
                cluster: "c".into(),
                id: 1,
                session: 2,
                endpoint: "127.0.0.1:1".parse().unwrap(),
            };
            let budget = std::sync::Arc::new(crate::worker::read_cache::budget::Budget::new(
                crate::worker::read_cache::budget::Limits {
                    connections: 1,
                    handshakes: 1,
                    tasks: 1,
                    waiters: 1,
                    per_key: 1,
                    heads: 1,
                    gets: 1,
                    bytes,
                },
            ));
            let (svc, _) = service_with_budget(worker, budget);
            svc.with_storage(StoreOptions {
                volume: s.clone(),
                mode,
                quota: ledger::quota(),
                scan_limit: 100,
                limits: StorageLimits {
                    readers: 1,
                    writers: 1,
                    depth: 1,
                    retained_bytes: 4 << 20,
                    fill_timeout: Duration::from_secs(2),
                },
            })
        };
        let floor = (12 << 20) + (64 << 10);
        for n in [12 << 20, floor - 1] {
            assert!(build(Mode::InitEmpty, n).is_err());
            assert_eq!(s.root.read_dir()?.count(), 0);
        }
        let svc = build(Mode::InitEmpty, floor)?;
        assert!(svc.active() && build(Mode::OpenExisting, floor).is_err());
        svc.shutdown().await;
        assert!(!svc.active());
        let fresh = build(Mode::OpenExisting, floor)?;
        svc.shutdown().await;
        fresh.shutdown().await;
        Ok(())
    }
}

#[cfg(feature = "drc-test-support")]
pub mod crash;
/// Test-only events for deterministic fill and origin-denial integration tests.
#[cfg(feature = "drc-test-support")]
#[derive(Default)]
pub struct Probe {
    pub disk_reads: std::sync::atomic::AtomicUsize,
    pub publications: std::sync::atomic::AtomicUsize,
    pub staged: tokio::sync::Notify,
    pub sealed: tokio::sync::Notify,
    pub read_held: tokio::sync::Notify,
    pub reclaimed: tokio::sync::Notify,
    reader: parking_lot::Mutex<bool>,
    read_release: parking_lot::Condvar,
    pub deny_quota: std::sync::atomic::AtomicBool,
    pub pause_verify: std::sync::atomic::AtomicBool,
    pub scratch_bytes: std::sync::atomic::AtomicUsize,
    pub fail_delete: std::sync::atomic::AtomicU64,
    deletes: parking_lot::Mutex<std::collections::BTreeMap<u64, (bool, bool)>>,
    delete_release: parking_lot::Condvar,
    pub fail_io: std::sync::atomic::AtomicU8,
    pub deny_space: std::sync::atomic::AtomicBool,
    paused: parking_lot::Mutex<bool>,
    release: parking_lot::Condvar,
}
#[cfg(feature = "drc-test-support")]
impl Probe {
    pub fn pause_delete(&self, id: u64, after_unlink: bool) {
        assert!(self
            .deletes
            .lock()
            .insert(id, (after_unlink, false))
            .is_none());
    }
    pub fn delete_held(&self, id: u64) -> bool {
        self.deletes.lock().get(&id).is_some_and(|gate| gate.1)
    }
    pub fn resume_delete(&self, id: u64) {
        self.deletes.lock().remove(&id);
        self.delete_release.notify_all();
    }
    fn deletion_point(&self, id: u64, after_unlink: bool) {
        let mut gates = self.deletes.lock();
        if let Some((phase, arrived)) = gates.get_mut(&id) {
            if *phase == after_unlink {
                assert!(!*arrived, "duplicate deletion");
                *arrived = true;
                assert!(
                    !self
                        .delete_release
                        .wait_while_for(
                            &mut gates,
                            |map| map.contains_key(&id),
                            std::time::Duration::from_secs(30)
                        )
                        .timed_out(),
                    "missing delete release"
                );
            }
        }
    }
    fn check_io(&self, stage: u8) -> io::Result<()> {
        if self.fail_io.load(std::sync::atomic::Ordering::Acquire) == stage {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        Ok(())
    }
    pub fn pause_read(&self) {
        *self.reader.lock() = true;
    }
    pub fn resume_read(&self) {
        *self.reader.lock() = false;
        self.read_release.notify_all();
    }
    fn before_read(&self) -> bool {
        let mut held = self.reader.lock();
        if *held {
            self.read_held.notify_one();
        }
        !self
            .read_release
            .wait_while_for(&mut held, |v| *v, std::time::Duration::from_secs(15))
            .timed_out()
    }
    pub fn pause(&self) {
        *self.paused.lock() = true;
    }
    pub fn resume(&self) {
        *self.paused.lock() = false;
        self.release.notify_all();
    }
    fn after_stage(&self) -> io::Result<()> {
        self.staged.notify_one();
        let mut gate = self.paused.lock();
        if self
            .release
            .wait_while_for(&mut gate, |v| *v, std::time::Duration::from_secs(15))
            .timed_out()
        {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(())
    }
}
