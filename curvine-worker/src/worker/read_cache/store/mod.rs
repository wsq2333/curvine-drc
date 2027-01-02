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
        let c = coordinator::Coordinator::recover(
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
        let build = |mode| {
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
                    bytes: 16 << 20,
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
        let svc = build(Mode::InitEmpty)?;
        assert!(svc.active() && build(Mode::OpenExisting).is_err());
        svc.shutdown().await;
        assert!(!svc.active());
        let fresh = build(Mode::OpenExisting)?;
        svc.shutdown().await;
        fresh.shutdown().await;
        Ok(())
    }
}

#[cfg(feature = "drc-test-support")]
pub mod crash;
