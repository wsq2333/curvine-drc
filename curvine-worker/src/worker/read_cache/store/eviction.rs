// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Second-chance eviction. No node is retained after its generation retires.
use super::{coordinator::Coordinator, ledger::Space, require};
use std::{
    collections::BTreeSet,
    io,
    ops::Bound::{Excluded, Unbounded},
    sync::atomic::Ordering,
};

#[derive(Default)]
pub(super) struct Clock {
    slots: BTreeSet<u64>,
    hand: u64,
    paused: bool,
    outstanding: BTreeSet<u64>,
}

impl Clock {
    pub fn refunded(&mut self, id: u64) {
        self.outstanding.remove(&id);
    }
    pub fn track(&mut self, id: u64) {
        self.slots.insert(id);
    }
    pub fn forget(&mut self, id: u64) {
        self.slots.remove(&id);
    }
    fn next(&mut self) -> Option<u64> {
        self.hand = *self
            .slots
            .range((Excluded(self.hand), Unbounded))
            .next()
            .or_else(|| self.slots.first())?;
        Some(self.hand)
    }
    pub fn pressure(&mut self, used: Space, limit: Space) -> bool {
        let percent = |n: u64, d: u64, p: u128| u128::from(n) * 100 >= u128::from(d) * p;
        if percent(used.bytes, limit.bytes, 90) || percent(used.inodes, limit.inodes, 90) {
            self.paused = true
        }
        if u128::from(used.bytes) * 100 <= u128::from(limit.bytes) * 75
            && u128::from(used.inodes) * 100 <= u128::from(limit.inodes) * 75
        {
            self.paused = false
        }
        self.paused
    }
}

impl Coordinator {
    fn limits(&self) -> Space {
        let mut limit = self.ledger.limits.pages;
        limit.inodes = limit.inodes.min(self.ledger.limits.entries as u64);
        limit
    }
    pub fn pressured(&mut self) -> bool {
        self.clock.pressure(self.ledger.total(), self.limits())
    }
    fn should_evict(&mut self) -> bool {
        if !self.pressured() {
            return false;
        }
        let used = self.ledger.total();
        let limit = self.limits();
        let pending = self.deletes.expected;
        let above = |n: u64, d: u64| u128::from(n) * 100 > u128::from(d) * 75;
        above(used.bytes - pending.bytes, limit.bytes)
            || above(used.inodes - pending.inodes, limit.inodes)
    }
    pub fn sweep(&mut self, max: usize) -> io::Result<usize> {
        if self.clock.outstanding.len() >= self.ledger.limits.entries.min(4) || !self.should_evict()
        {
            return Ok(0);
        }
        for _ in 0..max.min(32).min(self.clock.slots.len()) {
            let Some(id) = self.clock.next() else { break };
            let Some(r) = self.files.get(&id) else {
                continue;
            };
            let victim = {
                let map = self.catalog.lock();
                let Some(e) = map.get(&r.key) else { continue };
                require(e.record.id == id)?;
                std::sync::Arc::strong_count(e) == 1 && !e.recent.swap(false, Ordering::Relaxed)
            };
            if victim && self.retire(id)? {
                self.clock.outstanding.insert(id);
                return Ok(1);
            }
        }
        Ok(0)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{coordinator::fixture, read::Pin, record::specimen};
    use super::*;
    #[test]
    fn two_dimensional_hysteresis() {
        let mut clock = Clock::default();
        let limits = Space {
            bytes: 100,
            inodes: 100,
        };
        for (b, i, expected) in [
            (90, 0, true),
            (0, 76, true),
            (75, 75, false),
            (1, 100, true),
            (76, 0, true),
            (0, 0, false),
        ] {
            assert_eq!(
                clock.pressure(
                    Space {
                        bytes: b,
                        inodes: i
                    },
                    limits
                ),
                expected
            );
        }
    }
    #[test]
    fn delayed_refunds_bound_eviction() -> io::Result<()> {
        use curvine_model::read_cache::{ObjectKey, RouteKey};
        let (_tmp, mut c) = fixture();
        for i in 0..6 {
            let key = ObjectKey::new(
                RouteKey::new("c", 1, "d", &format!("p{i}")).unwrap(),
                1,
                &"a".repeat(32),
                "\"e\"",
                3,
            )
            .unwrap()
            .page(1 << 20, 0)
            .unwrap();
            let r = c.begin(key, b"abc")?.unwrap();
            let st = c.stage(r, b"abc")?;
            c.publish(st, || true)?;
        }
        c.ledger.limits.pages.inodes = 6;
        assert_eq!(c.sweep(32)?, 0);
        for count in 1..=4 {
            assert_eq!(c.sweep(32)?, 1);
            assert_eq!(c.clock.outstanding.len(), count);
            assert_eq!(c.deletes.expected, Space::file(4096));
            let now = std::time::Instant::now();
            let (job, ticket) = c.next_delete(now)?.unwrap();
            c.deletes.defer(job.record.id, ticket, now, true)?;
            assert_eq!(c.deletes.expected, Space::default());
            assert_eq!(c.ledger.total().inodes, 6);
        }
        assert_eq!(c.sweep(32)?, 0);
        assert_eq!(c.catalog.lock().len(), 2);
        let now = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while let Some((job, _)) = c.next_delete(now)? {
            let proof = c.volume.remove(&job)?;
            c.release(proof)?;
        }
        assert_eq!(c.ledger.total().inodes, 2);
        assert!(c.clock.outstanding.is_empty() && !c.pressured());
        Ok(())
    }
    #[test]
    fn clock_skips_pinned_and_recent_pages() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        c.ledger.limits.pages.inodes = 1;
        let r = c.begin(specimen(1).key, b"abc")?.unwrap();
        let stage = c.stage(r.clone(), b"abc")?;
        c.publish(stage, || true)?;
        let pin = Pin::acquire(&c.catalog, &r.key).unwrap();
        assert_eq!(c.sweep(1)?, 0);
        drop(pin);
        assert_eq!(c.sweep(1)?, 0);
        assert_eq!(c.sweep(1)?, 1);
        assert_eq!(c.sweep(1)?, 0);
        assert!(c.pressured());
        let proof = c.volume.remove(&c.reclaimable(r.id).unwrap())?;
        c.release(proof)?;
        assert!(!c.pressured());
        Ok(())
    }
}
