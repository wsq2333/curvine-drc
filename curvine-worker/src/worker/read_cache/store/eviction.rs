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
}

impl Clock {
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
    pub fn pressured(&mut self) -> bool {
        let total = self.ledger.total();
        let mut limit = self.ledger.limits.pages;
        limit.inodes = limit.inodes.min(self.ledger.limits.entries as u64);
        self.clock.pressure(total, limit)
    }
    pub fn sweep(&mut self, max: usize) -> io::Result<usize> {
        let mut count = 0;
        for _ in 0..max.min(self.clock.slots.len()) {
            if !self.pressured() {
                break;
            }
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
                count += 1;
                // Do not retire an entire volume while the first unlink is pending.
                break;
            }
        }
        Ok(count)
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
    fn clock_skips_pinned_and_recent_pages() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        c.ledger.limits.pages.inodes = 1;
        let r = c.begin(specimen(1).key, b"abc")?.unwrap();
        let stage = c.volume.stage(r.clone(), b"abc")?;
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
