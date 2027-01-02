// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Second-chance eviction. No node is retained after its generation retires.
use super::{coordinator::Coordinator, ledger::Space, require};
use std::{
    collections::BTreeSet,
    io,
    ops::Bound::{Excluded, Unbounded},
    sync::atomic::Ordering,
    time::{Duration, Instant},
};

#[derive(Clone, Copy)]
struct NeedSpace {
    bytes: u64,
    until: Instant,
}

#[derive(Default)]
pub(super) struct Clock {
    slots: BTreeSet<u64>,
    hand: u64,
    paused: bool,
    need: Option<NeedSpace>,
    outstanding: BTreeSet<u64>,
}

impl Clock {
    // This is a bounded hint only. No page, generation, or reservation is retained.
    pub fn request(&mut self, bytes: u64, until: Instant, now: Instant) {
        if now < until && self.need.is_none_or(|n| n.until <= now) {
            self.need = Some(NeedSpace {
                bytes,
                until: until.min(now + Duration::from_secs(1)),
            });
        }
    }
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
    fn should_evict(&mut self, now: Instant) -> io::Result<bool> {
        let high = self.pressured();
        let used = self.ledger.total();
        let limit = self.limits();
        let pending = self.deletes.expected;
        if high {
            self.clock.need = None;
            let above = |n: u64, d: u64| u128::from(n) * 100 > u128::from(d) * 75;
            return Ok(above(used.bytes - pending.bytes, limit.bytes)
                || above(used.inodes - pending.inodes, limit.inodes));
        }
        let Some(need) = self.clock.need else {
            return Ok(false);
        };
        if now >= need.until || self.clock.slots.is_empty() {
            self.clock.need = None;
            return Ok(false);
        }
        // Recheck physical free space before retiring any more files.
        let next = self.index.high.checked_add(1).ok_or_else(super::invalid)?;
        if self.ledger.admit(next, need.bytes, self.volume.free()?)
            != Err(super::ledger::Refusal::Quota)
        {
            self.clock.need = None;
            return Ok(false);
        }
        let deficit = Space {
            bytes: need
                .bytes
                .saturating_sub(limit.bytes.saturating_sub(used.bytes)),
            inodes: u64::from(used.inodes >= limit.inodes),
        };
        let live = self.ledger.buckets[super::ledger::Stage::Used as usize];
        let deleting = self.ledger.buckets[super::ledger::Stage::Deleting as usize];
        if deficit.bytes > live.bytes + deleting.bytes
            || deficit.inodes > live.inodes + deleting.inodes
        {
            self.clock.need = None;
            return Ok(false);
        }
        Ok(!deficit.fits(pending))
    }
    pub fn sweep(&mut self, max: usize) -> io::Result<usize> {
        if !self.should_evict(Instant::now())?
            || self.clock.outstanding.len() >= self.ledger.limits.entries.min(4)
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
    fn demand_expires_without_refresh_or_double_eviction() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        let r = c.begin(specimen(1).key, b"abc")?.unwrap();
        let stage = c.stage(r, b"abc")?;
        c.publish(stage, || true)?;
        c.ledger.limits.pages.bytes = 8191;
        let now = Instant::now();
        c.clock.request(4096, now + Duration::from_secs(5), now);
        c.clock.request(
            8192,
            now + Duration::from_secs(6),
            now + Duration::from_millis(500),
        );
        assert!(c.should_evict(now)?);
        assert!(!c.should_evict(now + Duration::from_secs(1))?);
        assert!(c.clock.need.is_none());
        c.clock.request(8192, now + Duration::from_secs(1), now);
        assert!(!c.should_evict(now)?);
        c.clock.request(4096, now + Duration::from_secs(1), now);
        c.ledger.limits.margin.bytes = c.volume.free()?.bytes;
        assert!(!c.should_evict(now)?);
        assert_eq!(c.catalog.lock().len(), 1);
        Ok(())
    }
    #[test]
    fn pending_deletion_only_offsets_projection() -> io::Result<()> {
        use curvine_model::read_cache::{ObjectKey, RouteKey};
        let (_tmp, mut c) = fixture();
        for name in ["a", "b"] {
            let key = ObjectKey::new(
                RouteKey::new("c", 1, "d", name).unwrap(),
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
        c.ledger.limits.pages.bytes = 12287;
        let key = specimen(1).key;
        assert!(c.begin(key.clone(), b"abc")?.is_none());
        assert_eq!(c.sweep(32)?, 0);
        assert_eq!(c.sweep(32)?, 1);
        assert_eq!(c.sweep(32)?, 0);
        assert!(c.begin(key.clone(), b"abc")?.is_none());
        assert_eq!(c.ledger.total().bytes, 8192);
        let (r, _) = c.next_delete(Instant::now())?.unwrap();
        let proof = c.volume.remove(&r)?;
        c.release(proof)?;
        assert_eq!(c.sweep(32)?, 0);
        assert!(c.clock.need.is_none());
        assert!(c.begin(key, b"abc")?.is_some());
        Ok(())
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
