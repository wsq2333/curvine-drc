// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! The coordinator is the sole mutator. Entries survive logical cancellation.
use super::{invalid, require, volume::VolumeGuard};
use std::{collections::HashMap, io, os::fd::AsRawFd};

#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub struct Space {
    pub bytes: u64,
    pub inodes: u64,
}
impl Space {
    pub fn fits(self, limit: Self) -> bool {
        self.bytes <= limit.bytes && self.inodes <= limit.inodes
    }
    fn add(self, b: Self) -> Option<Self> {
        Some(Self {
            bytes: self.bytes.checked_add(b.bytes)?,
            inodes: self.inodes.checked_add(b.inodes)?,
        })
    }
    pub fn file(bytes: u64) -> Self {
        Self { bytes, inodes: 1 }
    }
}

#[derive(Clone, Copy)]
pub struct Quota {
    pub pages: Space,
    pub margin: Space,
    pub entries: usize,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Stage {
    Reserved,
    Writing,
    Used,
    Deleting,
}

pub(super) struct Ledger {
    pub limits: Quota,
    pub buckets: [Space; 4],
    items: HashMap<u64, (Stage, Space)>,
}

impl VolumeGuard {
    pub fn free(&self) -> io::Result<Space> {
        self.check()?;
        let mut stat = std::mem::MaybeUninit::uninit();
        // SAFETY: the root descriptor stays open and stat points to writable memory.
        if unsafe { libc::fstatvfs(self.root.as_raw_fd(), stat.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: fstatvfs initialized the structure on success.
        let stat = unsafe { stat.assume_init() };
        require(stat.f_frsize == self.spec.unit)?;
        Ok(Space {
            bytes: stat
                .f_bavail
                .checked_mul(stat.f_frsize)
                .ok_or_else(invalid)?,
            inodes: stat.f_favail,
        })
    }
    pub fn allocation(&self, len: u64) -> Option<u64> {
        let unit = self.spec.unit;
        len.checked_add(unit - 1).map(|n| n & !(unit - 1))
    }
}

impl Ledger {
    pub fn new(limits: Quota) -> io::Result<Self> {
        require(
            limits.entries > 0
                && limits.pages.bytes > 0
                && limits.pages.inodes > 0
                && limits.margin.bytes > 0
                && limits.margin.inodes > 0
                && limits.pages.add(limits.margin).is_some(),
        )?;
        Ok(Self {
            limits,
            buckets: [Space::default(); 4],
            items: HashMap::new(),
        })
    }
    pub fn total(&self) -> Space {
        self.buckets
            .iter()
            .copied()
            .try_fold(Space::default(), Space::add)
            .expect("checked when inserted")
    }
    pub fn reserve(&mut self, id: u64, bytes: u64, available: Space) -> bool {
        let charge = Space::file(bytes);
        // Outstanding writes may not yet be reflected by the free-space sample.
        let pending = self.buckets[Stage::Reserved as usize]
            .add(self.buckets[Stage::Writing as usize])
            // A timed-out writer can still allocate after retirement.
            .and_then(|v| v.add(self.buckets[Stage::Deleting as usize]))
            .and_then(|v| v.add(charge))
            .and_then(|v| v.add(self.limits.margin));
        if id == 0
            || bytes == 0
            || self.items.contains_key(&id)
            || self.items.len() >= self.limits.entries
            || !pending.is_some_and(|v| v.fits(available))
            || !self
                .total()
                .add(charge)
                .is_some_and(|v| v.fits(self.limits.pages))
        {
            return false;
        }
        self.insert(id, Stage::Reserved, charge).is_ok()
    }
    pub fn insert(&mut self, id: u64, stage: Stage, c: Space) -> io::Result<()> {
        require(!self.items.contains_key(&id) && self.total().add(c).is_some())?;
        let bucket = &mut self.buckets[stage as usize];
        *bucket = bucket.add(c).ok_or_else(invalid)?;
        self.items.insert(id, (stage, c));
        Ok(())
    }
    pub fn change(&mut self, id: u64, from: Stage, to: Option<Stage>) -> io::Result<()> {
        use Stage::*;
        require(matches!(
            (from, to),
            (Reserved, Some(Writing) | None)
                | (Writing, Some(Used | Deleting))
                | (Used, Some(Deleting))
                | (Deleting, None)
        ))?;
        let (stage, amount) = self.items.get_mut(&id).ok_or_else(invalid)?;
        require(*stage == from)?;
        let bucket = &mut self.buckets[from as usize];
        bucket.bytes -= amount.bytes;
        bucket.inodes -= amount.inodes;
        if let Some(to) = to {
            *stage = to;
            let b = &mut self.buckets[to as usize];
            *b = b.add(*amount).ok_or_else(invalid)?;
        } else {
            self.items.remove(&id);
        }
        Ok(())
    }
}

#[cfg(test)]
pub(super) fn quota() -> Quota {
    Quota {
        pages: Space {
            bytes: 16 << 20,
            inodes: 64,
        },
        margin: Space {
            bytes: 1 << 20,
            inodes: 10,
        },
        entries: 64,
    }
}
#[cfg(test)]
mod tests {
    use super::{Stage::*, *};
    #[test]
    fn independent_limits_and_delayed_refund() {
        let mut l = Ledger::new(Quota {
            pages: Space::file(4096),
            ..quota()
        })
        .unwrap();
        let free = Space {
            bytes: 1 << 24,
            inodes: 100,
        };
        assert!(!l.reserve(1, u64::MAX, free));
        assert!(!l.reserve(1, 4097, free));
        assert!(!l.reserve(1, 4096, Space { inodes: 10, ..free }));
        assert!(l.reserve(1, 4096, free));
        for (from, to) in [(Reserved, Writing), (Writing, Used), (Used, Deleting)] {
            l.change(1, from, Some(to)).unwrap();
            assert!(!l.reserve(2, 1, free));
            assert_eq!(l.total(), Space::file(4096));
        }
        l.change(1, Deleting, None).unwrap();
        assert!(l.change(1, Deleting, None).is_err());
        assert_eq!(l.total(), Space::default());
    }
    #[test]
    fn one_last_inode() {
        let (tmp, s) = super::super::volume::fixture();
        let volume = VolumeGuard::acquire(s, super::super::volume::Mode::InitEmpty).unwrap();
        let free = volume.free().unwrap();
        assert_eq!(volume.allocation(4097), Some(8192));
        assert_eq!(volume.allocation(u64::MAX), None);
        let ledger = std::sync::Mutex::new(
            Ledger::new(Quota {
                pages: Space::file(8192),
                ..quota()
            })
            .unwrap(),
        );
        std::thread::scope(|scope| {
            let jobs: Vec<_> = (1..=16)
                .map(|i| {
                    scope.spawn({
                        let l = &ledger;
                        move || l.lock().unwrap().reserve(i, 1, free)
                    })
                })
                .collect();
            assert_eq!(
                jobs.into_iter()
                    .map(|j| j.join().unwrap())
                    .filter(|x| *x)
                    .count(),
                1
            );
        });
        drop(volume);
        drop(tmp);
    }
}
