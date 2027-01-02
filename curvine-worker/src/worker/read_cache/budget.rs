// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Nonblocking admission. No DRC charge is borrowed from the block store.
use bytes::Bytes;
use std::sync::{
    atomic::{AtomicUsize, Ordering::Relaxed},
    Arc,
};

#[derive(Clone)]
pub struct Usage {
    count: Arc<AtomicUsize>,
    limit: usize,
}

pub struct Charge(Arc<AtomicUsize>, usize);
impl Drop for Charge {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Relaxed);
    }
}

impl Usage {
    #[cfg(target_os = "linux")]
    pub(crate) fn can_fit(&self, amount: usize) -> bool {
        amount <= self.limit
    }
    pub fn new(limit: usize) -> Self {
        Self {
            count: Arc::default(),
            limit,
        }
    }

    pub fn reserve(&self, amount: usize) -> Option<Charge> {
        self.count
            .fetch_update(Relaxed, Relaxed, |used| {
                used.checked_add(amount).filter(|&n| n <= self.limit)
            })
            .ok()?;
        Some(Charge(self.count.clone(), amount))
    }

    pub fn used(&self) -> usize {
        self.count.load(Relaxed)
    }
}

#[cfg(target_os = "linux")]
pub(crate) const VERIFY_CHUNK: usize = 64 << 10;

#[cfg(target_os = "linux")]
pub(crate) struct Scratch {
    // Fields drop in declaration order, so memory goes away before the charge.
    pub data: Box<[u8]>,
    _charge: Charge,
}

#[cfg(target_os = "linux")]
impl Usage {
    pub(crate) fn scratch(&self, len: usize) -> Option<Scratch> {
        let n = len.min(VERIFY_CHUNK);
        if n == 0 {
            return None;
        }
        let charge = self.reserve(n)?;
        Some(Scratch {
            data: vec![0; n].into_boxed_slice(),
            _charge: charge,
        })
    }
    pub(crate) fn fits_storage(&self, page: usize, retained: usize, writers: usize) -> bool {
        page.checked_mul(2)
            .and_then(|n| retained.checked_add(n))
            .and_then(|n| n.checked_add(writers.checked_mul(VERIFY_CHUNK)?))
            .is_some_and(|n| self.can_fit(n))
    }
}

pub struct Limits {
    pub connections: usize,
    pub handshakes: usize,
    pub tasks: usize,
    pub waiters: usize,
    pub per_key: usize,
    pub heads: usize,
    pub gets: usize,
    pub bytes: usize,
}

pub struct Budget {
    pub connections: Usage,
    pub handshakes: Usage,
    pub tasks: Usage,
    pub waiters: Usage,
    pub per_key: usize,
    pub heads: Usage,
    pub gets: Usage,
    pub bytes: Usage,
}

impl Budget {
    pub fn local_page(&self, len: usize) -> Option<PageReservation> {
        Some(PageReservation {
            _get: None,
            _scratch: None,
            retained: self.bytes.reserve(len)?,
        })
    }
    pub fn new(l: Limits) -> Self {
        Self {
            connections: Usage::new(l.connections),
            handshakes: Usage::new(l.handshakes),
            tasks: Usage::new(l.tasks),
            waiters: Usage::new(l.waiters),
            per_key: l.per_key,
            heads: Usage::new(l.heads),
            gets: Usage::new(l.gets),
            bytes: Usage::new(l.bytes),
        }
    }

    /// Charge the receive buffer and a possible contiguous copy before GET.
    pub fn page(&self, len: usize) -> Option<PageReservation> {
        if len == 0 {
            return None;
        }
        Some(PageReservation {
            _get: Some(self.gets.reserve(1)?),
            _scratch: Some(self.bytes.reserve(len)?),
            retained: self.bytes.reserve(len)?,
        })
    }

    pub fn idle(&self) -> bool {
        [
            &self.connections,
            &self.handshakes,
            &self.tasks,
            &self.waiters,
            &self.heads,
            &self.gets,
            &self.bytes,
        ]
        .iter()
        .all(|u| u.used() == 0)
    }
}

pub struct PageReservation {
    _get: Option<Charge>,
    _scratch: Option<Charge>,
    retained: Charge,
}

struct ChargedPage {
    bytes: Bytes,
    _charge: Charge,
}

impl AsRef<[u8]> for ChargedPage {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl PageReservation {
    /// The owner follows every slice, even if the task and table have gone.
    pub fn finish(self, bytes: Bytes) -> Option<Bytes> {
        if bytes.len() != self.retained.1 {
            return None;
        }
        Some(Bytes::from_owner(ChargedPage {
            bytes,
            _charge: self.retained,
        }))
    }
}

#[cfg(test)]
pub(crate) fn fixture() -> Arc<Budget> {
    Arc::new(Budget::new(Limits {
        connections: 64,
        handshakes: 64,
        tasks: 64,
        waiters: 64,
        per_key: 48,
        heads: 1,
        gets: 1,
        bytes: 8 << 20,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    #[cfg(target_os = "linux")]
    fn scratch_and_get_share_exact_budget() {
        let page = 4 << 20;
        let floor = 3 * page + VERIFY_CHUNK;
        let mut b = Arc::try_unwrap(fixture()).ok().unwrap();
        b.bytes = Usage::new(floor);
        assert!(b.bytes.fits_storage(page, page, 1));
        assert!(!Usage::new(floor - 1).fits_storage(page, page, 1));
        assert!(!b.bytes.fits_storage(page, page, 2));
        assert!(!b.bytes.fits_storage(page, usize::MAX, 1));
        assert!(!b.bytes.fits_storage(page, page, usize::MAX));
        let retained = b
            .page(page)
            .unwrap()
            .finish(Bytes::from(vec![1; page]))
            .unwrap();
        let chunk = b.bytes.scratch(page).unwrap();
        let second = b.page(page).unwrap();
        assert_eq!(retained.len() + chunk.data.len() + 2 * page, floor);
        assert_eq!(b.bytes.used(), floor);
        assert!(b.bytes.scratch(1).is_none());
        drop((second, retained));
        assert_eq!(b.bytes.used(), VERIFY_CHUNK);
        drop(chunk);
        assert!(b.idle());
    }

    #[test]
    fn checked_charges_roll_back_and_follow_the_last_slice() {
        let usage = Usage::new(usize::MAX);
        let all = usage.reserve(usize::MAX).unwrap();
        assert!(usage.reserve(1).is_none());
        drop(all);
        assert_eq!(usage.used(), 0);
        let b = fixture();
        assert!(b.page((4 << 20) + 1).is_none() && b.idle());
        assert!(b
            .page(4)
            .unwrap()
            .finish(Bytes::from_static(b"bad"))
            .is_none());
        assert!(b.idle());
        let ticket = b.page(4).unwrap();
        assert_eq!(b.bytes.used(), 8);
        assert!(b.page(1).is_none());
        let mut page = ticket.finish(Bytes::from_static(b"data")).unwrap();
        let tail = page.split_off(3);
        drop(page);
        assert_eq!(b.gets.used(), 0);
        assert_eq!(b.bytes.used(), 4);
        assert_eq!(tail.as_ref(), b"a");
        drop(tail);
        assert!(b.idle());
    }
}
