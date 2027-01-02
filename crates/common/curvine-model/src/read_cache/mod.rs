// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! DRC identities. Full keys determine equality, never a routing hash.
//! Membership and local writer epochs do not identify object content.
use std::ops::Range;

mod disk;
pub mod ring;
pub mod wire;

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct RouteKey {
    cluster: String,
    mount: u32,
    domain: String,
    relative: String,
}

/// Reject aliases instead of silently normalizing an authorized path.
pub fn canonical_relative(path: &str) -> bool {
    path.trim() == path
        && !path.contains(['%', '?', '#', '\\'])
        && !path.chars().any(char::is_control)
        && !path.split('/').any(|s| matches!(s, "" | "." | ".."))
}

impl RouteKey {
    pub fn new(cluster: &str, mount: u32, domain: &str, relative: &str) -> Option<Self> {
        if cluster.trim().is_empty() || domain.trim().is_empty() || !canonical_relative(relative) {
            return None;
        }
        Some(Self {
            cluster: cluster.into(),
            mount,
            domain: domain.into(),
            relative: relative.into(),
        })
    }

    pub fn relative(&self) -> &str {
        &self.relative
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ObjectKey {
    route: RouteKey,
    generation: u64,
    mapping: String,
    etag: String,
    length: u64,
}

impl ObjectKey {
    /// Same strong validator grammar as the read-through ReadObject.
    pub fn new(
        route: RouteKey,
        generation: u64,
        mapping: &str,
        etag: &str,
        length: u64,
    ) -> Option<Self> {
        if generation == 0
            || mapping.is_empty()
            || !(1..=i64::MAX as u64).contains(&length)
            || !(3..=1024).contains(&etag.len())
            || !etag.starts_with('"')
            || !etag.ends_with('"')
            || !etag.as_bytes()[1..etag.len() - 1]
                .iter()
                .all(|b| matches!(b, 0x21 | 0x23..=0x7e))
        {
            return None;
        }
        Some(Self {
            route,
            generation,
            mapping: mapping.into(),
            etag: etag.into(),
            length,
        })
    }

    pub fn route(&self) -> &RouteKey {
        &self.route
    }
    pub fn etag(&self) -> &str {
        &self.etag
    }
    pub fn length(&self) -> u64 {
        self.length
    }

    pub fn page(&self, size: u32, number: u64) -> Option<PageKey> {
        let start = number.checked_mul(u64::from(size))?;
        if size == 0 || start >= self.length {
            return None;
        }
        Some(PageKey {
            object: self.clone(),
            format: 1,
            size,
            number,
        })
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct PageKey {
    object: ObjectKey,
    format: u16,
    size: u32,
    number: u64,
}

impl PageKey {
    pub fn object(&self) -> &ObjectKey {
        &self.object
    }
    pub fn range(&self) -> Range<u64> {
        // Constructed only by ObjectKey::page with start < length <= i64::MAX.
        let start = self.number * u64::from(self.size);
        start..(start + u64::from(self.size)).min(self.object.length)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn read_cache_full_keys_and_bounds() {
        for bad in [
            "", "/a", "a/", "a//b", "a/./b", "../b", "%2e", "a?b", "a#b", "a\\b", " x", "x\n",
        ] {
            assert!(RouteKey::new("c", 1, "d", bad).is_none());
        }
        let route = RouteKey::new("c", 1, "d", "a/b").unwrap();
        let make = |r, g, m: &str, tag: &str| ObjectKey::new(r, g, m, tag, 6);
        for tag in ["", "\"\"", "W/\"v\"", "\"a\"b\"", "\"a\n\""] {
            assert!(make(route.clone(), 1, "m", tag).is_none());
        }
        let a = make(route.clone(), 1, "m", "\"v\"").unwrap();
        for other in [
            make(RouteKey::new("c", 1, "e", "a/b").unwrap(), 1, "m", "\"v\""),
            make(route.clone(), 2, "m", "\"v\""),
            make(route.clone(), 1, "n", "\"v\""),
            make(route, 1, "m", "\"w\""),
        ] {
            assert!(other.unwrap().page(4, 0) != a.page(4, 0));
        }
        assert_eq!(a.page(4, 1).unwrap().range(), 4..6);
        assert!(a.page(0, 0).is_none() && a.page(4, 2).is_none());
        assert!(a.page(4, 1 << 62).is_none());
        assert!(a.page(4, 0) != a.page(8, 0));
    }
}
