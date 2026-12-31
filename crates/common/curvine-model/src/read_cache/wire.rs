// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Public object descriptions. A public mapping id is allocated by the trusted
//! directory. Never serialize MountInfo or its credential-dependent fingerprint.
use super::{ObjectKey, PageKey, RouteKey};
pub use curvine_proto::DrcErrorCode as Failure;
use curvine_proto::{DrcObject, DrcPage, DrcScope, DrcTarget};

pub const VERSION: u32 = 1;
pub const MAX_PAGE: u32 = 4 << 20;

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Binding {
    pub cluster: String,
    pub domain: String,
    pub mount_id: u32,
    pub generation: u64,
    pub mapping_id: String,
    pub page_size: u32,
    pub block_size: u64,
}

impl Binding {
    pub fn valid(&self) -> bool {
        self.generation != 0
            && self.block_size != 0
            && matches!(self.page_size, 1048576 | MAX_PAGE)
            && [&self.cluster, &self.domain, &self.mapping_id]
                .iter()
                .all(|s| !s.trim().is_empty() && s.len() <= 256)
    }

    pub fn scope(&self, relative: &str) -> Option<DrcScope> {
        if !self.valid() || relative.len() > 4096 {
            return None;
        }
        RouteKey::new(&self.cluster, self.mount_id, &self.domain, relative)?;
        Some(DrcScope {
            cluster: Some(self.cluster.clone()),
            domain: Some(self.domain.clone()),
            mount_id: Some(self.mount_id),
            generation: Some(self.generation),
            mapping_id: Some(self.mapping_id.clone()),
            relative: Some(relative.to_owned()),
        })
    }

    pub fn route(&self, scope: &DrcScope) -> Option<RouteKey> {
        let relative = scope.relative.as_deref()?;
        if self.scope(relative)? != *scope {
            return None;
        }
        RouteKey::new(&self.cluster, self.mount_id, &self.domain, relative)
    }

    /// Only used for structural validation, never for storage or reading from the origin.
    fn checked_object(&self, description: &DrcObject) -> Option<ObjectKey> {
        let length = description.length?;
        if length > self.block_size {
            return None;
        }
        ObjectKey::new(
            self.route(description.scope.as_ref()?)?,
            self.generation,
            &self.mapping_id,
            description.etag.as_deref()?,
            length,
        )
    }

    pub fn page(&self, description: &DrcObject, number: u64) -> Option<DrcPage> {
        // Reuse the same bounds and ETag grammar on both sides.
        self.checked_object(description)?
            .page(self.page_size, number)?;
        Some(DrcPage {
            object: Some(description.clone()),
            format: Some(1),
            size: Some(self.page_size),
            number: Some(number),
        })
    }

    pub fn range(&self, page: &DrcPage) -> Option<std::ops::Range<u64>> {
        let desc = page.object.as_ref()?;
        if self.page(desc, page.number?)? != *page {
            return None;
        }
        let key: PageKey = self
            .checked_object(desc)?
            .page(self.page_size, page.number?)?;
        Some(key.range())
    }
}

pub fn valid_target(t: &DrcTarget) -> bool {
    t.version == Some(VERSION)
        && t.worker_id.is_some_and(|id| id > 0)
        && [t.session, t.epoch, t.remaining_ms]
            .iter()
            .all(|n| n.is_some_and(|v| v > 0))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn drc_wire_requires_full_identity_and_checked_ranges() {
        let b = Binding {
            cluster: "c".into(),
            domain: "d".into(),
            mount_id: 0,
            generation: 1,
            mapping_id: "alias".into(),
            page_size: 1 << 20,
            block_size: 2 << 20,
        };
        assert!(b.scope("../other").is_none());
        let mut d = DrcObject {
            scope: b.scope("p"),
            etag: Some("\"v1\"".into()),
            length: Some((1 << 20) + 1),
        };
        let mut p = b.page(&d, 1).unwrap();
        assert_eq!(b.range(&p), Some((1 << 20)..((1 << 20) + 1)));
        p.number = None;
        assert!(b.range(&p).is_none());
        assert!(b.page(&d, u64::MAX).is_none());
        for field in 0..4 {
            let mut bad = d.clone();
            let scope = bad.scope.as_mut().unwrap();
            match field {
                0 => scope.mount_id = None,
                1 => scope.domain = Some("another".into()),
                2 => scope.mapping_id = Some("stale".into()),
                _ => scope.generation = Some(2),
            }
            assert!(b.page(&bad, 0).is_none());
        }
        d.etag = Some("weak".into());
        assert!(b.page(&d, 0).is_none());
        let mut t = DrcTarget {
            version: Some(1),
            worker_id: Some(1),
            session: Some(1),
            epoch: Some(1),
            remaining_ms: Some(5),
        };
        assert!(valid_target(&t));
        t.version = Some(2);
        assert!(!valid_target(&t));
    }
}
