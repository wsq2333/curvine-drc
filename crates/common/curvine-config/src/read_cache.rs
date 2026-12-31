// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Opt-in DRC policy. No change to the persisted MountInfo or ordinary mounts.
use crate::MasterConf;
use curvine_fs_api::Path;
use curvine_model::read_cache::{canonical_relative, ObjectKey, RouteKey};
use curvine_model::{MountInfo, Provider};
use serde::Deserialize;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReadCachePolicy {
    pub enabled: bool,
    pub immutable: bool,
    pub cluster: String,
    pub domain: String,
    pub generation: u64,
}

pub struct CacheMount {
    policy: ReadCachePolicy,
    info: MountInfo,
    mapping: String,
    block: u64,
}

impl ReadCachePolicy {
    /// Called only with a trusted, dedicated mount snapshot. Never derive the
    /// authorization domain from a client request or a cached file status.
    pub fn validate(
        self,
        m: &MountInfo,
        limits: &MasterConf,
        legacy_rt: bool,
    ) -> Result<Option<CacheMount>, &'static str> {
        if !self.enabled {
            return Ok(None);
        }
        let block = m.block_size.ok_or("explicit block size required")?;
        let root = m.ufs_path.strip_suffix('/').unwrap_or(&m.ufs_path);
        let prefix = m.cv_path.strip_prefix('/').ok_or("invalid cache mount")?;
        if !self.immutable
            || self.cluster.trim().is_empty()
            || self.domain.trim().is_empty()
            || self.generation == 0
            || legacy_rt
            || !m.is_read_only_cache_mode()
            || m.write_cache
            || m.bind_of.is_some()
            || m.bind_sub_path.is_some()
            || m.provider != Some(Provider::Opendal)
            || block <= 0
            || block < limits.min_block_size
            || block >= limits.max_block_size
            || !canonical_relative(prefix)
            || !root
                .strip_prefix("oss://")
                .is_some_and(|p| canonical_relative(p) && p.contains('/'))
            || !m
                .properties
                .get("oss.endpoint")
                .is_some_and(|v| !v.trim().is_empty())
        {
            return Err("invalid immutable OSS cache mount");
        }
        let mapping = m
            .load_hint_fingerprint()
            .map_err(|_| "invalid mount fingerprint")?;
        Ok(Some(CacheMount {
            policy: self,
            info: m.clone(),
            mapping,
            block: block as u64,
        }))
    }
}

impl CacheMount {
    /// Called by the trusted directory when provisioning a dedicated mount.
    /// The public alias is independent of the credential-bearing fingerprint.
    pub fn binding(
        &self,
        mapping_id: &str,
        page_size: u32,
    ) -> Option<curvine_model::read_cache::wire::Binding> {
        let b = curvine_model::read_cache::wire::Binding {
            cluster: self.policy.cluster.clone(),
            domain: self.policy.domain.clone(),
            mount_id: self.info.mount_id,
            generation: self.policy.generation,
            mapping_id: mapping_id.to_owned(),
            page_size,
            block_size: self.block,
        };
        b.valid().then_some(b)
    }

    pub fn same_mapping(&self, other: &Self) -> bool {
        self.mapping == other.mapping
            && self.policy.generation == other.policy.generation
            && self.policy.cluster == other.policy.cluster
            && self.policy.domain == other.policy.domain
    }

    pub fn info(&self) -> &MountInfo {
        &self.info
    }

    /// Return false for EOF-only objects, oversized files or a source known
    /// not to support conditional reads. Only legal before selecting DRC.
    pub fn eligible(&self, length: u64, offset: u64, conditional: bool) -> bool {
        conditional && offset < length && length <= self.block
    }

    pub fn route_key(&self, target: &str) -> Option<RouteKey> {
        let relative = target.strip_prefix(&self.info.cv_path)?.strip_prefix('/')?;
        RouteKey::new(
            &self.policy.cluster,
            self.info.mount_id,
            &self.policy.domain,
            relative,
        )
    }

    /// Reconstruct the exact key using the same mount mapping as the RT reader.
    pub fn source(&self, route: &RouteKey) -> Option<Path> {
        let target = format!("{}/{}", self.info.cv_path, route.relative());
        if &self.route_key(&target)? != route {
            return None;
        }
        let path = Path::new(&target).ok()?;
        if path.full_path() != target {
            return None;
        }
        let source = self.info.get_ufs_path(&path).ok()?;
        let root = self.info.ufs_path.trim_end_matches('/');
        if source.full_path().strip_prefix(root)?.strip_prefix('/')? != route.relative()
            || !canonical_relative(source.path().strip_prefix('/')?)
        {
            return None;
        }
        Some(source)
    }

    pub fn object(&self, route: &RouteKey, length: u64, etag: &str) -> Option<ObjectKey> {
        self.source(route)?;
        if !self.eligible(length, 0, true) {
            return None;
        }
        ObjectKey::new(
            route.clone(),
            self.policy.generation,
            &self.mapping,
            etag,
            length,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_model::{AccessMode, WriteType};
    fn policy() -> ReadCachePolicy {
        ReadCachePolicy {
            enabled: true,
            immutable: true,
            cluster: "c".into(),
            domain: "d".into(),
            generation: 1,
        }
    }

    #[test]
    fn read_cache_policy_is_opt_in_and_scoped() {
        let mut m = MountInfo {
            cv_path: "/cache".into(),
            ufs_path: "oss://bucket/root".into(),
            block_size: Some(1 << 20),
            provider: Some(Provider::Opendal),
            write_type: WriteType::CacheMode,
            ..Default::default()
        };
        let limits = MasterConf::default();
        let off: ReadCachePolicy = serde_json::from_str("{}").unwrap();
        assert!(off.validate(&m, &limits, false).unwrap().is_none());
        assert!(policy().validate(&m, &limits, false).is_err());
        m.properties
            .insert("oss.endpoint".into(), "https://example.invalid".into());
        assert!(policy().validate(&m, &limits, true).is_err());
        let view = policy().validate(&m, &limits, false).unwrap().unwrap();
        let b = 1 << 20;
        for n in [0, b - 1, b, b + 1] {
            assert_eq!(view.eligible(n, 0, true), n != 0 && n <= b);
        }
        assert!(view.eligible(b, b - 1, true));
        assert!(!view.eligible(b, b, true) && !view.eligible(b, 0, false));
        for p in ["/cache2/a", "/cache/../a", "/cache/%2f", "/cache//a"] {
            assert!(view.route_key(p).is_none());
        }
        let r = view.route_key("/cache/a").unwrap();
        assert_eq!(view.source(&r).unwrap().full_path(), "oss://bucket/root/a");
        assert!(view
            .source(&RouteKey::new("c", m.mount_id, "other", "a").unwrap())
            .is_none());
        let binding = view.binding("public", 1 << 20).unwrap();
        assert!(view.binding("", 1 << 20).is_none());
        assert!(view.binding("public", 8 << 20).is_none());
        assert!(view.same_mapping(&view));
        assert!(binding.route(&binding.scope("a").unwrap()).unwrap() == r);
        let mut next = policy();
        next.generation += 1;
        let other = next.validate(&m, &limits, false).unwrap().unwrap();
        assert!(!view.same_mapping(&other));
        assert!(other
            .binding("public", 1 << 20)
            .unwrap()
            .route(&binding.scope("a").unwrap())
            .is_none());
        m.access_mode = AccessMode::ReadWrite;
        assert!(policy().validate(&m, &limits, false).is_err());
    }
}
