// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Independently provisioned direct access. No recursive open or hint path.
use curvine_client_core::{
    block::WriteLimiter,
    read_cache::{
        pool::Pool,
        transport::{charged, Answer},
    },
};
use curvine_config::read_cache::CacheMount;
use curvine_model::read_cache::wire::Failure::{self, *};
use curvine_proto::{DrcPage, DrcScope};
use curvine_ufs_opendal::read_cache::{PageSource, SourceError};
use std::sync::{Arc, Weak};
use tokio::{
    sync::Semaphore,
    time::{timeout_at, Instant},
};

fn classify(e: SourceError) -> Failure {
    match e {
        SourceError::Invalid => DrcInvalid,
        SourceError::Denied => DrcDenied,
        SourceError::Changed => DrcChanged,
        SourceError::Unavailable => DrcOriginUnavailable,
        SourceError::NotFound => DrcNotFound,
        SourceError::Throttled => DrcThrottled,
    }
}

pub struct DirectGrant {
    pool: Weak<Pool>,
    source: Arc<PageSource>,
    expires: Instant,
    slots: Semaphore,
    calls: WriteLimiter,
    bytes: WriteLimiter,
}

impl DirectGrant {
    /// The provisioning authority compares the actual mappings once, outside RPC.
    pub fn new(
        pool: &Arc<Pool>,
        trusted: &CacheMount,
        source: Arc<PageSource>,
        expires: Instant,
        concurrency: usize,
        requests_per_sec: u64,
        bytes_per_sec: u64,
    ) -> Option<Self> {
        let b = pool.binding();
        if !source.mount().same_mapping(trusted)
            || source.mount().binding(&b.mapping_id, b.page_size).as_ref() != Some(b)
            || expires <= Instant::now()
            || !pool.active()
            || concurrency == 0
            || concurrency > Semaphore::MAX_PERMITS
            || requests_per_sec == 0
            || bytes_per_sec == 0
        {
            return None;
        }
        Some(Self {
            pool: Arc::downgrade(pool),
            source,
            expires: expires.min(pool.expires()),
            slots: Semaphore::new(concurrency),
            calls: WriteLimiter::new(requests_per_sec),
            bytes: WriteLimiter::new(bytes_per_sec),
        })
    }
    pub fn check(&self, pool: &Arc<Pool>) -> Result<(), Failure> {
        if !pool.active()
            || Instant::now() >= self.expires
            || !self.pool.ptr_eq(&Arc::downgrade(pool))
        {
            return Err(DrcDenied);
        }
        Ok(())
    }

    pub async fn stat(
        &self,
        pool: &Arc<Pool>,
        scope: &DrcScope,
        deadline: Instant,
    ) -> Result<Answer, Failure> {
        self.check(pool)?;
        let route = pool.binding().route(scope).ok_or(DrcDenied)?;
        let _slot = self.slots.try_acquire().map_err(|_| DrcBusy)?;
        let until = deadline.min(self.expires);
        let value = timeout_at(until, async {
            self.calls.acquire(1).await;
            self.check(pool)?;
            if Instant::now() >= until {
                return Err(DrcDeadline);
            }
            self.source.stat(&route).await.map_err(classify)
        })
        .await
        .map_err(|_| DrcDeadline)??;
        self.check(pool)?;
        Ok(Answer::Stat {
            length: value.length,
            etag: value.object.map(|o| o.etag().to_owned()),
            modified_ms: value.modified_ms,
            expires: until,
        })
    }

    pub async fn page(
        &self,
        pool: &Arc<Pool>,
        page: &DrcPage,
        deadline: Instant,
    ) -> Result<bytes::Bytes, Failure> {
        self.check(pool)?;
        let b = pool.binding();
        let r = b.range(page).ok_or(DrcInvalid)?;
        let desc = page.object.as_ref().ok_or(DrcInvalid)?;
        let route = b
            .route(desc.scope.as_ref().ok_or(DrcInvalid)?)
            .ok_or(DrcDenied)?;
        let key = self
            .source
            .mount()
            .object(
                &route,
                desc.length.ok_or(DrcInvalid)?,
                desc.etag.as_deref().ok_or(DrcInvalid)?,
            )
            .ok_or(DrcDenied)?
            .page(b.page_size, page.number.ok_or(DrcInvalid)?)
            .ok_or(DrcInvalid)?;
        let len = (r.end - r.start) as u32;
        let _slot = self.slots.try_acquire().map_err(|_| DrcBusy)?;
        let _scratch = pool.reserve(len)?;
        let retained = pool.reserve(len)?;
        let until = deadline.min(self.expires);
        let result = timeout_at(until, async {
            self.calls.acquire(1).await;
            self.bytes.acquire(len as usize).await;
            self.check(pool)?;
            if Instant::now() >= until {
                return Err(DrcDeadline);
            }
            self.source.read_page(&key).await.map_err(classify)
        })
        .await
        .map_err(|_| DrcDeadline)??;
        self.check(pool)?;
        charged(result, retained)
    }
}

#[cfg(all(test, feature = "drc-test-support"))]
mod tests {
    use super::*;
    use curvine_client_core::read_cache::pool::Limits;
    use curvine_config::{read_cache::ReadCachePolicy, MasterConf};
    use curvine_model::{read_cache::ring::Snapshot, MountInfo, Provider};
    use curvine_rpc::read_cache::{
        auth::{ClientAuth, Peer},
        fixture::directory,
    };
    use std::time::Duration;

    #[tokio::test]
    async fn no_direct_without_matching_authority_and_budget() {
        let m = MountInfo {
            cv_path: "/cache".into(),
            ufs_path: "oss://bucket/root".into(),
            provider: Some(Provider::Opendal),
            block_size: Some(8 << 20),
            properties: [
                ("oss.endpoint", "https://example.invalid"),
                ("oss.accessKeyId", "fixture"),
                ("oss.accessKeySecret", "fixture"),
            ]
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect(),
            ..Default::default()
        };
        let mount = |generation| {
            ReadCachePolicy {
                enabled: true,
                immutable: true,
                cluster: "c".into(),
                domain: "d".into(),
                generation,
            }
            .validate(&m, &MasterConf::default(), false)
            .unwrap()
            .unwrap()
        };
        let end = Instant::now() + Duration::from_secs(30);
        let mut identities = directory(vec![Peer::Reader("r".into())], end);
        let auth = ClientAuth::new(
            identities.pop().unwrap(),
            "worker.invalid".try_into().unwrap(),
        )
        .unwrap();
        let snapshot = Snapshot {
            cluster: "c".into(),
            epoch: 1,
            members: vec![],
        };
        let binding = mount(1).binding("m", 4 << 20).unwrap();
        let pool = Pool::new(
            binding,
            auth,
            end,
            snapshot,
            end,
            Limits {
                connections: 1,
                idle: 1,
                idle_time: Duration::from_secs(1),
                bytes: 8 << 20,
            },
        )
        .unwrap();
        let source = Arc::new(PageSource::new(mount(1)).unwrap());
        assert!(DirectGrant::new(&pool, &mount(2), source.clone(), end, 1, 1, 1).is_none());
        assert!(DirectGrant::new(&pool, &mount(1), source.clone(), end, 1, 1, 0).is_none());
        let grant = DirectGrant::new(&pool, &mount(1), source, end, 1, 1, 1).unwrap();
        let scope = pool.binding().scope("key").unwrap();
        let page = pool
            .binding()
            .page(
                &curvine_proto::DrcObject {
                    scope: Some(scope.clone()),
                    etag: Some("\"v1\"".into()),
                    length: Some(4),
                },
                0,
            )
            .unwrap();
        assert_eq!(
            grant
                .page(&pool, &page, Instant::now() + Duration::from_millis(10))
                .await,
            Err(DrcDeadline)
        );
        assert_eq!(pool.usage(), (0, 0, 0));
        pool.revoke();
        assert!(matches!(
            grant.stat(&pool, &scope, end).await,
            Err(DrcDenied)
        ));
    }
}
