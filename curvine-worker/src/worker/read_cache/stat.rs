// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! One immutable source per instance: changing the mapping or generation
//! replaces the entire cache and flight table, even for identical paths.
use super::{budget::Budget, flight::FlightTable};
use curvine_model::read_cache::{
    wire::Failure::{self, *},
    RouteKey,
};
use curvine_runtime::sync::FastSyncCache;
use curvine_ufs_opendal::read_cache::{Observation, PageSource, SourceError};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::time::Instant;

pub fn classify(e: SourceError) -> Failure {
    match e {
        SourceError::Invalid => DrcInvalid,
        SourceError::Denied => DrcDenied,
        SourceError::Changed => DrcChanged,
        SourceError::Unavailable => DrcOriginUnavailable,
        SourceError::NotFound => DrcNotFound,
        SourceError::Throttled => DrcThrottled,
    }
}

#[async_trait::async_trait]
pub trait Head: Send + Sync + 'static {
    async fn head(&self, route: &RouteKey) -> Result<Observation, SourceError>;
}

#[async_trait::async_trait]
impl Head for PageSource {
    async fn head(&self, route: &RouteKey) -> Result<Observation, SourceError> {
        self.stat(route).await
    }
}

pub struct Metadata {
    pub value: Observation,
    pub expires: Instant,
}

struct Partition {
    cache: FastSyncCache<RouteKey, Arc<Metadata>>,
    live: AtomicBool,
    ttl: Duration,
    origin: Arc<dyn Head>,
    budget: Arc<Budget>,
}

impl Partition {
    fn fresh(&self, key: &RouteKey) -> Option<Arc<Metadata>> {
        self.cache.get(key).filter(|m| Instant::now() < m.expires)
    }
}

pub struct Stats {
    partition: Arc<Partition>,
    flights: FlightTable<RouteKey, Arc<Metadata>>,
}

impl Stats {
    pub fn new(
        origin: Arc<dyn Head>,
        budget: Arc<Budget>,
        capacity: u64,
        ttl: Duration,
        load_limit: Duration,
    ) -> Option<Self> {
        if capacity == 0 || ttl.is_zero() || load_limit.is_zero() {
            return None;
        }
        Instant::now().checked_add(ttl)?;
        Some(Self {
            partition: Arc::new(Partition {
                cache: FastSyncCache::new(capacity, ttl),
                live: AtomicBool::new(true),
                ttl,
                origin,
                budget: budget.clone(),
            }),
            flights: FlightTable::new(budget, load_limit),
        })
    }

    pub fn readers(&self, key: &RouteKey) -> usize {
        self.flights.readers(key)
    }

    pub async fn stat(&self, key: &RouteKey, deadline: Instant) -> Result<Arc<Metadata>, Failure> {
        let p = self.partition.clone();
        if !p.live.load(Ordering::Acquire) {
            return Err(DrcCancelled);
        }
        if Instant::now() >= deadline {
            return Err(DrcDeadline);
        }
        let value = if let Some(hit) = p.fresh(key) {
            hit
        } else {
            let route = key.clone();
            let mut sub = self.flights.join(key.clone(), move || async move {
                if let Some(hit) = p.fresh(&route) {
                    return Ok(hit);
                }
                let _charge = p.budget.heads.reserve(1).ok_or(DrcBusy)?;
                let value = p.origin.head(&route).await.map_err(classify)?;
                if !p.live.load(Ordering::Acquire) {
                    return Err(DrcCancelled);
                }
                let expires = Instant::now().checked_add(p.ttl).ok_or(DrcInvalid)?;
                let meta = Arc::new(Metadata { value, expires });
                p.cache.insert(route, meta.clone());
                Ok(meta)
            })?;
            sub.wait(deadline).await?
        };
        if !self.partition.live.load(Ordering::Acquire) {
            return Err(DrcCancelled);
        }
        if Instant::now() >= deadline || Instant::now() >= value.expires {
            return Err(DrcDeadline);
        }
        Ok(value)
    }

    pub async fn shutdown(&self) {
        self.partition.live.store(false, Ordering::Release);
        self.flights.shutdown().await;
        self.partition.cache.invalidate_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::read_cache::budget::fixture;
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::Notify;

    #[derive(Default)]
    struct Origin(AtomicUsize, Notify);
    #[async_trait::async_trait]
    impl Head for Origin {
        async fn head(&self, _: &RouteKey) -> Result<Observation, SourceError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            self.1.notified().await;
            Ok(Observation {
                length: 0,
                modified_ms: None,
                object: None,
            })
        }
    }
    #[tokio::test(start_paused = true)]
    async fn one_head_per_partition_and_ttl() {
        let origin = Arc::new(Origin::default());
        let b = fixture();
        let ttl = Duration::from_secs(5);
        let deadline = Instant::now() + ttl * 10;
        let s = Arc::new(Stats::new(origin.clone(), b.clone(), 8, ttl, ttl).unwrap());
        let k = RouteKey::new("c", 1, "d", "key").unwrap();
        let mut jobs = tokio::task::JoinSet::new();
        for _ in 0..32 {
            let (s, k) = (s.clone(), k.clone());
            jobs.spawn(async move { s.stat(&k, deadline).await.is_ok() });
        }
        for _ in 0..1000 {
            if s.readers(&k) == 32 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(s.readers(&k), 32);
        origin.1.notify_one();
        while let Some(result) = jobs.join_next().await {
            assert!(result.unwrap());
        }
        s.stat(&k, deadline).await.unwrap();
        assert_eq!(origin.0.load(Ordering::Relaxed), 1);
        tokio::time::advance(ttl).await;
        origin.1.notify_one();
        s.stat(&k, deadline).await.unwrap();
        assert_eq!(origin.0.load(Ordering::Relaxed), 2);
        let other = RouteKey::new("c", 1, "other", "key").unwrap();
        let waiting = jobs.spawn({
            let s = s.clone();
            let other = other.clone();
            async move { s.stat(&other, deadline).await.is_ok() }
        });
        for _ in 0..1000 {
            if s.readers(&other) == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(s.readers(&other), 1);
        assert!(!waiting.is_finished());
        s.shutdown().await;
        assert!(!jobs.join_next().await.unwrap().unwrap());
        assert!(matches!(s.stat(&k, deadline).await, Err(DrcCancelled)));
        assert!(b.idle());
    }
}
