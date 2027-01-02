// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Share verified bytes through response flush and optional local publication.
use super::{
    budget::Budget,
    flight::{FlightTable, Handoff, Subscription},
    stat::classify,
};
use bytes::Bytes;
use curvine_model::read_cache::{
    wire::Failure::{self, *},
    PageKey,
};
use curvine_ufs_opendal::read_cache::{PageSource, SourceError};
use std::{sync::Arc, time::Duration};

#[async_trait::async_trait]
pub trait Get: Send + Sync + 'static {
    async fn get(&self, key: &PageKey) -> Result<Bytes, SourceError>;
}

#[async_trait::async_trait]
impl Get for PageSource {
    async fn get(&self, key: &PageKey) -> Result<Bytes, SourceError> {
        self.read_page(key).await
    }
}

/// Implementations may only return verified, already charged pages.
#[async_trait::async_trait]
pub trait Visible: Send + Sync + 'static {
    fn can_load(&self) -> bool {
        true
    }
    async fn lookup(&self, key: &PageKey, budget: Arc<Budget>) -> Result<Option<Bytes>, Failure>;
    fn offer(&self, _: &PageKey, _: &Bytes) -> Option<Handoff<PageKey, Bytes>> {
        None
    }
}
pub struct NoStorage;
#[async_trait::async_trait]
impl Visible for NoStorage {
    async fn lookup(&self, _: &PageKey, _: Arc<Budget>) -> Result<Option<Bytes>, Failure> {
        Ok(None)
    }
}

pub struct Pages {
    origin: Arc<dyn Get>,
    visible: Arc<dyn Visible>,
    budget: Arc<Budget>,
    flights: FlightTable<PageKey, Bytes>,
}

impl Pages {
    pub fn new(origin: Arc<dyn Get>, budget: Arc<Budget>, lifetime: Duration) -> Self {
        Self {
            origin,
            visible: Arc::new(NoStorage),
            flights: FlightTable::new(budget.clone(), lifetime),
            budget,
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn attach(&mut self, store: Arc<dyn Visible>) {
        self.visible = store;
    }
    pub fn readers(&self, key: &PageKey) -> usize {
        self.flights.readers(key)
    }

    pub fn read_or_join(&self, key: PageKey) -> Result<Subscription<PageKey, Bytes>, Failure> {
        let origin = self.origin.clone();
        let visible = self.visible.clone();
        let budget = self.budget.clone();
        self.flights.join_retained(key.clone(), move || async move {
            let range = key.range();
            let size = usize::try_from(range.end - range.start).map_err(|_| DrcInvalid)?;
            if size > 4 << 20 {
                return Err(DrcInvalid);
            }
            // Recheck after registration. No origin slot is needed on a hit.
            if let Some(bytes) = visible.lookup(&key, budget.clone()).await? {
                return (bytes.len() == size)
                    .then_some((bytes, None))
                    .ok_or(DrcInvalid);
            }
            if !visible.can_load() {
                return Err(DrcCancelled);
            }
            let ticket = budget.page(size).ok_or(DrcBusy)?;
            let bytes = origin.get(&key).await.map_err(classify)?;
            let page = ticket.finish(bytes).ok_or(DrcInvalid)?;
            let offer = visible.offer(&key, &page);
            Ok((page, offer))
        })
    }

    pub async fn shutdown(&self) {
        self.flights.shutdown().await
    }
}

#[cfg(test)]
mod tests {
    use super::super::budget::fixture;
    use super::*;
    use curvine_model::read_cache::{ObjectKey, RouteKey};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::{sync::Notify, time::Instant};

    #[derive(Default)]
    struct Origin(AtomicUsize, Notify);
    #[async_trait::async_trait]
    impl Get for Origin {
        async fn get(&self, _: &PageKey) -> Result<Bytes, SourceError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            self.1.notified().await;
            Ok(Bytes::from_static(b"end"))
        }
    }
    fn key(tag: &str) -> PageKey {
        let k = RouteKey::new("c", 1, "d", "p").unwrap();
        ObjectKey::new(k, 1, "m", tag, 7)
            .unwrap()
            .page(4, 1)
            .unwrap()
    }
    struct Hit(Bytes);
    #[async_trait::async_trait]
    impl Visible for Hit {
        async fn lookup(&self, _: &PageKey, _: Arc<Budget>) -> Result<Option<Bytes>, Failure> {
            Ok(Some(self.0.clone()))
        }
    }
    #[tokio::test]
    async fn offline_miss_cannot_start_origin() {
        struct Offline;
        #[async_trait::async_trait]
        impl Visible for Offline {
            fn can_load(&self) -> bool {
                false
            }
            async fn lookup(&self, _: &PageKey, _: Arc<Budget>) -> Result<Option<Bytes>, Failure> {
                Ok(None)
            }
        }
        let b = fixture();
        let origin = Arc::new(Origin::default());
        let mut pages = Pages::new(origin.clone(), b.clone(), Duration::from_secs(2));
        pages.visible = Arc::new(Offline);
        let mut r = pages.read_or_join(key("\"v1\"")).unwrap();
        assert_eq!(
            r.wait(Instant::now() + Duration::from_secs(2)).await,
            Err(DrcCancelled)
        );
        drop(r);
        pages.shutdown().await;
        assert_eq!(origin.0.load(Ordering::Relaxed), 0);
        assert!(b.idle());
    }
    #[tokio::test]
    async fn recheck_after_registration_avoids_get() {
        let b = fixture();
        let origin = Arc::new(Origin::default());
        let mut pages = Pages::new(origin.clone(), b.clone(), Duration::from_secs(2));
        let bytes = b
            .page(3)
            .unwrap()
            .finish(Bytes::from_static(b"end"))
            .unwrap();
        pages.visible = Arc::new(Hit(bytes));
        let mut r = pages.read_or_join(key("\"v1\"")).unwrap();
        assert_eq!(
            r.wait(Instant::now() + Duration::from_secs(2))
                .await
                .unwrap()
                .as_ref(),
            b"end"
        );
        assert_eq!(origin.0.load(Ordering::Relaxed), 0);
        drop(r);
        pages.shutdown().await;
        drop(pages);
        assert!(b.idle());
    }

    #[tokio::test]
    async fn one_get_even_with_last_slot_and_slow_sender() {
        let b = fixture();
        let origin = Arc::new(Origin::default());
        let pages = Pages::new(origin.clone(), b.clone(), Duration::from_secs(3));
        let k = key("\"v1\"");
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut readers: Vec<_> = (0..32)
            .map(|_| pages.read_or_join(k.clone()).unwrap())
            .collect();
        for _ in 0..1000 {
            if origin.0.load(Ordering::Relaxed) > 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(b.gets.used(), 1);
        assert_eq!(pages.readers(&k), 32);
        let mut other = pages.read_or_join(key("\"v2\"")).unwrap();
        assert_eq!(other.wait(deadline).await, Err(DrcBusy));
        drop(other);
        origin.1.notify_one();
        for r in &mut readers {
            assert_eq!(&r.wait(deadline).await.unwrap()[..], b"end");
        }
        readers.truncate(1);
        let mut late = pages.read_or_join(k.clone()).unwrap();
        let bytes = late.wait(deadline).await.unwrap();
        assert_eq!(origin.0.load(Ordering::Relaxed), 1);
        drop((readers, late));
        assert_eq!(b.bytes.used(), 3);
        drop(bytes);
        pages.shutdown().await;
        assert!(b.idle());
    }
}
