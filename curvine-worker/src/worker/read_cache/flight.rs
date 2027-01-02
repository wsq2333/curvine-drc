// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! A load belongs to the service, not the reader that registered it.
use super::budget::{Budget, Charge};
use curvine_model::read_cache::wire::Failure::{self, DrcBusy, DrcCancelled, DrcDeadline};
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    future::Future,
    hash::Hash,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::{
    sync::watch,
    task::{AbortHandle, JoinSet},
    time::{timeout, timeout_at, Instant},
};

type Outcome<V> = Option<Result<V, Failure>>;
type Registry<K, V> = Mutex<State<K, V>>;

struct Entry<V> {
    id: u64,
    readers: usize,
    retained: bool,
    result: watch::Sender<Outcome<V>>,
    // None once the result is ready. Zero readers with an active task means draining.
    task: Option<AbortHandle>,
}

struct State<K, V> {
    entries: HashMap<K, Entry<V>>,
    tasks: JoinSet<()>,
    next: u64,
    closed: bool,
}

pub struct FlightTable<K, V> {
    inner: Arc<Registry<K, V>>,
    budget: Arc<Budget>,
    lifetime: Duration,
}

pub struct Subscription<K: Eq + Hash, V> {
    inner: Weak<Registry<K, V>>,
    key: K,
    id: u64,
    result: watch::Receiver<Outcome<V>>,
    _waiter: Charge,
}

impl<K: Eq + Hash, V: Clone> Subscription<K, V> {
    pub async fn wait(&mut self, deadline: Instant) -> Result<V, Failure> {
        loop {
            if let Some(v) = self.result.borrow_and_update().clone() {
                return v;
            }
            timeout_at(deadline, self.result.changed())
                .await
                .map_err(|_| DrcDeadline)?
                .map_err(|_| DrcCancelled)?;
        }
    }
}

impl<K: Eq + Hash, V> Drop for Subscription<K, V> {
    fn drop(&mut self) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let mut state = inner.lock();
        let Some(entry) = state.entries.get_mut(&self.key).filter(|e| e.id == self.id) else {
            return;
        };
        entry.readers -= 1;
        if entry.readers != 0 || entry.retained {
            return;
        }
        if let Some(task) = entry.task.clone() {
            drop(state);
            task.abort();
        } else {
            let removed = state.entries.remove(&self.key);
            drop(state);
            drop(removed);
        }
    }
}

/// A fill owns no foreground waiter or task permit. It keeps only the
/// verified result joinable until publication or an irrevocable abandonment.
pub struct FillHold<K: Eq + Hash, V> {
    inner: Weak<Registry<K, V>>,
    key: K,
    id: u64,
}

pub type Handoff<K, V> = Box<dyn FnOnce(FillHold<K, V>) + Send>;
pub type Loaded<K, V> = (V, Option<Handoff<K, V>>);

impl<K: Eq + Hash, V> Drop for FillHold<K, V> {
    fn drop(&mut self) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let mut state = inner.lock();
        let Some(entry) = state.entries.get_mut(&self.key).filter(|e| e.id == self.id) else {
            return;
        };
        entry.retained = false;
        if entry.readers == 0 {
            let old = state.entries.remove(&self.key);
            drop(state);
            drop(old);
        }
    }
}
// Construct before spawn so cancellation before the first poll is covered.
struct Completion<K: Clone + Eq + Hash, V> {
    inner: Weak<Registry<K, V>>,
    key: K,
    id: u64,
    _slot: Charge,
    done: bool,
}

impl<K: Clone + Eq + Hash, V> Completion<K, V> {
    fn finish(&mut self, result: Result<Loaded<K, V>, Failure>) {
        self.done = true;
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let mut state = inner.lock();
        let Some(entry) = state.entries.get_mut(&self.key).filter(|e| e.id == self.id) else {
            return;
        };
        let notify = entry.result.clone();
        entry.task = None;
        let mut handoff = None;
        let result = result.map(|(v, send)| {
            if entry.readers > 0 && send.is_some() {
                entry.retained = true;
                handoff = send.map(|cb| {
                    (
                        cb,
                        FillHold {
                            inner: self.inner.clone(),
                            key: self.key.clone(),
                            id: self.id,
                        },
                    )
                });
            }
            v
        });
        if entry.readers == 0 || result.is_err() {
            state.entries.remove(&self.key);
        }
        drop(state);
        notify.send_replace(Some(result));
        if let Some((cb, hold)) = handoff {
            cb(hold);
        }
    }
}

impl<K: Clone + Eq + Hash, V> Drop for Completion<K, V> {
    fn drop(&mut self) {
        if !self.done {
            self.finish(Err(DrcCancelled));
        }
    }
}

impl<K: Clone + Eq + Hash + Send + 'static, V: Clone + Send + Sync + 'static> FlightTable<K, V> {
    pub fn new(budget: Arc<Budget>, lifetime: Duration) -> Self {
        Self {
            inner: Arc::new(Mutex::new(State {
                entries: HashMap::new(),
                tasks: JoinSet::new(),
                next: 0,
                closed: false,
            })),
            budget,
            lifetime,
        }
    }

    pub fn readers(&self, key: &K) -> usize {
        self.inner.lock().entries.get(key).map_or(0, |e| e.readers)
    }

    pub fn join<F, Fut>(&self, key: K, load: F) -> Result<Subscription<K, V>, Failure>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<V, Failure>> + Send + 'static,
    {
        self.join_retained(key, move || async move { load().await.map(|v| (v, None)) })
    }
    pub fn join_retained<F, Fut>(&self, key: K, load: F) -> Result<Subscription<K, V>, Failure>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<Loaded<K, V>, Failure>> + Send + 'static,
    {
        let waiter = self.budget.waiters.reserve(1).ok_or(DrcBusy)?;
        let mut state = self.inner.lock();
        if state.closed {
            return Err(DrcCancelled);
        }
        if self.budget.per_key == 0 {
            return Err(DrcBusy);
        }
        let (id, result) = if let Some(entry) = state.entries.get_mut(&key) {
            if (entry.readers == 0 && !entry.retained) || entry.readers >= self.budget.per_key {
                return Err(DrcBusy);
            }
            entry.readers += 1;
            (entry.id, entry.result.subscribe())
        } else {
            while state.tasks.try_join_next().is_some() {}
            let slot = self.budget.tasks.reserve(1).ok_or(DrcBusy)?;
            state.next = state.next.checked_add(1).ok_or(DrcBusy)?;
            let id = state.next;
            let (tx, rx) = watch::channel(None);
            let mut guard = Completion {
                inner: Arc::downgrade(&self.inner),
                key: key.clone(),
                id,
                _slot: slot,
                done: false,
            };
            let lifetime = self.lifetime;
            let task = state.tasks.spawn(async move {
                let value = timeout(lifetime, load()).await.unwrap_or(Err(DrcDeadline));
                guard.finish(value);
            });
            state.entries.insert(
                key.clone(),
                Entry {
                    id,
                    readers: 1,
                    retained: false,
                    result: tx,
                    task: Some(task),
                },
            );
            (id, rx)
        };
        Ok(Subscription {
            inner: Arc::downgrade(&self.inner),
            key,
            id,
            result,
            _waiter: waiter,
        })
    }

    pub async fn shutdown(&self) {
        let (entries, mut tasks) = {
            let mut s = self.inner.lock();
            s.closed = true;
            (std::mem::take(&mut s.entries), std::mem::take(&mut s.tasks))
        };
        drop(entries);
        tasks.shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use super::super::budget::fixture;
    use super::*;
    use std::future::pending;
    #[tokio::test]
    async fn leader_cancel_and_late_subscriber() {
        let b = fixture();
        let t = FlightTable::new(b.clone(), Duration::from_secs(2));
        let first = t.join(1, || async { Ok(7) }).unwrap();
        let mut rest = t.join(1, || async { panic!() }).unwrap();
        drop(first);
        let deadline = Instant::now() + Duration::from_secs(2);
        assert_eq!(rest.wait(deadline).await, Ok(7));
        let mut late = t.join(1, || async { panic!() }).unwrap();
        assert_eq!(late.wait(deadline).await, Ok(7));
        drop((rest, late));
        assert_eq!(t.readers(&1), 0);
        let mut next = t.join(1, || async { Ok(8) }).unwrap();
        assert_eq!(next.wait(deadline).await, Ok(8));
        drop(next);
        t.shutdown().await;
        assert!(b.idle());
    }

    #[tokio::test(start_paused = true)]
    async fn all_cancel_pre_poll_timeout_and_panic() {
        let b = fixture();
        let t = FlightTable::<u8, u8>::new(b.clone(), Duration::from_secs(1));
        drop(t.join(1, pending).unwrap());
        assert!(matches!(t.join(1, pending), Err(DrcBusy)));
        let mut timed = t.join(2, pending).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        assert_eq!(timed.wait(deadline).await, Err(DrcDeadline));
        let mut failed = t.join(1, || async { panic!("fixture") }).unwrap();
        assert_eq!(failed.wait(deadline).await, Err(DrcCancelled));
        let mut successor = t.join(1, || async { Ok(42) }).unwrap();
        drop(failed);
        assert_eq!(t.readers(&1), 1);
        assert_eq!(successor.wait(deadline).await, Ok(42));
        let mut stopped = t.join(3, pending).unwrap();
        t.shutdown().await;
        assert_eq!(stopped.wait(deadline).await, Err(DrcCancelled));
        assert!(matches!(t.join(4, pending), Err(DrcCancelled)));
        drop((timed, successor, stopped));
        assert!(b.idle());
    }
}
#[cfg(test)]
mod holds {
    use super::super::budget::fixture;
    use super::*;
    #[tokio::test]
    async fn fill_owns_ready_after_every_reader_leaves() {
        let budget = fixture();
        let table = FlightTable::new(budget.clone(), Duration::from_secs(3));
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut sub = table
            .join_retained(1, || async move {
                let handoff: Handoff<i32, i32> = Box::new(move |hold| {
                    let _ = tx.send(hold);
                });
                Ok((7, Some(handoff)))
            })
            .unwrap();
        let end = Instant::now() + Duration::from_secs(4);
        assert_eq!(sub.wait(end).await, Ok(7));
        let hold = rx.await.unwrap();
        drop(sub);
        assert_eq!(table.readers(&1), 0);
        assert_eq!(budget.waiters.used(), 0);
        let mut late = table.join(1, || async { panic!() }).unwrap();
        assert_eq!(late.wait(end).await, Ok(7));
        drop((late, hold));
        let mut fresh = table.join(1, || async { Ok(8) }).unwrap();
        assert_eq!(fresh.wait(end).await, Ok(8));
        drop(fresh);
        table.shutdown().await;
        assert!(budget.idle());
    }
    #[tokio::test]
    async fn cancellation_before_handoff_skips_fill() {
        let budget = fixture();
        let table = FlightTable::new(budget.clone(), Duration::from_secs(1));
        let (tx, rx) = tokio::sync::oneshot::channel();
        let sub = table
            .join_retained(1, || async move {
                let h: Handoff<i32, i32> = Box::new(move |_| {
                    let _ = tx.send(());
                });
                Ok((1, Some(h)))
            })
            .unwrap();
        drop(sub);
        table.shutdown().await;
        assert!(rx.await.is_err() && budget.idle());
    }
}
