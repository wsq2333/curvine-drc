// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Storage-only threads, with one reserved result cell per submitted job.
use super::super::budget::Charge;
use super::{
    coordinator::Coordinator,
    invalid,
    page_store::{Prepared, Staged},
    reclaim::Reclaimed,
    require,
};
use bytes::Bytes;
use curvine_model::read_cache::PageKey;
use std::{
    io,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    },
    thread,
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

type Job = Box<dyn FnOnce() + Send>;
#[derive(Clone)]
pub(super) struct Submit(mpsc::SyncSender<Job>);

impl Submit {
    pub fn run<T: Send + 'static>(
        &self,
        job: impl FnOnce() -> T + Send + 'static,
    ) -> Option<oneshot::Receiver<T>> {
        let (tx, rx) = oneshot::channel();
        self.0
            .try_send(Box::new(move || {
                let _ = tx.send(job());
            }))
            .ok()?;
        Some(rx)
    }
}

struct Failed(Arc<AtomicBool>);
impl Drop for Failed {
    fn drop(&mut self) {
        if thread::panicking() {
            self.0.store(false, Ordering::Release);
        }
    }
}
pub(super) struct Lane {
    pub sender: Submit,
    workers: Vec<thread::JoinHandle<()>>,
    stop: Arc<AtomicBool>,
}

impl Lane {
    pub fn new(name: &str, n: usize, depth: usize, healthy: Arc<AtomicBool>) -> io::Result<Self> {
        require((1..=64).contains(&n) && (1..=4096).contains(&depth))?;
        let (tx, rx) = mpsc::sync_channel::<Job>(depth);
        let rx = Arc::new(parking_lot::Mutex::new(rx));
        let mut lane = Self {
            sender: Submit(tx),
            workers: vec![],
            stop: Arc::new(AtomicBool::new(false)),
        };
        for _ in 0..n {
            let (rx, stop, h) = (rx.clone(), lane.stop.clone(), healthy.clone());
            lane.workers
                .push(thread::Builder::new().name(name.into()).spawn(move || {
                    let _guard = Failed(h);
                    while !stop.load(Ordering::Acquire) {
                        let next = rx.lock().recv_timeout(Duration::from_millis(10));
                        match next {
                            Ok(job) => job(),
                            Err(mpsc::RecvTimeoutError::Disconnected) => break,
                            Err(_) => {}
                        }
                    }
                })?);
        }
        Ok(lane)
    }
}
impl Drop for Lane {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        for t in self.workers.drain(..) {
            let _ = t.join();
        }
    }
}

pub(super) type Access = Arc<dyn Fn(&PageKey) -> bool + Send + Sync>;
pub(super) struct Fill {
    pub key: PageKey,
    pub bytes: Bytes,
    pub until: Instant,
    pub hold: Box<dyn Send>,
    pub reserved: Charge,
}
enum Completion {
    Prepared(Prepared),
    Named(Staged),
}
struct Writing {
    id: u64,
    until: Instant,
    hold: Option<Box<dyn Send>>,
    _retained: Arc<Charge>,
    done: oneshot::Receiver<io::Result<Completion>>,
}
struct Removing {
    ticket: u64,
    id: u64,
    done: oneshot::Receiver<io::Result<Reclaimed>>,
}

pub(super) struct Driver {
    writers: Lane,
    garbage: Lane,
    active: Vec<Writing>,
    removing: Option<Removing>,
    pub c: Coordinator,
    pub accepting: Arc<AtomicBool>,
    pub dirty: Arc<parking_lot::Mutex<std::collections::BTreeSet<u64>>>,
    resume_fills: Instant,
    allowed: Access,
}

impl Driver {
    pub fn new(
        c: Coordinator,
        workers: usize,
        allowed: Access,
        accepting: Arc<AtomicBool>,
    ) -> io::Result<Self> {
        Ok(Self {
            writers: Lane::new("drc-write", workers, workers, c.healthy.clone())?,
            garbage: Lane::new("drc-delete", 1, 1, c.healthy.clone())?,
            active: vec![],
            removing: None,
            dirty: Default::default(),
            resume_fills: Instant::now(),
            c,
            allowed,
            accepting,
        })
    }
    fn start(&mut self, f: Fill) -> io::Result<()> {
        if !self.accepting.load(Ordering::Acquire)
            || self.active.len() >= self.writers.workers.len() * 2
            || Instant::now() < self.resume_fills
            || Instant::now() >= f.until
            || !(self.allowed)(&f.key)
        {
            return Ok(());
        }
        let Some(r) = self.c.begin_until(f.key, &f.bytes, f.until)? else {
            return Ok(());
        };
        let id = r.id;
        let volume = self.c.volume.clone();
        // Either side may finish first. Retain the fill budget through both.
        let retained = Arc::new(f.reserved);
        let charge = retained.clone();
        let rx = self.writers.sender.run(move || {
            let _charge = charge;
            volume.prepare(r, &f.bytes).map(Completion::Prepared)
        });
        if let Some(done) = rx {
            self.c.physical.insert(id);
            self.active.push(Writing {
                id,
                until: f.until,
                hold: Some(f.hold),
                _retained: retained,
                done,
            });
        } else {
            self.c.retire(id)?;
        }
        Ok(())
    }
    fn reap(&mut self) -> io::Result<()> {
        use oneshot::error::TryRecvError::*;
        for i in (0..self.active.len()).rev() {
            let current = &mut self.active[i];
            let id = current.id;
            if current.hold.is_some()
                && (!self.accepting.load(Ordering::Acquire) || Instant::now() >= current.until)
            {
                self.c.retire(id)?;
                current.hold.take();
            }
            match current.done.try_recv() {
                Err(Empty) => continue,
                Err(Closed) => return Err(invalid()),
                Ok(result) => {
                    let result = match result {
                        Ok(Completion::Prepared(p)) => {
                            if current.hold.is_some() && (self.allowed)(&p.record.key) {
                                self.c.bind(&p)?;
                                let volume = self.c.volume.clone();
                                if let Some(done) = self
                                    .writers
                                    .sender
                                    .run(move || volume.assign(p).map(Completion::Named))
                                {
                                    current.done = done;
                                    continue;
                                }
                            } else {
                                drop(p);
                            }
                            Ok(None)
                        }
                        Ok(Completion::Named(staged)) => Ok(Some(staged)),
                        Err(e) => Err(e),
                    };
                    let job = self.active.swap_remove(i);
                    self.c.physical.remove(&id);
                    let mut published = false;
                    match result {
                        Ok(Some(staged)) if job.hold.is_some() => {
                            let key = self.c.files.get(&id).ok_or_else(invalid)?.key.clone();
                            published = self.c.publish(staged, || {
                                self.accepting.load(Ordering::Acquire)
                                    && Instant::now() < job.until
                                    && (self.allowed)(&key)
                            })?;
                        }
                        Err(e)
                            if e.get_ref()
                                .is_some_and(|e| e.is::<super::page_store::NoScratch>()) => {}
                        Err(e) if matches!(e.raw_os_error(), Some(libc::ENOSPC | libc::EDQUOT)) => {
                            self.resume_fills = Instant::now() + Duration::from_secs(1);
                        }
                        Err(e) => return Err(e),
                        _ => {}
                    }
                    if !published {
                        self.c.retire(id)?;
                    }
                    drop(job);
                }
            }
        }
        if let Some(job) = &mut self.removing {
            let id = job.id;
            match job.done.try_recv() {
                Err(Closed) => return Err(invalid()),
                Err(Empty) => {}
                Ok(result) => {
                    let ticket = job.ticket;
                    require(self.c.deletes.running(id, ticket) && self.c.physical.remove(&id))?;
                    self.removing = None;
                    match result {
                        Ok(proof) => self.c.release(proof)?,
                        Err(e) if e.kind() == io::ErrorKind::InvalidData => return Err(e),
                        Err(_) => self.c.deletes.defer(id, ticket, Instant::now(), true)?,
                    }
                }
            }
        }
        Ok(())
    }

    fn tick(&mut self) -> io::Result<()> {
        self.reap()?;
        // Pin failures are coalesced by immutable file id. Never scan a
        // full catalog under the reader lock or invalidate a replacement.
        let id = self.dirty.lock().pop_first();
        if let Some(id) = id {
            self.c.retire(id)?;
        }
        self.c.sweep(32)?;
        if self.removing.is_none() {
            let now = Instant::now();
            if let Some((r, ticket)) = self.c.next_delete(now)? {
                let volume = self.c.volume.clone();
                let id = r.record.id;
                if let Some(done) = self.garbage.sender.run(move || volume.remove(&r)) {
                    require(self.c.physical.insert(id))?;
                    self.removing = Some(Removing { id, ticket, done });
                } else {
                    self.c.deletes.defer(id, ticket, now, false)?;
                }
            }
        }
        Ok(())
    }

    pub fn serve(mut self, rx: mpsc::Receiver<Fill>) -> io::Result<()> {
        let healthy = self.c.healthy.clone();
        let _failed = Failed(healthy.clone());
        let result = self.run(rx);
        healthy.store(false, Ordering::Release);
        result
    }
    fn run(&mut self, rx: mpsc::Receiver<Fill>) -> io::Result<()> {
        while self.accepting.load(Ordering::Acquire) {
            require(self.c.healthy.load(Ordering::Acquire))?;
            self.tick()?;
            match rx.recv_timeout(Duration::from_millis(10)) {
                Ok(f) => self.start(f)?,
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(_) => {}
            }
        }
        self.accepting.store(false, Ordering::Release);
        drop(rx);
        while !self.active.is_empty() || self.removing.is_some() {
            self.reap()?;
            thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::super::super::budget::Usage;
    use super::super::{coordinator::fixture, record::specimen};
    use super::*;
    #[test]
    fn bounded_lane_survives_reader_cancellation() -> io::Result<()> {
        let ok = Arc::new(AtomicBool::new(true));
        let lane = Lane::new("drc-test", 1, 1, ok.clone())?;
        let (release, wait) = mpsc::sync_channel(1);
        let (entered, start) = mpsc::sync_channel(1);
        let usage = Usage::new(1);
        let charge = usage.reserve(1).unwrap();
        let first = lane
            .sender
            .run(move || {
                let _held = charge;
                entered.send(()).unwrap();
                wait.recv().unwrap()
            })
            .unwrap();
        start.recv_timeout(Duration::from_secs(5)).unwrap();
        drop(first);
        let second = lane.sender.run(|| 7).unwrap();
        assert!(lane.sender.run(|| 8).is_none());
        assert_eq!(usage.used(), 1);
        release.send(()).unwrap();
        assert_eq!(second.blocking_recv().unwrap(), 7);
        assert_eq!(usage.used(), 0);
        drop(lane);
        assert!(ok.load(Ordering::Acquire));
        Ok(())
    }
    #[test]
    fn exhausted_scratch_abandons_fill_only() -> io::Result<()> {
        let (_tmp, c) = fixture();
        let all = c.volume.bytes.reserve(64 << 10).unwrap();
        let mut driver = Driver::new(c, 1, Arc::new(|_| true), Arc::new(AtomicBool::new(true)))?;
        let usage = Usage::new(3);
        let end = Instant::now() + Duration::from_secs(10);
        driver.start(Fill {
            key: specimen(1).key,
            bytes: Bytes::from_static(b"abc"),
            until: end,
            hold: Box::new(()),
            reserved: usage.reserve(3).unwrap(),
        })?;
        assert_eq!(driver.active.len(), 1);
        while !driver.c.files.is_empty() {
            driver.tick()?;
            assert!(Instant::now() < end);
            thread::yield_now();
        }
        driver.c.ensure()?;
        assert!(driver.c.catalog.lock().is_empty());
        assert_eq!(usage.used(), 0);
        drop(all);
        assert_eq!(driver.c.volume.bytes.used(), 0);
        Ok(())
    }
    #[test]
    fn physical_completion_precedes_handoff_release() -> io::Result<()> {
        for _ in 0..10 {
            handoff_once()?;
        }
        Ok(())
    }
    fn handoff_once() -> io::Result<()> {
        let (_tmp, c) = fixture();
        let catalog = c.catalog.clone();
        let active = Arc::new(AtomicBool::new(true));
        let driver = Driver::new(c, 1, Arc::new(|_| true), active.clone())?;
        let (tx, rx) = mpsc::sync_channel(1);
        let handle = thread::spawn(move || driver.serve(rx));
        let key = specimen(1).key;
        let usage = Usage::new(3);
        let (held, done) = mpsc::channel::<()>();
        tx.send(Fill {
            key: key.clone(),
            bytes: Bytes::from_static(b"abc"),
            until: Instant::now() + Duration::from_secs(5),
            hold: Box::new(held),
            reserved: usage.reserve(3).unwrap(),
        })
        .unwrap();
        assert_eq!(
            done.recv_timeout(Duration::from_secs(10)),
            Err(mpsc::RecvTimeoutError::Disconnected)
        );
        assert!(catalog.lock().contains_key(&key));
        // Dropping Writing disconnects the hold before dropping the charge.
        // Join establishes completion of both drops, without a timing assumption.
        active.store(false, Ordering::Release);
        handle.join().unwrap()?;
        assert_eq!(usage.used(), 0);
        Ok(())
    }

    #[test]
    #[cfg(feature = "drc-test-support")]
    fn deferred_old_delete_survives_restart_with_successor() -> io::Result<()> {
        let (_tmp, mut c) = fixture();
        c.ledger.limits.pages.bytes = 8192;
        let spec = c.volume.spec.clone();
        let limits = c.ledger.limits;
        let key = specimen(1).key;
        let a = c.begin(key.clone(), b"abc")?.unwrap();
        let late = c.stage(a.clone(), b"abc")?;
        c.physical.insert(a.id);
        c.retire(a.id)?;
        let b = c.begin(key.clone(), b"abc")?.unwrap();
        let current = c.stage(b.clone(), b"abc")?;
        assert!(c.publish(current, || true)?);
        assert!(!c.publish(late, || true)?);
        c.physical.remove(&a.id);
        c.volume.probe.fail_delete.store(a.id, Ordering::Release);
        let mut d = Driver::new(c, 1, Arc::new(|_| true), Arc::new(AtomicBool::new(true)))?;
        d.tick()?;
        assert_eq!(d.removing.as_ref().unwrap().id, a.id);
        let until = Instant::now() + Duration::from_secs(5);
        while d.removing.is_some() {
            d.reap()?;
            assert!(Instant::now() < until);
            thread::yield_now();
        }
        assert_eq!(d.c.ledger.total().bytes, 8192);
        assert!(d.c.volume.pages.join(a.name(false)).exists());
        assert_eq!(d.c.catalog.lock()[&key].record.id, b.id);
        drop(d);
        let c = Coordinator::recover(spec, super::super::Mode::OpenExisting, limits, 64, |_| true)?;
        assert_eq!(c.ledger.total().bytes, 4096);
        assert_eq!(c.catalog.lock()[&key].record.id, b.id);
        assert!(!c.volume.pages.join(a.name(false)).exists());
        assert_eq!(c.volume.verify(&b, c.owners[&b.id])?.unwrap(), b"abc");
        Ok(())
    }

    #[test]
    fn expiry_drops_only_the_logical_owner() -> io::Result<()> {
        let (_tmp, c) = fixture();
        let mut driver = Driver::new(c, 1, Arc::new(|_| true), Arc::new(AtomicBool::new(true)))?;
        let (go, wait) = mpsc::channel();
        let (entered, ready) = mpsc::channel();
        let started = driver
            .writers
            .sender
            .run(move || {
                entered.send(()).unwrap();
                wait.recv().unwrap()
            })
            .unwrap();
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        let key = specimen(1).key;
        let usage = Usage::new(3);
        let (held, done) = mpsc::channel::<()>();
        driver.start(Fill {
            key: key.clone(),
            bytes: Bytes::from_static(b"abc"),
            until: Instant::now() + Duration::from_secs(5),
            hold: Box::new(held),
            reserved: usage.reserve(3).unwrap(),
        })?;
        let id = driver.active[0].id;
        driver.active[0].until = Instant::now();
        driver.reap()?;
        assert_eq!(done.try_recv(), Err(mpsc::TryRecvError::Disconnected));
        assert!(driver.c.reclaimable(id).is_none());
        assert_eq!(usage.used(), 3);
        let b = driver.c.begin(key.clone(), b"abc")?.unwrap();
        let next = driver.c.stage(b.clone(), b"abc")?;
        assert!(driver.c.publish(next, || true)?);
        assert_eq!(driver.c.ledger.total().inodes, 2);
        go.send(()).unwrap();
        started.blocking_recv().unwrap();
        let end = Instant::now() + Duration::from_secs(5);
        while !driver.active.is_empty() {
            driver.reap()?;
            assert!(Instant::now() < end);
            thread::yield_now();
        }
        let old = driver.c.reclaimable(id).unwrap();
        let proof = driver.c.volume.remove(&old)?;
        driver.c.release(proof)?;
        assert_eq!(driver.c.ledger.total().inodes, 1);
        assert_eq!(driver.c.catalog.lock()[&key].record.id, b.id);
        assert_eq!(usage.used(), 0);
        Ok(())
    }
}
