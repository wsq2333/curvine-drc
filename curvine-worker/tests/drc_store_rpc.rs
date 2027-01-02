// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

#![cfg(all(feature = "drc-test-support", target_os = "linux"))]
#[path = "drc_rpc/rig.rs"]
mod rig;
use curvine_model::read_cache::wire::Failure;
use curvine_ufs_opendal::read_cache::test_support::{byte, Origin};
use curvine_unified_fs::read_cache::reader::{Open, PageReader};
use curvine_worker::read_cache::store::{
    Mode, Quota, Space, StorageLimits, StoreOptions, VolumeSpec,
};
use rig::{deadline, Rig};
use std::{
    os::unix::fs::{MetadataExt, PermissionsExt},
    sync::atomic::Ordering::Acquire,
    time::Duration,
};
use tokio::time::timeout_at;

fn scratch() -> tempfile::TempDir {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    tmp
}
async fn rig_on(tmp: &tempfile::TempDir, origin: Origin, restart: bool, dual: bool) -> Rig {
    rig_with_quota(tmp, origin, restart, dual, 128, 64 << 20).await
}
async fn rig_with_quota(
    tmp: &tempfile::TempDir,
    origin: Origin,
    restart: bool,
    dual: bool,
    inodes: u64,
    bytes: u64,
) -> Rig {
    let root = tmp.path().canonicalize().unwrap();
    Rig::configured(
        origin,
        1,
        4 << 20,
        dual,
        if restart { 2 } else { 1 },
        true,
        move |svc| {
            let volume = VolumeSpec {
                device: root.metadata().unwrap().dev(),
                root: root.clone(),
                cluster: "test".into(),
                worker: 1,
                public_devices: vec![],
                id: 7,
                unit: 4096,
                simulated: true,
            };
            svc.with_storage(StoreOptions {
                volume,
                mode: if restart {
                    Mode::OpenExisting
                } else {
                    Mode::InitEmpty
                },
                quota: Quota {
                    pages: Space { bytes, inodes },
                    margin: Space {
                        bytes: 1 << 20,
                        inodes: 16,
                    },
                    entries: 128,
                },
                scan_limit: 256,
                limits: StorageLimits {
                    readers: 2,
                    writers: 1,
                    depth: 2,
                    retained_bytes: 4 << 20,
                    fill_timeout: Duration::from_secs(10),
                },
            })
            .unwrap()
        },
    )
    .await
}
async fn until(mut yes: impl FnMut() -> bool) {
    timeout_at(deadline(), async {
        while !yes() {
            tokio::task::yield_now().await
        }
    })
    .await
    .unwrap()
}
async fn assert_byte(rig: &Rig, name: &str, at: u64) {
    let mut reader = rig.open(name).await;
    reader.seek(at as i64).unwrap();
    assert_eq!(
        reader.read(1, deadline()).await.unwrap().as_slice(),
        [byte(at)]
    );
    reader.complete();
}
async fn settled(rig: &Rig, n: usize) {
    let svc = &rig.nodes[0].svc;
    let p = svc.probe().unwrap();
    until(|| p.publications.load(Acquire) == n && svc.budget().bytes.used() == 0).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coalesce_through_fill_and_restart_without_data_get() {
    coalesce(false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coalesce_while_verifying_and_losing_directory_sync() {
    coalesce(true).await;
}
async fn coalesce(fail: bool) {
    use std::sync::atomic::Ordering::Release;
    let tmp = scratch();
    let rig = rig_on(&tmp, Origin::start().await, false, false).await;
    let svc = &rig.nodes[0].svc;
    let p = svc.probe().unwrap();
    p.pause();
    if fail {
        p.pause_verify.store(true, Release);
        p.fail_io.store(4, Release);
    }
    let partition = svc.partition(&rig.binding).unwrap();
    let key = rig.origin.key("stable");
    let page = rig
        .origin
        .source
        .mount()
        .object(&key, 6 << 20, "\"fixed\"")
        .unwrap()
        .page(4 << 20, 0)
        .unwrap();
    {
        let mut log = rig.origin.seen.lock().unwrap();
        log.pause_head = true;
        log.pause_get = true;
    }
    let mut jobs = tokio::task::JoinSet::new();
    for i in 0..32 {
        let router = rig.router.clone();
        jobs.spawn(async move {
            let Open::Opened(mut r) = PageReader::open_pinned(router, "stable", true, deadline())
                .await
                .unwrap()
            else {
                panic!()
            };
            r.seek(i).unwrap();
            let result = r.read(71, deadline()).await.unwrap();
            assert!(result
                .as_slice()
                .iter()
                .copied()
                .eq((i as u64..i as u64 + 71).map(byte)));
        });
    }
    timeout_at(deadline(), rig.origin.pending.notified())
        .await
        .unwrap();
    until(|| partition.stats.readers(&key) == 32).await;
    rig.origin.seen.lock().unwrap().pause_head = false;
    rig.origin.release.notify_one();
    timeout_at(deadline(), rig.origin.pending.notified())
        .await
        .unwrap();
    until(|| partition.pages.readers(&page) == 32).await;
    rig.origin.seen.lock().unwrap().pause_get = false;
    rig.origin.release.notify_one();
    timeout_at(deadline(), p.staged.notified()).await.unwrap();
    while let Some(r) = jobs.join_next().await {
        r.unwrap();
    }
    until(|| partition.pages.readers(&page) == 0).await;
    if fail {
        assert_eq!(p.scratch_bytes.load(Acquire), 64 << 10);
        assert_eq!(svc.budget().bytes.used(), (4 << 20) + (64 << 10));
        rig.origin.seen.lock().unwrap().pause_get = true;
        let competing = async {
            assert_byte(&rig, "trace", 2).await;
        };
        let overlap = async {
            timeout_at(deadline(), rig.origin.pending.notified())
                .await
                .unwrap();
            assert_eq!(svc.budget().bytes.used(), (12 << 20) + (64 << 10));
            assert!(svc.budget().bytes.reserve(1).is_none());
            assert_byte(&rig, "stable", 47).await;
            rig.origin.seen.lock().unwrap().pause_get = false;
            rig.origin.release.notify_one();
        };
        tokio::join!(competing, overlap);
        p.resume();
        until(|| !svc.active() && svc.budget().bytes.used() == 0).await;
        assert_eq!(p.publications.load(Acquire), 0);
        assert_eq!(rig.origin.seen.lock().unwrap().ranges.len(), 2);
        rig.close().await;
        return;
    }
    assert_eq!(svc.budget().bytes.used(), 4 << 20);
    assert_byte(&rig, "stable", 47).await;
    assert_eq!(p.disk_reads.load(Acquire), 0);
    assert_eq!(p.publications.load(Acquire), 0);
    p.resume();
    settled(&rig, 1).await;
    {
        let mut log = rig.origin.seen.lock().unwrap();
        assert_eq!(log.paths.len(), 2);
        assert_eq!(log.ranges.len(), 1);
        log.deny_head = true;
        log.deny_get = true;
    }
    assert_byte(&rig, "stable", 200).await;
    assert_eq!(p.disk_reads.load(Acquire), 1);
    assert_eq!(rig.origin.seen.lock().unwrap().paths.len(), 2);
    let origin = rig.disconnect().await;
    origin.seen.lock().unwrap().deny_head = false;
    let rig = rig_on(&tmp, origin, true, false).await;
    assert_byte(&rig, "stable", 999).await;
    assert_eq!(
        rig.nodes[0].svc.probe().unwrap().disk_reads.load(Acquire),
        1
    );
    {
        let log = rig.origin.seen.lock().unwrap();
        assert_eq!(log.paths.len(), 3);
        assert_eq!(log.ranges.len(), 1);
    }
    rig.close().await;
}
#[tokio::test]
async fn no_storage_regression() {
    let r = Rig::new(1).await;
    assert!(r.nodes[0].svc.probe().is_none());
    assert_byte(&r, "stable", 0).await;
    r.close().await;
}
#[tokio::test]
async fn overload_drops_fill_without_delaying_foreground() {
    let tmp = scratch();
    let rig = rig_on(&tmp, Origin::start().await, false, false).await;
    let p = rig.nodes[0].svc.probe().unwrap();
    p.pause();
    assert_byte(&rig, "stable", 0).await;
    timeout_at(deadline(), p.staged.notified()).await.unwrap();
    assert_byte(&rig, "trace", 1).await;
    assert_eq!(p.publications.load(Acquire), 0);
    p.resume();
    settled(&rig, 1).await;
    p.deny_space
        .store(true, std::sync::atomic::Ordering::Release);
    assert_byte(&rig, "trace", 2).await;
    settled(&rig, 1).await;
    assert_eq!(rig.origin.seen.lock().unwrap().ranges.len(), 3);
    rig.close().await;
}
#[tokio::test]
async fn bad_tail_and_replacement_preserve_prefix() {
    let tmp = scratch();
    let rig = rig_on(&tmp, Origin::start().await, false, false).await;
    assert_byte(&rig, "respects", 0).await;
    settled(&rig, 1).await;
    assert_byte(&rig, "respects", 4 << 20).await;
    settled(&rig, 2).await;
    let tail = tmp.path().join("pages/0000000000000002.page");
    assert!(tail.metadata().unwrap().len() > 2 << 20);
    std::fs::write(tail, b"corrupt").unwrap();
    let mut r = rig.open("respects").await;
    r.seek(3 << 20).unwrap();
    let end = deadline();
    let bytes = r.read(2 << 20, end).await.unwrap();
    assert!(bytes
        .as_slice()
        .iter()
        .copied()
        .eq((3 << 20..4 << 20).map(byte)));
    drop(bytes);
    rig.origin.seen.lock().unwrap().replaced = true;
    assert!(matches!(
        r.read(1 << 20, end).await,
        Err(Failure::DrcChanged)
    ));
    assert_eq!(r.position(), 4 << 20);
    assert_eq!(rig.origin.seen.lock().unwrap().conditions, ["\"fixed\""; 3]);
    r.complete();
    rig.close().await;
}
#[tokio::test]
async fn domains_do_not_share_persistent_pages() {
    let tmp = scratch();
    let r = rig_on(&tmp, Origin::start().await, false, true).await;
    let other = r.other.as_ref().unwrap().clone();
    for n in 0..2 {
        assert_byte(&r, "stable", 0).await;
        settled(&r, if n == 0 { 1 } else { 2 }).await;
        let Open::Opened(mut reader) =
            PageReader::open_pinned(other.clone(), "stable", true, deadline())
                .await
                .unwrap()
        else {
            panic!()
        };
        assert_eq!(
            reader.read(11, deadline()).await.unwrap().as_slice(),
            [0x5a; 11]
        );
        reader.complete();
        settled(&r, 2).await;
        r.origin.seen.lock().unwrap().deny_get = true;
    }
    assert_eq!(r.nodes[0].svc.probe().unwrap().disk_reads.load(Acquire), 2);
    assert_eq!(r.origin.seen.lock().unwrap().ranges.len(), 2);
    r.close().await;
}

#[tokio::test]
async fn cold_objects_hot_attributes_and_reauthorization() {
    let tmp = scratch();
    let r = rig_on(&tmp, Origin::start().await, false, false).await;
    for n in 1..=65 {
        let name = format!("cold-{n}");
        assert_byte(&r, &name, 5).await;
        settled(&r, n).await;
        assert_eq!(r.origin.seen.lock().unwrap().paths.len(), 2 * n);
    }
    r.origin.seen.lock().unwrap().deny_get = true;
    for n in 1..=65 {
        assert_byte(&r, &format!("cold-{n}"), 7).await;
    }
    assert_eq!(r.origin.seen.lock().unwrap().ranges.len(), 65);
    assert_eq!(r.nodes[0].svc.probe().unwrap().disk_reads.load(Acquire), 65);
    let origin = r.disconnect().await;
    origin.seen.lock().unwrap().deny_head = true;
    let r = rig_on(&tmp, origin, true, false).await;
    assert!(matches!(
        PageReader::open_pinned(r.router.clone(), "cold-1", true, deadline()).await,
        Err(Failure::DrcDenied)
    ));
    assert_eq!(r.nodes[0].svc.probe().unwrap().disk_reads.load(Acquire), 0);
    r.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn stalled_delete_allows_refill_and_preserves_successor() {
    let tmp = scratch();
    let r = rig_with_quota(&tmp, Origin::start().await, false, false, 4, 64 << 20).await;
    let p = r.nodes[0].svc.probe().unwrap();
    p.pause_delete(1, false);
    for (i, name) in ["a", "b", "c", "d"].into_iter().enumerate() {
        assert_byte(&r, name, 2).await;
        settled(&r, i + 1).await;
    }
    until(|| p.delete_held(1)).await;
    let page = |id: u64| tmp.path().join(format!("pages/{id:016x}.page"));
    timeout_at(deadline(), p.reclaimed.notified())
        .await
        .unwrap();
    assert!(page(1).exists() && !page(2).exists());
    assert_byte(&r, "a", 3).await;
    settled(&r, 5).await;
    timeout_at(deadline(), p.reclaimed.notified())
        .await
        .unwrap();
    assert!(p.delete_held(1) && !page(3).exists() && page(5).exists());
    p.resume_delete(1);
    timeout_at(deadline(), p.reclaimed.notified())
        .await
        .unwrap();
    assert!(!page(1).exists() && page(5).exists());
    r.origin.seen.lock().unwrap().deny_get = true;
    assert_byte(&r, "a", 4).await;
    assert_eq!(p.disk_reads.load(Acquire), 1);
    assert_eq!(r.origin.seen.lock().unwrap().ranges.len(), 5);
    r.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn eviction_skips_pinned_generation() {
    let tmp = scratch();
    let r = rig_with_quota(&tmp, Origin::start().await, false, false, 4, 64 << 20).await;
    for (i, name) in ["a", "b", "c"].into_iter().enumerate() {
        assert_byte(&r, name, 2).await;
        settled(&r, i + 1).await;
    }
    let p = r.nodes[0].svc.probe().unwrap();
    p.pause_read();
    let pinned = async {
        assert_byte(&r, "a", 4).await;
    };
    let evict = async {
        timeout_at(deadline(), p.read_held.notified())
            .await
            .unwrap();
        assert_byte(&r, "d", 0).await;
        timeout_at(deadline(), p.reclaimed.notified())
            .await
            .unwrap();
        assert!(tmp.path().join("pages/0000000000000001.page").exists());
        assert!(!tmp.path().join("pages/0000000000000002.page").exists());
        p.resume_read();
    };
    tokio::join!(pinned, evict);
    settled(&r, 4).await;
    assert_eq!(
        std::fs::read_dir(tmp.path().join("pages")).unwrap().count(),
        3
    );
    assert_eq!(r.origin.seen.lock().unwrap().ranges.len(), 4);
    assert_byte(&r, "b", 1).await;
    assert_eq!(r.origin.seen.lock().unwrap().ranges.len(), 5);
    r.close().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn stop_while_staged_never_publishes() {
    let tmp = scratch();
    let r = rig_on(&tmp, Origin::start().await, false, false).await;
    let root = std::fs::File::open(tmp.path()).unwrap();
    let svc = r.nodes[0].svc.clone();
    let p = svc.probe().unwrap();
    p.pause();
    assert_byte(&r, "stable", 0).await;
    timeout_at(deadline(), p.staged.notified()).await.unwrap();
    let closing = tokio::spawn(r.disconnect());
    until(|| !svc.active()).await;
    assert!(!closing.is_finished());
    assert!(root.try_lock().is_err());
    p.resume();
    let origin = timeout_at(deadline(), closing).await.unwrap().unwrap();
    assert_eq!(p.publications.load(Acquire), 0);
    assert!(svc.budget().idle());
    let r = rig_on(&tmp, origin, true, false).await;
    assert_eq!(
        std::fs::read_dir(tmp.path().join("pages")).unwrap().count(),
        0
    );
    assert_byte(&r, "stable", 2).await;
    settled(&r, 1).await;
    assert_eq!(r.origin.seen.lock().unwrap().ranges.len(), 2);
    r.close().await;
}

#[tokio::test]
async fn failed_fill_stays_in_the_demand_denominator() {
    let tmp = scratch();
    let r = rig_on(&tmp, Origin::start().await, false, false).await;
    let p = r.nodes[0].svc.probe().unwrap();
    let mut reader = r.open("stable").await;
    reader.seek(3 << 20).unwrap();
    let end = deadline();
    let start = std::time::Instant::now();
    let first = reader.read(2 << 20, end).await.unwrap();
    assert!(first
        .as_slice()
        .iter()
        .copied()
        .eq((3 << 20..4 << 20).map(byte)));
    drop(first);
    let cold = start.elapsed();
    settled(&r, 1).await;
    let published = start.elapsed();
    p.deny_quota
        .store(true, std::sync::atomic::Ordering::Release);
    let last = reader.read(1 << 20, end).await.unwrap();
    assert!(last
        .as_slice()
        .iter()
        .copied()
        .eq((4 << 20..5 << 20).map(byte)));
    drop(last);
    assert_eq!(reader.position(), 5 << 20);
    reader.complete();
    let sample = tokio::time::Instant::now() + Duration::from_secs(1);
    settled(&r, 1).await;
    tokio::time::sleep_until(sample).await;
    {
        let mut log = r.origin.seen.lock().unwrap();
        assert_eq!(log.bytes, 6 << 20);
        assert_eq!(log.abnormal_bytes, 0);
        log.deny_get = true;
    }
    // The two disjoint 1 MiB portions of the pinned version are the entire demand.
    let mut r = r;
    for restart in [false, true] {
        if restart {
            let origin = r.disconnect().await;
            r = rig_on(&tmp, origin, true, false).await;
        }
        let ready = std::time::Instant::now();
        let mut next = r.open("stable").await;
        next.seek(3 << 20).unwrap();
        let page = next.read(2 << 20, deadline()).await.unwrap();
        let delivered = page.as_slice().len();
        assert!(page
            .as_slice()
            .iter()
            .copied()
            .eq((3 << 20..4 << 20).map(byte)));
        drop(page);
        let hit = ready.elapsed();
        assert!(matches!(
            next.read(1 << 20, deadline()).await,
            Err(Failure::DrcDenied)
        ));
        assert_eq!(delivered * 2, 2 << 20);
        assert_eq!(next.position(), 4 << 20);
        next.complete();
        eprintln!("DRC sample restart={restart} covered={delivered} demand={} cold={cold:?} published={published:?} hit={hit:?}",2<<20);
    }
    r.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn verified_reply_survives_storage_failure() {
    use std::sync::atomic::Ordering::Release;
    for point in 1..=3 {
        let tmp = scratch();
        let rig = rig_on(&tmp, Origin::start().await, false, false).await;
        let svc = &rig.nodes[0].svc;
        let probe = svc.probe().unwrap();
        let mut reader = rig.open("whole").await;
        match point {
            1 => &svc.faults.pause_wait,
            2 => &svc.faults.pause_dispatch,
            _ => &svc.faults.pause,
        }
        .store(true, Release);
        probe.fail_io.store(point, Release);
        let read = tokio::spawn(async move {
            let bytes = reader.read(9, deadline()).await.unwrap();
            assert!(bytes.as_slice().iter().copied().eq((0..9).map(byte)));
            reader.complete();
        });
        timeout_at(deadline(), svc.faults.paused.notified())
            .await
            .unwrap();
        until(|| !svc.active()).await;
        svc.faults.resume.notify_one();
        read.await.unwrap();
        assert_eq!(probe.publications.load(Acquire), 0);
        assert!(
            PageReader::open_pinned(rig.router.clone(), "other", true, deadline())
                .await
                .is_err()
        );
        assert_eq!(rig.origin.seen.lock().unwrap().ranges.len(), 1);
        rig.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_during_verified_delivery() {
    use std::sync::atomic::Ordering::Release;
    let tmp = scratch();
    let rig = rig_on(&tmp, Origin::start().await, false, false).await;
    let svc = &rig.nodes[0].svc;
    let mut reader = rig.open("whole").await;
    svc.faults.pause.store(true, Release);
    svc.faults.pause_stop.store(true, Release);
    let read = tokio::spawn(async move { reader.read(9, deadline()).await.is_err() });
    timeout_at(deadline(), svc.faults.paused.notified())
        .await
        .unwrap();
    let service = svc.clone();
    let stop = tokio::spawn(async move {
        service.shutdown().await;
    });
    timeout_at(deadline(), svc.faults.stopped.notified())
        .await
        .unwrap();
    svc.faults.resume.notify_one();
    let rejected = timeout_at(deadline(), read).await;
    svc.faults.drain.notify_one();
    stop.await.unwrap();
    assert!(rejected.unwrap().unwrap());
    rig.close().await;
}

#[tokio::test]
async fn small_volume_replaces_cold_page_on_demand() {
    let tmp = scratch();
    let rig = rig_with_quota(&tmp, Origin::start().await, false, false, 128, 8 << 20).await;
    let p = rig.nodes[0].svc.probe().unwrap();
    assert_byte(&rig, "stable", 0).await;
    settled(&rig, 1).await;
    let page = std::fs::read_dir(tmp.path().join("pages"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let charge = page.metadata().unwrap().blocks() * 512;
    assert_eq!(2 * charge - (8 << 20), 8192);
    assert_byte(&rig, "trace", 3).await;
    timeout_at(deadline(), p.reclaimed.notified())
        .await
        .unwrap();
    settled(&rig, 1).await;
    assert!(!page.path().exists());
    assert_eq!(rig.origin.seen.lock().unwrap().ranges.len(), 2);
    assert_byte(&rig, "trace", 4).await;
    settled(&rig, 2).await;
    rig.origin.seen.lock().unwrap().deny_get = true;
    assert_byte(&rig, "trace", 5).await;
    assert_eq!(rig.origin.seen.lock().unwrap().ranges.len(), 3);
    assert_eq!(p.disk_reads.load(Acquire), 1);
    rig.close().await;
}
