// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

#![cfg(feature = "drc-test-support")]

#[path = "drc_rpc/rig.rs"]
mod rig;
use rig::{deadline, Rig};

#[tokio::test]
async fn signed_read_through_real_rpc() {
    let rig = Rig::new(1).await;
    assert_eq!(rig.binding.page_size, 4 << 20);
    let mut reader = rig.open("stable").await;
    let bytes = reader.read(137, deadline()).await.unwrap();
    assert!(bytes
        .as_slice()
        .iter()
        .copied()
        .eq((0..137).map(|i| (i % 251) as u8)));
    assert_eq!(reader.position(), 137);
    drop(bytes);
    reader.complete();
    {
        let log = rig.origin.seen.lock().unwrap();
        assert_eq!(log.paths.len(), 2);
        assert_eq!(log.signed, 2);
        assert_eq!(log.ranges, ["bytes=0-4194303"]);
        assert_eq!(log.conditions, ["\"fixed\""]);
        assert_eq!(log.bytes, 4 << 20);
        assert_eq!(log.abnormal_bytes, 0);
    }
    rig.close().await;
}

use curvine_model::read_cache::wire::Failure::*;
use curvine_unified_fs::read_cache::{
    direct::DirectGrant,
    reader::{Open, PageReader},
};
use std::sync::{atomic::Ordering, Arc};
use tokio::time::timeout_at;

async fn until(mut ready: impl FnMut() -> bool) {
    timeout_at(deadline(), async {
        while !ready() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coalesces_signed_head_and_get_after_leader_disconnect() {
    let rig = Rig::new(1).await;
    let svc = &rig.nodes[0].svc;
    let p = svc.partition(&rig.binding).unwrap();
    let route = rig.origin.key("stable");
    let key = rig
        .origin
        .source
        .mount()
        .object(&route, 6 << 20, "\"fixed\"")
        .unwrap()
        .page(4 << 20, 0)
        .unwrap();
    rig.origin.seen.lock().unwrap().pause_head = true;
    let mut jobs = tokio::task::JoinSet::new();
    for _ in 0..32 {
        let router = rig.router.clone();
        jobs.spawn(async move {
            let Open::Opened(r) = PageReader::open_pinned(router, "stable", true, deadline())
                .await
                .unwrap()
            else {
                panic!()
            };
            r
        });
    }
    timeout_at(deadline(), rig.origin.pending.notified())
        .await
        .unwrap();
    until(|| p.stats.readers(&route) == 32).await;
    {
        let mut log = rig.origin.seen.lock().unwrap();
        assert_eq!(log.paths.len(), 1);
        log.pause_head = false;
        log.pause_get = true;
    }
    rig.origin.release.notify_one();
    let mut reads = tokio::task::JoinSet::new();
    let mut first = jobs.join_next().await.unwrap().unwrap();
    let leader = tokio::spawn(async move { first.read(10, deadline()).await });
    timeout_at(deadline(), rig.origin.pending.notified())
        .await
        .unwrap();
    while let Some(r) = jobs.join_next().await {
        let mut r = r.unwrap();
        reads.spawn(async move {
            let bytes = r.read(257, deadline()).await.unwrap();
            assert!(bytes
                .as_slice()
                .iter()
                .copied()
                .eq((0..257).map(|i| (i % 251) as u8)));
        });
    }
    until(|| p.pages.readers(&key) == 32).await;
    assert_eq!(svc.budget().gets.used(), 1);
    leader.abort();
    assert!(leader.await.is_err());
    until(|| p.pages.readers(&key) == 31).await;
    svc.faults.pause.store(true, Ordering::Release);
    rig.origin.seen.lock().unwrap().pause_get = false;
    rig.origin.release.notify_one();
    timeout_at(deadline(), svc.faults.paused.notified())
        .await
        .unwrap();
    let mut late = rig.open("stable").await;
    let bytes = late.read(1, deadline()).await.unwrap();
    assert_eq!(bytes.as_slice(), [0]);
    drop(bytes);
    late.complete();
    svc.faults.resume.notify_one();
    while let Some(r) = reads.join_next().await {
        r.unwrap();
    }
    until(|| svc.budget().bytes.used() == 0).await;
    {
        let log = rig.origin.seen.lock().unwrap();
        assert_eq!(log.ranges.len(), 1);
        assert_eq!(log.paths.len(), 2);
        assert_eq!(log.signed, 2);
    }
    rig.close().await;
}

#[tokio::test]
async fn half_frame_failover_preserves_delivered_position() {
    let rig = Rig::new(2).await;
    let mut reader = rig.open("stable").await;
    let k = rig.origin.key("stable");
    let (t, q) = rig.router.pool.select(&k).unwrap().unwrap();
    assert_ne!(t.member.id, q.unwrap().member.id);
    let primary = &rig.nodes[t.member.id as usize - 1].svc;
    let end = deadline();
    reader.seek(3 << 20).unwrap();
    let first = reader.read(2 << 20, end).await.unwrap();
    assert_eq!(first.len(), 1 << 20);
    assert!(first
        .as_slice()
        .iter()
        .copied()
        .eq((3 << 20..4 << 20).map(|i| (i % 251) as u8)));
    primary.faults.cut.store(true, Ordering::Release);
    let tail = reader.read(1 << 20, end).await.unwrap();
    assert!(tail
        .as_slice()
        .iter()
        .copied()
        .eq((4 << 20..5 << 20).map(|i| (i % 251) as u8)));
    assert_eq!(reader.position(), 5 << 20);
    drop((first, tail));
    reader.complete();
    {
        let log = rig.origin.seen.lock().unwrap();
        assert_eq!(
            log.ranges,
            [
                "bytes=0-4194303",
                "bytes=4194304-6291455",
                "bytes=4194304-6291455"
            ]
        );
        assert_eq!(log.conditions, ["\"fixed\""; 3]);
        assert_eq!(log.paths.len(), 5);
    }
    rig.close().await;
}

#[tokio::test]
async fn replacement_after_prefix_is_terminal() {
    let rig = Rig::new(2).await;
    let mut reader = rig.open("respects").await;
    reader.seek(3 << 20).unwrap();
    let end = deadline();
    assert_eq!(reader.read(2 << 20, end).await.unwrap().len(), 1 << 20);
    rig.origin.seen.lock().unwrap().replaced = true;
    for _ in 0..2 {
        assert!(matches!(reader.read(1 << 20, end).await, Err(DrcChanged)));
        assert_eq!(reader.position(), 4 << 20);
    }
    assert_eq!(rig.origin.seen.lock().unwrap().paths.len(), 3);
    reader.complete();
    rig.close().await;
}

#[tokio::test]
async fn no_worker_requires_separate_grant_and_shared_limits() {
    let rig = Rig::new(0).await;
    let origin = &rig.origin;
    assert!(matches!(
        PageReader::open_pinned(rig.router.clone(), "stable", true, deadline()).await,
        Err(DrcOriginUnavailable)
    ));
    assert!(origin.seen.lock().unwrap().paths.is_empty());
    let grant = Arc::new(
        DirectGrant::new(
            &rig.router.pool,
            origin.source.mount(),
            origin.source.clone(),
            deadline(),
            1,
            20,
            8 << 20,
        )
        .unwrap(),
    );
    let Open::Opened(mut reader) =
        PageReader::open_with_grant(rig.router.clone(), "stable", true, deadline(), Some(grant))
            .await
            .unwrap()
    else {
        panic!()
    };
    reader.seek((6 << 20) - 1).unwrap();
    assert_eq!(
        reader.read(9, deadline()).await.unwrap().as_slice(),
        [((6u64 << 20) - 1).rem_euclid(251) as u8]
    );
    assert!(reader.read(1, deadline()).await.unwrap().is_empty());
    assert_eq!(
        origin.seen.lock().unwrap().ranges,
        ["bytes=4194304-6291455"]
    );
    reader.complete();
    rig.close().await;
}

#[tokio::test]
async fn revoke_with_buffered_data_and_preselection_boundaries() {
    let rig = Rig::new(1).await;
    assert!(matches!(
        PageReader::open_pinned(rig.router.clone(), "key", false, deadline()).await,
        Ok(Open::Bypass)
    ));
    assert!(matches!(
        PageReader::open_pinned(rig.router.clone(), "empty", true, deadline()).await,
        Ok(Open::Eof)
    ));
    assert!(matches!(
        PageReader::open_pinned(rig.router.clone(), "large", true, deadline()).await,
        Ok(Open::Bypass)
    ));
    let mut r = rig.open("stable").await;
    assert_eq!(r.read(1, deadline()).await.unwrap().len(), 1);
    rig.router.pool.revoke();
    assert!(matches!(r.read(5, deadline()).await, Err(DrcDenied)));
    assert_eq!(r.position(), 1);
    assert_eq!(rig.origin.seen.lock().unwrap().ranges.len(), 1);
    rig.close().await;
}

#[tokio::test]
async fn all_cancel_drains_before_reentry() {
    let rig = Rig::new(1).await;
    let mut r = rig.open("stable").await;
    rig.origin.seen.lock().unwrap().pause_get = true;
    tokio::select! {
        _=rig.origin.pending.notified()=>{}
        result=r.read(1,deadline())=>panic!("premature completion {result:?}")
    }
    assert_eq!(r.position(), 0);
    let b = rig.nodes[0].svc.budget();
    until(|| {
        b.tasks.used() == 0 && b.bytes.used() == 0 && b.waiters.used() == 0 && b.gets.used() == 0
    })
    .await;
    rig.origin.seen.lock().unwrap().pause_get = false;
    rig.origin.release.notify_one();
    assert_eq!(r.read(1, deadline()).await.unwrap().as_slice(), [0]);
    assert_eq!(rig.origin.seen.lock().unwrap().ranges.len(), 2);
    r.complete();
    rig.close().await;
}

#[tokio::test]
async fn primary_loss_allows_only_pinned_direct_tail() {
    let mut rig = Rig::new(1).await;
    let grant = DirectGrant::new(
        &rig.router.pool,
        rig.origin.source.mount(),
        rig.origin.source.clone(),
        deadline(),
        1,
        10,
        8 << 20,
    )
    .unwrap();
    let Open::Opened(mut r) = PageReader::open_with_grant(
        rig.router.clone(),
        "stable",
        true,
        deadline(),
        Some(Arc::new(grant)),
    )
    .await
    .unwrap() else {
        panic!()
    };
    r.seek(3 << 20).unwrap();
    let end = deadline();
    assert_eq!(r.read(2 << 20, end).await.unwrap().len(), 1 << 20);
    rig.nodes.pop().unwrap().close().await;
    let tail = r.read(1 << 20, end).await.unwrap();
    assert!(tail
        .as_slice()
        .iter()
        .copied()
        .eq((4 << 20..5 << 20).map(|i| (i % 251) as u8)));
    drop(tail);
    assert_eq!(rig.origin.seen.lock().unwrap().conditions, ["\"fixed\""; 2]);
    r.complete();
    rig.close().await;
}

#[tokio::test]
async fn source_errors_do_not_fan_out() {
    let rig = Rig::new(2).await;
    for (name, code) in [
        ("denied", DrcDenied),
        ("changed", DrcChanged),
        ("redirect", DrcInvalid),
        ("throttle", DrcThrottled),
        ("unavailable", DrcOriginUnavailable),
        ("not-found", DrcNotFound),
    ] {
        let r = PageReader::open_pinned(rig.router.clone(), name, true, deadline()).await;
        assert!(matches!(r,Err(e) if e==code));
    }
    let log_count = rig.origin.seen.lock().unwrap().paths.len();
    assert_eq!(log_count, 6);
    rig.close().await;
}

#[tokio::test]
async fn isolated_domains_share_neither_metadata_nor_page() {
    let rig = Rig::with_options(1, 1 << 20, true).await;
    let other = rig.other.as_ref().unwrap().clone();
    let (a, b) = tokio::join!(
        rig.open("stable"),
        PageReader::open_pinned(other, "stable", true, deadline())
    );
    let mut a = a;
    let Open::Opened(mut b) = b.unwrap() else {
        panic!()
    };
    let (x, y) = tokio::join!(a.read(11, deadline()), b.read(11, deadline()));
    assert_eq!(x.unwrap().as_slice(), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    assert_eq!(y.unwrap().as_slice(), [0x5a; 11]);
    a.complete();
    b.complete();
    {
        let log = rig.origin.seen.lock().unwrap();
        assert_eq!(log.paths.len(), 4);
        assert_eq!(log.ranges.len(), 2);
        assert_eq!(log.bytes, 2 << 20);
    }
    rig.close().await;
}

#[tokio::test]
async fn one_mib_random_access_and_bad_response_accounting() {
    let rig = Rig::with_options(1, 1 << 20, false).await;
    let mut reader = rig.open("trace").await;
    let len = (6 << 20) + 17;
    for offset in [len - 1, 1, 1 << 20, (3 << 20) - 11, 257, 0, len] {
        reader.seek(offset).unwrap();
        let end = deadline();
        let mut actual = Vec::new();
        while actual.len() < 137 {
            let data = reader.read(137 - actual.len(), end).await.unwrap();
            if data.is_empty() {
                break;
            }
            actual.extend_from_slice(data.as_slice());
        }
        assert!(actual
            .into_iter()
            .eq((offset..(offset + 137).min(len)).map(|i| (i % 251) as u8)));
    }
    reader.complete();
    let mut bad = rig.open("short").await;
    assert!(matches!(bad.read(9, deadline()).await, Err(DrcInvalid)));
    assert_eq!(bad.position(), 0);
    assert_eq!(rig.origin.seen.lock().unwrap().abnormal_bytes, 8);
    rig.close().await;
}

#[tokio::test]
async fn busy_origin_capacity_is_not_a_transport_failure() {
    let rig = Rig::new(2).await;
    let mut r = rig.open("stable").await;
    let key = rig.origin.key("stable");
    let t = rig.router.pool.select(&key).unwrap().unwrap().0;
    let b = rig.nodes[t.member.id as usize - 1].svc.budget();
    let full = b.gets.reserve(1).unwrap();
    assert!(matches!(r.read(1, deadline()).await, Err(DrcBusy)));
    assert_eq!(r.position(), 0);
    assert_eq!(rig.origin.seen.lock().unwrap().paths.len(), 1);
    drop(full);
    assert_eq!(r.read(1, deadline()).await.unwrap().as_slice(), [0]);
    r.complete();
    rig.close().await;
}

#[tokio::test]
async fn newer_backup_metadata_cannot_rebind_a_handle() {
    let mut rig = Rig::new(2).await;
    let mut reader = rig.open("respects").await;
    let route = rig.origin.key("respects");
    let t = rig.router.pool.select(&route).unwrap().unwrap().0;
    let end = deadline();
    reader.seek(3 << 20).unwrap();
    assert_eq!(reader.read(2 << 20, end).await.unwrap().len(), 1 << 20);
    rig.origin.seen.lock().unwrap().replaced = true;
    rig.nodes.remove(t.member.id as usize - 1).close().await;
    assert!(matches!(reader.read(1 << 20, end).await, Err(DrcChanged)));
    assert_eq!(reader.position(), 4 << 20);
    {
        let log = rig.origin.seen.lock().unwrap();
        assert_eq!(log.ranges.len(), 1);
        assert_eq!(log.paths.len(), 3);
    }
    reader.complete();
    rig.close().await;
}

#[tokio::test]
async fn cold_opens_only_touch_the_requested_origin_objects() {
    let rig = Rig::new(1).await;
    for i in 1..=65 {
        let name = format!("cold-{i}");
        let mut r = rig.open(&name).await;
        assert_eq!(
            r.read(10, deadline()).await.unwrap().as_slice(),
            [0, 1, 2, 3, 4, 5, 6, 7, 8]
        );
        assert!(r.read(1, deadline()).await.unwrap().is_empty());
        r.complete();
        r.complete();
        assert!(matches!(r.read(1, deadline()).await, Err(DrcCancelled)));
        let log = rig.origin.seen.lock().unwrap();
        assert_eq!(log.paths.len(), 2 * i);
        assert_eq!(
            log.paths[2 * i - 2..],
            [format!("/root/{name}"), format!("/root/{name}")]
        );
        assert_eq!(log.signed, 2 * i);
        assert_eq!(log.ranges[i - 1], "bytes=0-8");
        assert_eq!(rig.router.pool.usage(), (1, 1, 0));
    }
    rig.close().await;
}

#[tokio::test]
async fn short_waiter_deadline_does_not_cancel_the_shared_get() {
    let rig = Rig::new(1).await;
    let mut a = rig.open("stable").await;
    let mut b = rig.open("stable").await;
    rig.origin.seen.lock().unwrap().pause_get = true;
    let long = tokio::spawn(async move { a.read(1, deadline()).await });
    timeout_at(deadline(), rig.origin.pending.notified())
        .await
        .unwrap();
    let end = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
    let budget = rig.nodes[0].svc.budget();
    let short = tokio::spawn(async move {
        assert!(matches!(b.read(1, end).await, Err(DrcDeadline)));
        assert_eq!(b.position(), 0);
    });
    until(|| budget.waiters.used() == 2).await;
    short.await.unwrap();
    until(|| budget.waiters.used() == 1).await;
    assert_eq!(budget.gets.used(), 1);
    rig.origin.release.notify_one();
    assert_eq!(long.await.unwrap().unwrap().as_slice(), [0]);
    assert_eq!(rig.origin.seen.lock().unwrap().ranges.len(), 1);
    rig.close().await;
}

#[tokio::test]
async fn shutdown_interrupts_an_inflight_get_and_rejects_reentry() {
    let mut rig = Rig::new(1).await;
    let mut r = rig.open("stable").await;
    rig.origin.seen.lock().unwrap().pause_get = true;
    let read = tokio::spawn(async move {
        assert!(matches!(
            r.read(1, deadline()).await,
            Err(DrcOriginUnavailable | DrcCancelled)
        ));
        assert_eq!(r.position(), 0);
    });
    timeout_at(deadline(), rig.origin.pending.notified())
        .await
        .unwrap();
    timeout_at(deadline(), rig.nodes.pop().unwrap().close())
        .await
        .unwrap();
    read.await.unwrap();
    rig.origin.release.notify_one();
    assert!(matches!(
        PageReader::open_pinned(rig.router.clone(), "stable", true, deadline()).await,
        Err(DrcOriginUnavailable)
    ));
    assert_eq!(rig.origin.seen.lock().unwrap().paths.len(), 2);
    rig.close().await;
}
