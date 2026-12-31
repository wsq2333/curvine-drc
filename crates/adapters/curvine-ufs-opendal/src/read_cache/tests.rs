// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

use super::test_support::*;
use super::*;

#[tokio::test]
async fn reject_unexpected_signer_before_transport() {
    let origin = Origin::start().await;
    let port = origin
        .source
        .base
        .parse::<Uri>()
        .unwrap()
        .port_u16()
        .unwrap();
    let uri: Uri = format!("http://127.0.0.1:{port}/root/unused")
        .parse()
        .unwrap();
    let checked = Checked {
        transport: reqwest::Client::builder().no_proxy().build().unwrap(),
        signer: "OSS fixture:".into(),
    };
    for case in ["missing", "wrong", "empty", "duplicate", "joined", "token"] {
        let mut req = Request::head(uri.clone());
        let valid = "OSS fixture:example";
        req = match case {
            "missing" => req,
            "wrong" => req.header(header::AUTHORIZATION, "OSS fixture2:example"),
            "empty" => req.header(header::AUTHORIZATION, "OSS fixture:"),
            "joined" => req.header(header::AUTHORIZATION, format!("{valid}, {valid}")),
            "duplicate" => req
                .header(header::AUTHORIZATION, valid)
                .header(header::AUTHORIZATION, valid),
            _ => req
                .header(header::AUTHORIZATION, valid)
                .header("x-oss-security-token", "unused"),
        };
        let request = req.body(Buffer::new()).unwrap();
        let result = verified(uri.clone(), None, checked.fetch(request)).await;
        assert!(matches!(result, Err(Denied)), "{case}");
    }
    assert!(origin.seen.lock().unwrap().paths.is_empty());
}

// Never change process-wide credentials while other tests might be running.
#[tokio::test]
async fn explicit_mount_identity() {
    const CASE: &str = "DRC_IDENTITY_FIXTURE";
    let Ok(case) = std::env::var(CASE) else {
        for mode in ["ambient", "token", "role"] {
            let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
            cmd.env_clear()
                .env(CASE, mode)
                .args(["--exact", "read_cache::tests::explicit_mount_identity"]);
            match mode {
                "ambient" => {
                    cmd.env("ALIBABA_CLOUD_ACCESS_KEY_ID", "ambient")
                        .env("ALIBABA_CLOUD_ACCESS_KEY_SECRET", "unused");
                }
                "token" => {
                    cmd.env("ALIBABA_CLOUD_SECURITY_TOKEN", "unused");
                }
                _ => {
                    cmd.env("ALIBABA_CLOUD_ROLE_ARN", "unused");
                }
            }
            let output = cmd.output().unwrap();
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "isolated {mode} test failed"
            );
        }
        return;
    };

    let ep = "http://origin.invalid";
    for (id, secret) in [
        (None, None),
        (Some("fixture"), None),
        (None, Some("fixture")),
        (Some(""), Some("fixture")),
        (Some("fixture"), Some(" ")),
        (Some("a:b"), Some("fixture")),
        (Some("fixture"), Some("bad\nvalue")),
    ] {
        assert!(matches!(
            PageSource::new(mount_as(ep, id, secret)),
            Err(Denied)
        ));
    }
    if case == "token" {
        assert!(matches!(PageSource::new(mount(ep)), Err(Denied)));
    } else if case == "ambient" {
        async fn read(id: &'static str) {
            let f = Origin::start_as(id).await;
            let object = f.source.stat(&f.key("same")).await.unwrap().object.unwrap();
            let page = f
                .source
                .read_page(&object.page(4, 0).unwrap())
                .await
                .unwrap();
            assert_eq!(page.as_ref(), &[0, 1, 2, 3]);
            let log = f.seen.lock().unwrap();
            assert_eq!((log.signed, log.paths.len()), (2, 2));
        }
        tokio::join!(read("one"), read("two"));
    }
}

#[tokio::test]
async fn require_unambiguous_object_type_on_head_and_get() {
    let f = Origin::start().await;
    let rejected = [
        ("link", Denied),
        ("append", Invalid),
        ("unknown", Invalid),
        ("duplicate", Invalid),
        ("conflict", Invalid),
        ("joined", Invalid),
        ("no-type", Invalid),
        ("denied", Denied),
        ("changed", Changed),
    ];
    for (name, error) in rejected {
        assert_eq!(
            f.source.stat(&f.key(name)).await.err(),
            Some(error),
            "{name}"
        );
    }
    assert!(f.seen.lock().unwrap().ranges.is_empty());
    for (name, error) in rejected {
        assert_eq!(
            f.source.read_page(&f.page(name, TAG, 4, 0)).await,
            Err(error),
            "{name}"
        );
    }
    for name in ["link-get", "link-whole", "normal", "multipart"] {
        let object = f.source.stat(&f.key(name)).await.unwrap().object.unwrap();
        let size = if name == "link-whole" { 9 } else { 4 };
        let result = f.source.read_page(&object.page(size, 0).unwrap()).await;
        if name.starts_with("link") {
            assert_eq!(result, Err(Denied));
        } else {
            assert_eq!(result.unwrap().as_ref(), &[0, 1, 2, 3]);
        }
    }
    for name in ["empty", "large"] {
        assert!(f.source.stat(&f.key(name)).await.unwrap().object.is_none());
    }
}

#[tokio::test]
async fn classify_origin_failures_without_replaying_requests() {
    let client = reqwest::Client::builder().read_timeout(Duration::from_millis(500));
    let f = Origin::with_client("fixture", client).await;
    tokio::time::timeout(Duration::from_secs(8), async {
        for (name, error) in [("not-found", NotFound), ("throttle", Throttled)] {
            let key = f.key(name);
            assert_eq!(f.source.stat(&key).await.err(), Some(error));
            assert!(f.source.stat(&key).await.is_ok());
        }
        for (name, error) in [
            ("gone", NotFound),
            ("slow", Throttled),
            ("unavailable", Unavailable),
            ("timeout", Unavailable),
            ("stall", Unavailable),
        ] {
            let page = f.page(name, TAG, 4, 0);
            assert_eq!(f.source.read_page(&page).await, Err(error), "{name}");
            if name == "stall" {
                // The server already sent valid headers before withholding the body.
                f.pending.notified().await;
            }
            assert_eq!(
                f.source.read_page(&page).await.unwrap().as_ref(),
                &[0, 1, 2, 3]
            );
        }
        for name in ["short", "length", "offset"] {
            assert_eq!(
                f.source.read_page(&f.page(name, TAG, 4, 0)).await,
                Err(Invalid)
            );
        }
        let log = f.seen.lock().unwrap();
        assert_eq!((log.paths.len(), log.ranges.len()), (17, 13));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn verify_head_target_and_ranges() {
    let f = Origin::start().await;
    for ep in [
        "http://user@localhost",
        "http://localhost/other",
        "http://localhost?bad",
        "ftp://localhost",
    ] {
        assert!(PageSource::new(mount(ep)).is_err());
    }
    let stat = f.source.stat(&f.key("normal")).await.unwrap();
    assert_eq!(stat.length, 9);
    let object = stat.object.unwrap();
    assert_eq!(object.etag(), TAG);
    assert_eq!(
        f.source
            .read_page(&object.page(4, 2).unwrap())
            .await
            .unwrap()
            .as_ref(),
        &[8]
    );
    assert_eq!(f.seen.lock().unwrap().ranges, vec!["bytes=8-8"]);
    let stale = ObjectKey::new(f.key("normal"), 2, "old", TAG, 9).unwrap();
    assert_eq!(
        f.source.read_page(&stale.page(4, 0).unwrap()).await,
        Err(Denied)
    );
    let alien = RouteKey::new("test", 0, "other", "normal").unwrap();
    assert!(matches!(f.source.stat(&alien).await, Err(Denied)));
    assert_eq!(f.seen.lock().unwrap().paths.len(), 2);
    assert!(f.source.stat(&f.key("folder/a b")).await.is_ok());
    assert!(f
        .seen
        .lock()
        .unwrap()
        .paths
        .iter()
        .any(|p| p == "/root/folder/a%20b"));
    for name in ["redirect", "weak", "missing"] {
        assert!(
            matches!(f.source.stat(&f.key(name)).await, Err(Invalid)),
            "{name}"
        );
    }
    for (name, expected) in [
        ("redirect", Invalid),
        ("offset", Invalid),
        ("total", Invalid),
        ("length", Invalid),
        ("partial200", Invalid),
        ("short", Invalid),
        ("missing", Invalid),
        ("wrong", Changed),
        ("changed", Changed),
        ("denied", Denied),
        ("unavailable", Unavailable),
    ] {
        assert_eq!(
            f.source.read_page(&f.page(name, TAG, 4, 0)).await,
            Err(expected),
            "{name}"
        );
    }
    assert!(f
        .source
        .read_page(&f.page("unavailable", TAG, 4, 0))
        .await
        .is_ok());
    assert_eq!(
        f.source
            .read_page(&f.page("whole", TAG, 16, 0))
            .await
            .unwrap()
            .len(),
        9
    );
    assert!(f
        .seen
        .lock()
        .unwrap()
        .paths
        .iter()
        .all(|p| p.starts_with("/root/")));
}

#[tokio::test]
async fn pin_both_pages_across_replacement() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for name in ["stable", "respects", "ignores"] {
            let f = Origin::start().await;
            let key = f.key(name);
            let object = f.source.stat(&key).await.unwrap().object.unwrap();
            assert_eq!((object.etag(), object.length()), (TAG, PINNED_LEN));
            let first = f
                .source
                .read_page(&object.page(PAGE, 0).unwrap())
                .await
                .unwrap();
            let split = u64::from(PAGE);
            assert!(first.iter().copied().eq((0..split).map(byte)));

            // First response fully consumed. Change the source before the next request.
            f.seen.lock().unwrap().replaced = name != "stable";
            let tail = f.source.read_page(&object.page(PAGE, 1).unwrap()).await;
            if name == "stable" {
                assert!(tail
                    .unwrap()
                    .iter()
                    .copied()
                    .eq((split..PINNED_LEN).map(byte)));
            } else {
                assert_eq!(tail.err(), Some(Changed), "{name}");
            }
            {
                let log = f.seen.lock().unwrap();
                assert_eq!(log.paths.len(), 3);
                assert_eq!(log.ranges, ["bytes=0-4194303", "bytes=4194304-6291455"]);
                assert_eq!(log.conditions, [TAG, TAG]);
            }
            if name != "stable" {
                let new = f.source.stat(&key).await.unwrap().object.unwrap();
                assert_eq!((object.etag(), new.etag()), (TAG, REPLACED));
                let data = f
                    .source
                    .read_page(&new.page(PAGE, 1).unwrap())
                    .await
                    .unwrap();
                assert_eq!(data.len() as u64, PINNED_LEN - split);
                assert!(data.iter().all(|&v| v == 0xff));
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn isolate_parallel_versions_and_cancelled_bodies() {
    let f = Origin::start().await;
    tokio::time::timeout(Duration::from_secs(5), async {
        let a = f.page("concurrent", TAG, 4, 0);
        let b = f.page("concurrent", "\"other\"", 4, 0);
        let (x, y) = tokio::join!(f.source.read_page(&a), f.source.read_page(&b));
        assert_eq!(x.unwrap().as_ref(), &[0, 1, 2, 3]);
        assert_eq!(y.unwrap().as_ref(), b"else");
        let page = f.page("cancel", TAG, 4, 0);
        tokio::select! {
            _=f.pending.notified()=>{}
            result=f.source.read_page(&page)=>panic!("premature completion: {result:?}")
        }
        assert_eq!(
            f.source.read_page(&page).await.unwrap().as_ref(),
            &[0, 1, 2, 3]
        );
    })
    .await
    .unwrap();
}

// One profile per process so the Linux high-water mark is not inherited from
// another page size. This measures an isolated source adapter, not a warm FS.
#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "offline page-size calibration, DRC_PAGE_KIB=0,1024,4096"]
async fn page_size_replay() {
    use std::time::Instant;
    const K: u64 = 1024;
    const M: u64 = 1024 * K;
    const N: usize = 20;
    let kib: u32 = std::env::var("DRC_PAGE_KIB")
        .unwrap_or_else(|_| "0".into())
        .parse()
        .unwrap();
    assert!(matches!(kib, 0 | 1024 | 4096));
    let f = Origin::start().await;
    let route = f.key("trace");
    for (name, begin, end) in [
        ("small", 0, 128 * K),
        ("one", 0, M),
        ("four", 0, 4 * M),
        ("cross", 4 * M - 64 * K, 4 * M + 64 * K),
        ("tail", LENGTH - 128 * K, LENGTH),
        ("full", 0, LENGTH),
    ] {
        let mut first = Vec::new();
        let mut elapsed = Vec::new();
        let mut total = 0;
        let mut gets = 0;
        for sample in 0..=N {
            *f.seen.lock().unwrap() = Log::default();
            let start = Instant::now();
            let object = f.source.stat(&route).await.unwrap().object.unwrap();
            let mut cursor = begin;
            let mut slices = Vec::new();
            while cursor < end {
                let (range, bytes) = if kib == 0 {
                    let r = cursor..end.min(cursor + 4 * M);
                    let b = f.source.read_range(&object, r.clone()).await.unwrap();
                    (r, b)
                } else {
                    let size = kib * 1024;
                    let p = object.page(size, cursor / u64::from(size)).unwrap();
                    (p.range(), f.source.read_page(&p).await.unwrap())
                };
                let next = range.end.min(end);
                let part =
                    bytes.slice((cursor - range.start) as usize..(next - range.start) as usize);
                if cursor == begin && sample != 0 {
                    first.push(start.elapsed().as_micros());
                }
                slices.push(part);
                cursor = next;
            }
            let us = start.elapsed().as_micros();
            // Validate outside the measured interval, including the discarded warmup.
            assert!(slices.iter().flatten().copied().eq((begin..end).map(byte)));
            let log = f.seen.lock().unwrap();
            assert_eq!(log.paths.len(), log.ranges.len() + 1);
            let mut expected = begin;
            for r in &log.ranges {
                let (a, b) = r.strip_prefix("bytes=").unwrap().split_once('-').unwrap();
                let (a, b) = (a.parse::<u64>().unwrap(), b.parse::<u64>().unwrap() + 1);
                let size = u64::from(kib) * K;
                let wanted = if kib == 0 {
                    (expected, end.min(expected + 4 * M))
                } else {
                    let aligned = expected / size * size;
                    (aligned, LENGTH.min(aligned + size))
                };
                assert_eq!((a, b), wanted);
                expected = b;
            }
            assert!(expected >= end);
            if sample != 0 {
                elapsed.push(us);
                total += log.bytes;
                gets += log.ranges.len();
            }
        }
        first.sort_unstable();
        elapsed.sort_unstable();
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let peak = status
            .lines()
            .find(|s| s.starts_with("VmHWM:"))
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap();
        println!(
            "TRACE,{kib},{name},{N},{},{},{},{},{},{},{peak}",
            first[N / 2 - 1],
            first[N * 95 / 100 - 1],
            elapsed[N / 2 - 1],
            gets / N,
            total / N as u64,
            end - begin
        );
    }
}
