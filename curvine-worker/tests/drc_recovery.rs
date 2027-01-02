// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

#![cfg(all(target_os = "linux", feature = "drc-test-support"))]
use curvine_worker::read_cache::store::crash;
use std::{
    io::{BufRead, BufReader, Write},
    os::unix::{fs::PermissionsExt, process::ExitStatusExt},
    path::Path,
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

fn barrier(point: &'static str) {
    let case = std::env::var("DRC_CASE");
    if case.as_deref() == Ok("collision") && point == "intent" {
        std::fs::write("pages/0000000000000002.tmp", b"sentinel").unwrap();
    }
    if case.as_deref() == Ok(point) {
        println!("\nDRC_CUT");
        std::io::stdout().flush().unwrap();
        loop {
            thread::park();
        }
    }
}
#[test]
fn child() {
    let Ok(point) = std::env::var("DRC_CASE") else {
        return;
    };
    let root = std::env::current_dir().unwrap();
    if point.starts_with("slow_") {
        crash::exercise_stalled_delete(&root, point == "slow_sync", barrier).unwrap();
    } else {
        crash::exercise(&root, point.starts_with("init"), point == "replay", barrier).unwrap();
    }
    panic!("missed crash point");
}
fn interrupt(root: &Path, point: &str) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .env_clear()
        .current_dir(root)
        .env("DRC_CASE", point)
        .args(["--exact", "child", "--nocapture"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = mpsc::sync_channel(1);
    let reader = thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if line == "DRC_CUT" {
                let _ = tx.send(());
                break;
            }
        }
    });
    let arrived = rx.recv_timeout(Duration::from_secs(20));
    let _ = child.kill();
    let status = child.wait().unwrap();
    reader.join().unwrap();
    assert!(arrived.is_ok(), "missing barrier {point}");
    assert_eq!(status.signal(), Some(libc::SIGKILL));
}
fn scratch() -> tempfile::TempDir {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    tmp
}
#[test]
fn stalled_delete_replays_only_unfinished_generation() {
    for (point, pages) in [("slow_unlink", 3), ("slow_sync", 2)] {
        let tmp = scratch();
        interrupt(tmp.path(), point);
        assert_eq!(crash::inventory(tmp.path()).unwrap(), (3, 3, pages));
        for _ in 0..2 {
            assert!(crash::inspect(tmp.path()).unwrap());
            assert_eq!(crash::inventory(tmp.path()).unwrap(), (2, 2, 2));
            assert!(tmp.path().join("pages/0000000000000003.page").exists());
        }
    }
}
#[test]
fn interrupted_initialization_stays_offline() {
    for point in ["init_marker", "init_db"] {
        let tmp = scratch();
        interrupt(tmp.path(), point);
        assert!(crash::inspect(tmp.path()).is_err());
        assert!(tmp.path().join("INITIALIZING").exists());
    }
}
#[test]
fn crash_boundaries() {
    for (point, expected) in [
        ("reserved", Some(false)),
        ("intent", Some(false)),
        ("created", Some(false)),
        ("partial", Some(false)),
        ("file_sync", Some(false)),
        ("prepared", Some(false)),
        ("binding", Some(false)),
        ("bound", Some(false)),
        ("linked", Some(false)),
        ("renamed", Some(false)),
        ("dir_sync", Some(false)),
        ("batch", None),
        ("published", Some(true)),
        ("visible", Some(true)),
        ("blocked", Some(true)),
        ("retired", Some(false)),
        ("unpinned", Some(false)),
        ("successor", Some(true)),
        ("unlinked", Some(true)),
        ("deletion_sync", Some(true)),
        ("forget", Some(true)),
    ] {
        let tmp = scratch();
        interrupt(tmp.path(), point);
        let inventory = crash::inventory(tmp.path()).unwrap();
        match point {
            "prepared" | "binding" => assert_eq!(inventory, (2, 1, 1)),
            "bound" => assert_eq!(inventory, (2, 2, 1)),
            "linked" | "renamed" => assert_eq!(inventory, (2, 2, 2)),
            "forget" => assert_eq!(inventory, (2, 2, 2)),
            _ => {}
        }
        let first = crash::inspect(tmp.path()).unwrap();
        if let Some(want) = expected {
            assert_eq!(first, want, "{point}");
        }
        assert_eq!(crash::inspect(tmp.path()).unwrap(), first, "{point}");
    }
}
#[test]
fn interrupted_recovery_is_idempotent() {
    for point in [
        "partial", "binding", "bound", "linked", "renamed", "retired", "unlinked",
    ] {
        let tmp = scratch();
        interrupt(tmp.path(), point);
        interrupt(tmp.path(), "replay");
        for _ in 0..2 {
            assert_eq!(crash::inspect(tmp.path()).unwrap(), point == "unlinked");
        }
    }
}

#[test]
fn collision_survives_repeated_open() {
    use std::os::unix::fs::MetadataExt;
    let tmp = scratch();
    interrupt(tmp.path(), "collision");
    let p = tmp.path().join("pages/0000000000000002.tmp");
    let m = p.metadata().unwrap();
    for _ in 0..2 {
        assert!(crash::inspect(tmp.path()).is_err());
        assert_eq!(std::fs::read(&p).unwrap(), b"sentinel");
        assert_eq!(p.metadata().unwrap().ino(), m.ino());
        assert_eq!(
            p.metadata().unwrap().created().unwrap(),
            m.created().unwrap()
        );
    }
}
