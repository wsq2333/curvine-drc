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
