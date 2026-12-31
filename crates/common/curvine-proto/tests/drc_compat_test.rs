// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

use curvine_proto::*;
use prost::Message;

fn round_trip<T: Message + Default + PartialEq>(value: T) {
    assert_eq!(T::decode(value.encode_to_vec().as_slice()).unwrap(), value);
}

#[test]
fn drc_presence_and_unknown_codes_survive_the_wire() {
    assert_ne!(
        DrcPage::default().encode_to_vec(),
        DrcPage {
            number: Some(0),
            ..Default::default()
        }
        .encode_to_vec()
    );
    let unknown = DrcError { code: Some(999) };
    assert!(DrcErrorCode::from_i32(unknown.code.unwrap()).is_none());
    round_trip(DrcReadPageResponse {
        request: Some(DrcReadPageRequest {
            target: Some(DrcTarget {
                version: Some(2),
                ..Default::default()
            }),
            page: Some(DrcPage {
                number: Some(u64::MAX),
                ..Default::default()
            }),
        }),
        error: Some(unknown),
    });
    round_trip(DrcStatResponse {
        request: Some(DrcStatRequest {
            scope: Some(DrcScope {
                mount_id: Some(0),
                ..Default::default()
            }),
            ..Default::default()
        }),
        length: Some(0),
        valid_ms: Some(0),
        ..Default::default()
    });
}

#[test]
fn legacy_block_read_wire_is_unchanged() {
    let wire = [8, 1, 16, 0, 24, 7, 32, 4, 40, 0];
    let request = BlockReadRequest::decode(&wire[..]).unwrap();
    assert_eq!(request.id, 1);
    assert_eq!(request.len, 7);
    // The legacy sender omitted the three required read-ahead defaults.
    // Prost materializes them on re-encode.
    let mut expected = wire.to_vec();
    expected.extend([64, 1, 72, 128, 128, 128, 2, 80, 128, 128, 64]);
    assert_eq!(request.encode_to_vec(), expected);
}
