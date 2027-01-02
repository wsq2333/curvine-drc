// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Isolated, fail-closed local page storage.
use std::io;
fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}
fn require(ok: bool) -> io::Result<()> {
    if ok {
        Ok(())
    } else {
        Err(invalid())
    }
}
fn checked(bytes: &[u8]) -> io::Result<&[u8]> {
    let (body, tail) = bytes.split_last_chunk::<4>().ok_or_else(invalid)?;
    require(crc32c::crc32c(body) == u32::from_be_bytes(*tail))?;
    Ok(body)
}
fn seal(mut b: Vec<u8>) -> Vec<u8> {
    b.extend(crc32c::crc32c(&b).to_be_bytes());
    b
}
mod coordinator;
mod eviction;
mod executor;
mod index;
mod ledger;
mod page_store;
mod read;
mod reclaim;
mod record;
mod recovery;
mod storage;
mod volume;
