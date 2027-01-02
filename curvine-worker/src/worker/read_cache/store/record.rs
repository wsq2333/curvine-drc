// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

use super::{checked, invalid, require, seal};
use curvine_model::read_cache::PageKey;
use std::io;

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[repr(u8)]
pub(super) enum State {
    Writing = 1,
    Live = 2,
    Retiring = 3,
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Record {
    pub id: u64,
    pub key: PageKey,
    pub charge: u64,
    pub crc: u32,
    pub state: State,
}

impl Record {
    pub fn len(&self) -> usize {
        let r = self.key.range();
        (r.end - r.start) as usize
    }
    pub fn name(&self, temp: bool) -> String {
        let suffix = if temp { "tmp" } else { "page" };
        format!("{:016x}.{suffix}", self.id)
    }
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        require(self.id != 0 && self.charge >= self.len() as u64)?;
        let mut b = vec![1, self.state as u8];
        b.extend(self.id.to_be_bytes());
        b.extend(self.charge.to_be_bytes());
        b.extend(self.crc.to_be_bytes());
        b.extend((self.len() as u32).to_be_bytes());
        b.extend(self.key.encode_local_v1().ok_or_else(invalid)?);
        Ok(seal(b))
    }
    pub fn decode(data: &[u8]) -> io::Result<Self> {
        let raw = checked(data)?;
        require(raw.len() > 26 && raw[0] == 1)?;
        let state = match raw[1] {
            1 => State::Writing,
            2 => State::Live,
            3 => State::Retiring,
            _ => return Err(invalid()),
        };
        let rec = Self {
            id: u64::from_be_bytes(raw[2..10].try_into().unwrap()),
            charge: u64::from_be_bytes(raw[10..18].try_into().unwrap()),
            crc: u32::from_be_bytes(raw[18..22].try_into().unwrap()),
            key: PageKey::decode_local_v1(&raw[26..]).ok_or_else(invalid)?,
            state,
        };
        require(rec.encode()? == data)?;
        Ok(rec)
    }
}

impl Record {
    pub fn file_size(&self) -> io::Result<u64> {
        // Magic and version, volume id, record length, immutable Writing record, payload.
        Ok(25 + self.encode()?.len() as u64 + self.len() as u64)
    }
}
#[cfg(test)]
pub(super) fn specimen(id: u64) -> Record {
    use curvine_model::read_cache::{ObjectKey, RouteKey};
    let route = RouteKey::new("c", 1, "d", "p").unwrap();
    let key = ObjectKey::new(route, 1, &"a".repeat(32), "\"e\"", 3)
        .unwrap()
        .page(1 << 20, 0)
        .unwrap();
    Record {
        id,
        key,
        crc: crc32c::crc32c(b"abc"),
        charge: 4096,
        state: State::Writing,
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn record_is_bounded_and_checked() {
        let r = specimen(1);
        let mut b = r.encode().unwrap();
        assert_eq!(r.name(false), "0000000000000001.page");
        assert!(Record::decode(&b).unwrap() == r);
        for n in 0..b.len() {
            b[n] ^= 1;
            assert!(Record::decode(&b).is_err());
            b[n] ^= 1;
        }
    }
}
