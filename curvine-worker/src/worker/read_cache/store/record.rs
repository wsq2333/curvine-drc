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
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct Owner {
    pub volume: u128,
    pub id: u64,
    pub device: u64,
    pub inode: u64,
    pub seconds: i64,
    pub nanos: u32,
}

#[cfg(test)]
impl Owner {
    pub fn encode(self) -> io::Result<Vec<u8>> {
        require(
            self.volume != 0
                && self.id != 0
                && self.device != 0
                && self.inode != 0
                && self.seconds > 0
                && self.nanos < 1_000_000_000,
        )?;
        let mut raw = vec![1];
        raw.extend(self.volume.to_be_bytes());
        raw.extend(self.id.to_be_bytes());
        raw.extend(self.device.to_be_bytes());
        raw.extend(self.inode.to_be_bytes());
        raw.extend(self.seconds.to_be_bytes());
        raw.extend(self.nanos.to_be_bytes());
        Ok(seal(raw))
    }

    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        let raw = checked(bytes)?;
        require(raw.len() == 53 && raw[0] == 1)?;
        let owner = Self {
            volume: u128::from_be_bytes(raw[1..17].try_into().unwrap()),
            id: u64::from_be_bytes(raw[17..25].try_into().unwrap()),
            device: u64::from_be_bytes(raw[25..33].try_into().unwrap()),
            inode: u64::from_be_bytes(raw[33..41].try_into().unwrap()),
            seconds: i64::from_be_bytes(raw[41..49].try_into().unwrap()),
            nanos: u32::from_be_bytes(raw[49..53].try_into().unwrap()),
        };
        require(owner.encode()? == bytes)?;
        Ok(owner)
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
    fn owner_encoding() -> io::Result<()> {
        let row = Owner {
            volume: 1,
            id: 2,
            device: 3,
            inode: 4,
            seconds: 5,
            nanos: 6,
        };
        let mut raw = vec![0; 53];
        for (i, b) in [(0, 1), (16, 1), (24, 2), (32, 3), (40, 4), (48, 5), (52, 6)] {
            raw[i] = b;
        }
        let wire = seal(raw.clone());
        assert_eq!(row.encode()?, wire);
        assert_eq!(Owner::decode(&wire)?, row);
        for i in 0..wire.len() {
            assert!(Owner::decode(&wire[..i]).is_err());
            let mut bad = wire.clone();
            bad[i] ^= 1;
            assert!(Owner::decode(&bad).is_err());
        }
        raw[0] = 2;
        assert!(Owner::decode(&seal(raw)).is_err());
        assert!(Owner::decode(&[wire, vec![0]].concat()).is_err());
        assert!(Owner {
            nanos: 1_000_000_000,
            ..row
        }
        .encode()
        .is_err());
        Ok(())
    }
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
