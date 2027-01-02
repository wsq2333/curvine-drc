// Copyright 2027 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Canonical local representation. Never send this key over the wire.
use super::{ObjectKey, PageKey, RouteKey};

fn field(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u32).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}
fn number<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
    input.split_off(..N)?.try_into().ok()
}

fn take<'a>(input: &mut &'a [u8], max: usize) -> Option<&'a str> {
    let n = u32::from_be_bytes(number(input)?) as usize;
    if n > max {
        return None;
    }
    std::str::from_utf8(input.split_off(..n)?).ok()
}

impl PageKey {
    pub const MAX_LOCAL_KEY: usize = 8192;
    pub fn encode_local_v1(&self) -> Option<Vec<u8>> {
        let obj = &self.object;
        let r = &obj.route;
        if self.format != 1
            || !matches!(self.size, 1048576 | 4194304)
            || r.relative.len() > 4096
            || r.cluster.len() > 256
            || r.domain.len() > 256
            || obj.mapping.len() != 32
            || !obj
                .mapping
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        {
            return None;
        }
        let mut b = vec![1];
        field(&mut b, &r.cluster);
        b.extend_from_slice(&r.mount.to_be_bytes());
        field(&mut b, &r.domain);
        field(&mut b, &r.relative);
        b.extend_from_slice(&obj.generation.to_be_bytes());
        field(&mut b, &obj.mapping);
        field(&mut b, &obj.etag);
        b.extend_from_slice(&obj.length.to_be_bytes());
        b.extend_from_slice(&self.format.to_be_bytes());
        b.extend_from_slice(&self.size.to_be_bytes());
        b.extend_from_slice(&self.number.to_be_bytes());
        (b.len() <= Self::MAX_LOCAL_KEY).then_some(b)
    }

    pub fn decode_local_v1(encoded: &[u8]) -> Option<Self> {
        if encoded.len() > Self::MAX_LOCAL_KEY {
            return None;
        }
        let mut i = encoded.strip_prefix(&[1])?;
        let cluster = take(&mut i, 256)?;
        let mount = u32::from_be_bytes(number(&mut i)?);
        let domain = take(&mut i, 256)?;
        let path = take(&mut i, 4096)?;
        let route = RouteKey::new(cluster, mount, domain, path)?;
        let generation = u64::from_be_bytes(number(&mut i)?);
        let mapping = take(&mut i, 32)?;
        let etag = take(&mut i, 1024)?;
        let len = u64::from_be_bytes(number(&mut i)?);
        let obj = ObjectKey::new(route, generation, mapping, etag, len)?;
        let format = u16::from_be_bytes(number(&mut i)?);
        let size = u32::from_be_bytes(number(&mut i)?);
        let number = u64::from_be_bytes(number(&mut i)?);
        let page = obj.page(size, number)?;
        (format == page.format && i.is_empty() && page.encode_local_v1()? == encoded)
            .then_some(page)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn key(domain: &str) -> PageKey {
        ObjectKey::new(
            RouteKey::new("c", 7, domain, "p").unwrap(),
            2,
            &"a".repeat(32),
            "\"v\"",
            1048577,
        )
        .unwrap()
        .page(1048576, 1)
        .unwrap()
    }
    #[test]
    fn local_key_golden() {
        let k = key("d");
        let b = k.encode_local_v1().unwrap();
        let mut expected = vec![
            1, 0, 0, 0, 1, b'c', 0, 0, 0, 7, 0, 0, 0, 1, b'd', 0, 0, 0, 1, b'p', 0, 0, 0, 0, 0, 0,
            0, 2, 0, 0, 0, 32,
        ];
        expected.extend([b'a'; 32]);
        expected.extend([
            0, 0, 0, 3, 34, 118, 34, 0, 0, 0, 0, 0, 16, 0, 1, 0, 1, 0, 16, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 1,
        ]);
        assert_eq!(b, expected);
        assert!(PageKey::decode_local_v1(&b) == Some(k.clone()));
        assert_eq!(k.range(), 1048576..1048577);
        assert_ne!(b, key("other").encode_local_v1().unwrap());
    }
    #[test]
    fn local_key_rejects_malformed_records() {
        let mut b = key("d").encode_local_v1().unwrap();
        for i in 0..b.len() {
            assert!(PageKey::decode_local_v1(&b[..i]).is_none());
        }
        let mut other_generation = b.clone();
        other_generation[20] = 255;
        assert!(PageKey::decode_local_v1(&other_generation).unwrap() != key("d"));
        for pos in [0, 1, 19, 33, b.len() - 13, b.len() - 1] {
            let mut corrupt = b.clone();
            corrupt[pos] = 255;
            assert!(PageKey::decode_local_v1(&corrupt).is_none());
        }
        b.push(0);
        assert!(PageKey::decode_local_v1(&b).is_none());
    }
}
