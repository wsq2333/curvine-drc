// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Deterministic placement over an authenticated, fixed membership snapshot.
//! The endpoint and session are checked separately, never used as hash input.
use super::RouteKey;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::net::SocketAddr;

const POINTS_PER_UNIT: u32 = 256;
const MAX_UNITS: u32 = 4096;

#[derive(Clone, Deserialize, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub id: u32,
    pub endpoint: SocketAddr,
    pub session: u64,
    pub weight: u32,
    pub ready: bool,
    pub protocol: u16,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub cluster: String,
    pub epoch: u64,
    pub members: Vec<Member>,
}

pub struct Ring {
    cluster: String,
    epoch: u64,
    members: Vec<Member>,
    // Sorted by coordinate, then index in stable ID order, then ordinal.
    points: Vec<(u64, usize, u32)>,
}

fn coordinate(fields: &[&[u8]]) -> u64 {
    let mut hash = Sha256::new();
    for field in fields {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field);
    }
    u64::from_be_bytes(hash.finalize()[..8].try_into().unwrap())
}

impl Ring {
    pub fn new(snapshot: Snapshot) -> Option<Self> {
        let Snapshot {
            cluster,
            epoch,
            mut members,
        } = snapshot;
        if cluster.trim().is_empty() || epoch == 0 || members.len() > MAX_UNITS as usize {
            return None;
        }
        members.sort_unstable_by_key(|m| m.id);
        let mut endpoints = HashSet::new();
        let mut last = 0;
        let mut units = 0u32;
        for m in &members {
            if m.id <= last
                || m.session == 0
                || m.weight == 0
                || m.endpoint.port() == 0
                || m.endpoint.ip().is_unspecified()
                || !endpoints.insert(m.endpoint)
            {
                return None;
            }
            last = m.id;
            units = units.checked_add(m.weight)?;
            if units > MAX_UNITS {
                return None;
            }
        }
        members.retain(|m| m.ready && m.protocol == 1);
        // A newer empty view must retire the last peer, not preserve a stale route.
        let mut points = Vec::new();
        for (index, m) in members.iter().enumerate() {
            for ordinal in 0..m.weight * POINTS_PER_UNIT {
                let pos = coordinate(&[b"worker", &m.id.to_be_bytes(), &ordinal.to_be_bytes()]);
                points.push((pos, index, ordinal));
            }
        }
        points.sort_unstable();
        Some(Self {
            cluster,
            epoch,
            members,
            points,
        })
    }

    /// Validate first. A rejected refresh leaves the serving view unchanged.
    pub fn replace(&mut self, next: Snapshot) -> bool {
        if next.cluster != self.cluster || next.epoch <= self.epoch {
            return false;
        }
        let Some(next) = Self::new(next) else {
            return false;
        };
        *self = next;
        true
    }

    /// Recheck a previously selected peer before reusing a connection.
    /// This does not replace authentication of the peer or the reader.
    pub fn is_current(&self, cluster: &str, epoch: u64, peer: &Member) -> bool {
        self.cluster == cluster
            && self.epoch == epoch
            && self
                .members
                .binary_search_by_key(&peer.id, |m| m.id)
                .is_ok_and(|i| self.members[i] == *peer)
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn select(&self, route: &RouteKey) -> Option<(&Member, Option<&Member>)> {
        if self.cluster != route.cluster || self.points.is_empty() {
            return None;
        }
        Some(self.lookup(coordinate(&[
            b"file",
            route.cluster.as_bytes(),
            &route.mount.to_be_bytes(),
            route.domain.as_bytes(),
            route.relative.as_bytes(),
        ])))
    }

    fn lookup(&self, point: u64) -> (&Member, Option<&Member>) {
        let i = self.points.partition_point(|p| p.0 < point) % self.points.len();
        let primary = self.points[i].1;
        let alternate = if self.members.len() == 1 {
            None
        } else {
            self.points[i..]
                .iter()
                .chain(&self.points[..i])
                .find(|p| p.1 != primary)
                .map(|p| &self.members[p.1])
        };
        (&self.members[primary], alternate)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn snapshot(weights: &[u32]) -> Snapshot {
        Snapshot {
            cluster: "c".into(),
            epoch: 1,
            members: weights
                .iter()
                .enumerate()
                .map(|(i, &weight)| Member {
                    id: i as u32 + 1,
                    endpoint: ([127, 0, 0, 1], 9000 + i as u16).into(),
                    session: 1,
                    weight,
                    ready: true,
                    protocol: 1,
                })
                .collect(),
        }
    }

    #[test]
    fn snapshot_identity_and_collision_order() {
        assert_eq!(
            coordinate(&[b"worker", &1u32.to_be_bytes(), &0u32.to_be_bytes()]),
            0xaf107775ddd5ed51
        );
        assert_ne!(coordinate(&[b"a", b"bc"]), coordinate(&[b"ab", b"c"]));
        for weights in [&[0][..], &[MAX_UNITS, 1], &[u32::MAX]] {
            assert!(Ring::new(snapshot(weights)).is_none());
        }
        let mut view = snapshot(&[1, 1, 1, 1]);
        view.members[0].ready = false;
        view.members[1].protocol = 2;
        let mut ring = Ring::new(view).unwrap();
        let mut next = snapshot(&[1, 1, 1, 1]);
        assert!(!ring.replace(snapshot(&[1])));
        next.epoch = 2;
        next.members[0].ready = false;
        next.members[1].protocol = 2;
        next.members[2].session = 9;
        next.members.reverse();
        let original = ring.points.clone();
        let old = ring.members[0].clone();
        assert!(ring.is_current("c", 1, &old));
        assert!(ring.replace(next));
        assert!(!ring.is_current("c", 1, &old));
        assert!(!ring.is_current("c", 2, &old));
        assert!(ring.is_current("c", 2, &ring.members[0]));
        assert_eq!(ring.points, original);
        ring.points = vec![(7, 0, 0), (7, 0, 1), (7, 1, 0)];
        let (first, backup) = ring.lookup(7);
        assert_eq!((first.id, first.session, backup.unwrap().id), (3, 9, 4));
        assert_eq!(ring.lookup(8).0.id, 3);
        assert!(Ring::new(snapshot(&[1])).unwrap().lookup(1).1.is_none());
        assert!(ring
            .select(&RouteKey::new("other", 1, "x", "k").unwrap())
            .is_none());
        let mut empty = snapshot(&[]);
        empty.epoch = 3;
        assert!(ring.replace(empty));
        assert!(ring
            .select(&RouteKey::new("c", 1, "x", "k").unwrap())
            .is_none());
    }

    #[test]
    fn duplicate_members_and_removal() {
        let mut bad = snapshot(&[1, 1]);
        bad.members[1].endpoint = bad.members[0].endpoint;
        assert!(Ring::new(bad).is_none());
        let mut bad = snapshot(&[1, 1]);
        bad.members[1].id = 1;
        assert!(Ring::new(bad).is_none());
        let before = Ring::new(snapshot(&[1, 1, 1, 1])).unwrap();
        let after = Ring::new(snapshot(&[1, 1, 1])).unwrap();
        for i in 0..4096 {
            let key = RouteKey::new("c", 1, "domain", &i.to_string()).unwrap();
            let (primary, backup) = before.select(&key).unwrap();
            let expected = if primary.id == 4 {
                backup.unwrap()
            } else {
                primary
            };
            assert_eq!(after.select(&key).unwrap().0, expected);
        }
    }

    #[test]
    #[ignore = "million-key offline placement measurement"]
    fn million_keys() {
        let equal = Ring::new(snapshot(&[1, 1, 1, 1])).unwrap();
        let weighted = Ring::new(snapshot(&[4, 2, 1])).unwrap();
        let more = Ring::new(snapshot(&[1, 1, 1, 1, 1])).unwrap();
        let mut counts = [[0u32; 4]; 2];
        let mut moved = 0;
        for i in 0..1_000_000 {
            let key = RouteKey::new("c", 1, "domain", &format!("set/{i}")).unwrap();
            let first = equal.select(&key).unwrap().0.id;
            let second = more.select(&key).unwrap().0.id;
            if first != second {
                assert_eq!(second, 5);
                moved += 1;
            }
            counts[0][first as usize - 1] += 1;
            counts[1][weighted.select(&key).unwrap().0.id as usize - 1] += 1;
        }
        println!("equal/weighted {counts:?}, moved={moved}");
        for (row, weights) in counts.iter().zip([&[1, 1, 1, 1][..], &[4, 2, 1]]) {
            for (count, w) in row.iter().zip(weights) {
                let expected = 1_000_000.0 * f64::from(*w) / f64::from(weights.iter().sum::<i32>());
                assert!((f64::from(*count) / expected - 1.0).abs() <= 0.1);
            }
        }
    }
}
