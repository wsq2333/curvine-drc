// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Internal page reader. No registration with UnifiedFileSystem or FUSE.
use super::direct::DirectGrant;
use bytes::Bytes;
use curvine_client_core::read_cache::{
    route::{AttemptBudget, Decision, Router},
    transport::{Answer, Request},
};
use curvine_io::DataSlice;
use curvine_model::read_cache::wire::Failure::{self, *};
use curvine_proto::DrcObject;
use std::sync::Arc;
use tokio::time::Instant;

pub enum Open {
    Eof,
    Bypass,
    Opened(Box<PageReader>),
}

struct Cursor {
    pos: u64,
    length: u64,
    tail: Bytes,
    terminal: Option<Failure>,
}

impl Cursor {
    fn new(length: u64) -> Self {
        Self {
            pos: 0,
            length,
            tail: Bytes::new(),
            terminal: None,
        }
    }
    fn check(&self) -> Result<(), Failure> {
        self.terminal.map_or(Ok(()), Err)
    }
    fn fail(&mut self, e: Failure) -> Failure {
        self.tail = Bytes::new();
        self.terminal = Some(e);
        e
    }
    fn seek(&mut self, pos: i64) -> Result<(), Failure> {
        self.check()?;
        if pos < 0 || pos as u64 > self.length {
            return Err(DrcInvalid);
        }
        self.pos = pos as u64;
        self.tail = Bytes::new();
        Ok(())
    }
    fn install(&mut self, range: std::ops::Range<u64>, bytes: Bytes) -> Result<(), Failure> {
        if !range.contains(&self.pos)
            || range.end > self.length
            || range.end - range.start != bytes.len() as u64
        {
            return Err(self.fail(DrcInvalid));
        }
        self.tail = bytes.slice((self.pos - range.start) as usize..);
        Ok(())
    }
    fn deliver(&mut self, max: usize) -> Result<DataSlice, Failure> {
        self.check()?;
        let n = self.tail.len().min(max);
        if n == 0 {
            return Ok(DataSlice::Empty);
        }
        self.pos += n as u64;
        let bytes = self.tail.split_to(n);
        if self.tail.is_empty() {
            self.tail = Bytes::new();
        }
        Ok(DataSlice::Bytes(bytes))
    }
}

pub struct PageReader {
    router: Arc<Router>,
    object: DrcObject,
    cursor: Cursor,
    attempts: Option<AttemptBudget>,
    direct: Option<Arc<DirectGrant>>,
    direct_tail: bool,
}

impl PageReader {
    pub async fn open_pinned(
        router: Arc<Router>,
        relative: &str,
        conditional: bool,
        deadline: Instant,
    ) -> Result<Open, Failure> {
        Self::open_with_grant(router, relative, conditional, deadline, None).await
    }

    pub async fn open_with_grant(
        router: Arc<Router>,
        relative: &str,
        conditional: bool,
        deadline: Instant,
        direct: Option<Arc<DirectGrant>>,
    ) -> Result<Open, Failure> {
        if !conditional {
            return Ok(Open::Bypass);
        }
        let b = router.pool.binding();
        let scope = b.scope(relative).ok_or(DrcDenied)?;
        let mut attempts = AttemptBudget::new(deadline);
        let answer = match router.request(Request::Stat(&scope), &mut attempts).await? {
            Decision::Reply(answer) => answer,
            Decision::Direct => {
                direct
                    .as_ref()
                    .ok_or(DrcOriginUnavailable)?
                    .stat(&router.pool, &scope, deadline)
                    .await?
            }
        };
        let Answer::Stat {
            length,
            etag,
            expires,
            ..
        } = answer
        else {
            return Err(DrcInvalid);
        };
        if !router.pool.active() {
            return Err(DrcDenied);
        }
        if Instant::now() >= deadline.min(expires) {
            return Err(DrcDeadline);
        }
        if length == 0 {
            return Ok(Open::Eof);
        }
        if length > b.block_size {
            return Ok(Open::Bypass);
        }
        let object = DrcObject {
            scope: Some(scope),
            length: Some(length),
            etag,
        };
        b.page(&object, 0).ok_or(DrcInvalid)?;
        Ok(Open::Opened(Box::new(Self {
            router,
            object,
            cursor: Cursor::new(length),
            attempts: None,
            direct,
            direct_tail: false,
        })))
    }

    pub fn position(&self) -> u64 {
        self.cursor.pos
    }
    pub fn seek(&mut self, pos: i64) -> Result<(), Failure> {
        self.cursor.seek(pos)?;
        self.direct_tail = false;
        self.attempts = None;
        Ok(())
    }
    pub fn complete(&mut self) {
        self.cursor.fail(DrcCancelled);
        self.attempts = None;
    }

    fn check(&mut self, deadline: Instant) -> Result<(), Failure> {
        self.cursor.check()?;
        if self.direct_tail
            && !self.cursor.tail.is_empty()
            && !self
                .direct
                .as_ref()
                .is_some_and(|grant| grant.check(&self.router.pool).is_ok())
        {
            return Err(self.cursor.fail(DrcDenied));
        }
        if !self.router.pool.active() {
            return Err(self.cursor.fail(DrcDenied));
        }
        if Instant::now() >= deadline {
            return Err(DrcDeadline);
        }
        Ok(())
    }

    async fn fetch(&mut self, deadline: Instant) -> Result<(), Failure> {
        let binding = self.router.pool.binding();
        let number = self.cursor.pos / u64::from(binding.page_size);
        let page = binding.page(&self.object, number).ok_or(DrcInvalid)?;
        let range = binding.range(&page).ok_or(DrcInvalid)?;
        if self
            .attempts
            .as_ref()
            .is_none_or(|a| a.deadline() != deadline)
        {
            self.attempts = Some(AttemptBudget::new(deadline));
        }
        let budget = self.attempts.as_mut().ok_or(DrcInvalid)?;
        let bytes = match self.router.request(Request::Page(&page), budget).await? {
            Decision::Reply(Answer::Page(bytes)) => {
                self.direct_tail = false;
                bytes
            }
            Decision::Reply(_) => return Err(DrcInvalid),
            Decision::Direct => {
                let grant = self.direct.as_ref().ok_or(DrcOriginUnavailable)?;
                let bytes = grant.page(&self.router.pool, &page, deadline).await?;
                self.direct_tail = true;
                bytes
            }
        };
        self.cursor.install(range, bytes)
    }

    /// Pass one deadline to every slice of a logical read. No prefetch advances pos.
    pub async fn read(&mut self, max: usize, deadline: Instant) -> Result<DataSlice, Failure> {
        self.check(deadline)?;
        if max == 0 || self.cursor.pos == self.cursor.length {
            return Ok(DataSlice::Empty);
        }
        if self.cursor.tail.is_empty() {
            if let Err(e) = self.fetch(deadline).await {
                if matches!(e, DrcDenied | DrcInvalid | DrcChanged | DrcNotFound) {
                    self.cursor.fail(e);
                }
                return Err(e);
            }
        }
        self.check(deadline)?;
        self.cursor.deliver(max)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_delivered_bytes_advance_position() {
        let mut c = Cursor::new(6);
        assert!(c.seek(-1).is_err() && c.seek(7).is_err());
        c.seek(3).unwrap();
        c.install(0..4, Bytes::from_static(b"abcd")).unwrap();
        assert!(c.deliver(0).unwrap().is_empty());
        assert_eq!(c.pos, 3);
        assert_eq!(c.deliver(2).unwrap().as_slice(), b"d");
        assert_eq!(c.pos, 4);
        c.install(4..6, Bytes::from_static(b"ef")).unwrap();
        assert_eq!(c.deliver(1).unwrap().as_slice(), b"e");
        c.seek(0).unwrap();
        assert!(c.tail.is_empty());
        c.seek(6).unwrap();
        assert!(c.deliver(9).unwrap().is_empty());
        c.seek(4).unwrap();
        assert_eq!(c.install(4..6, Bytes::from_static(b"e")), Err(DrcInvalid));
        assert!(c.deliver(1).is_err());
        assert_eq!(c.pos, 4);
    }
}
