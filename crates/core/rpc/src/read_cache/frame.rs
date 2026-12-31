// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Single-flight transport over the authenticated stream. Any incomplete
//! operation poisons the connection, including cancellation during flush.
use super::auth::{Authenticated, Peer};
use crate::{
    handler::{FrameBuf, FrameSate},
    message::{Message, Protocol, RequestStatus, ResponseStatus, Status, PROTOCOL_USIZE},
    IOUtils,
};
use bytes::BytesMut;
use curvine_io::DataSlice;
use futures::FutureExt;
use std::io::{self, IoSlice};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    time::Instant,
};

pub const STAT: i8 = 1;
pub const PAGE: i8 = 2;
pub const MAX_HEADER: usize = 16 << 10;
const MAX_BODY: usize = 4 << 20;

fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}

fn check(p: &Protocol, head: usize, body: usize) -> io::Result<()> {
    if !matches!(p.code, STAT | PAGE)
        || p.req_id <= 0
        || p.seq_id != 0
        || p.status.0 != RequestStatus::Rpc
        || !(1..=MAX_HEADER).contains(&head)
        || body > MAX_BODY
        || (body > 0) != (p.code == PAGE && p.status.1 == ResponseStatus::Success)
    {
        return Err(invalid());
    }
    Ok(())
}

pub fn message(
    code: i8,
    id: i64,
    status: ResponseStatus,
    header: &[u8],
    data: DataSlice,
) -> io::Result<Message> {
    let p = Protocol {
        code,
        req_id: id,
        seq_id: 0,
        status: Status(RequestStatus::Rpc, status),
    };
    check(&p, header.len(), data.len())?;
    Ok(Message::new(p, Some(header.into()), data))
}

async fn write<W: AsyncWrite + Unpin>(w: &mut W, m: &Message) -> io::Result<()> {
    check(&m.protocol, m.header_len(), m.data_len())?;
    if !matches!(
        m.data,
        DataSlice::Empty | DataSlice::Bytes(_) | DataSlice::Buffer(_)
    ) {
        return Err(invalid());
    }
    let mut fixed = [0u8; PROTOCOL_USIZE];
    m.encode_protocol(&mut &mut fixed[..]);
    IOUtils::write_iov(
        w,
        [
            IoSlice::new(&fixed),
            IoSlice::new(m.header_bytes().ok_or_else(invalid)?),
            IoSlice::new(m.data.as_slice()),
        ],
    )
    .await
    .map_err(|e| e.into_raw())?;
    w.flush().await
}

async fn read<R: AsyncRead + Unpin>(
    r: &mut R,
    validate: impl FnOnce(&Protocol, &[u8], usize) -> io::Result<()>,
) -> io::Result<Message> {
    let mut buf = FrameBuf::new(PROTOCOL_USIZE);
    let mut partial = false;
    let mut prefix = [0u8; PROTOCOL_USIZE];
    r.read_exact(&mut prefix).await?;
    let FrameSate::Data(p, head, body) =
        IOUtils::read_head(&mut &prefix[..], &mut buf, &mut partial)
            .await
            .map_err(|_| invalid())?
    else {
        return Err(invalid());
    };
    // Unknown status nibbles decode to Undefined. Reject noncanonical bits.
    if prefix[9] != p.status.encode() as u8 {
        return Err(invalid());
    }
    let (head, body) = (head as usize, body as usize);
    check(&p, head, body)?;
    let mut header = BytesMut::zeroed(head);
    r.read_exact(&mut header).await?;
    validate(&p, &header, body)?;
    let data = if body == 0 {
        DataSlice::Empty
    } else {
        let mut bytes = BytesMut::zeroed(body);
        r.read_exact(&mut bytes).await?;
        DataSlice::Bytes(bytes.freeze())
    };
    let mut m = Message::new(p, Some(header), data);
    m.set_time();
    Ok(m)
}

pub struct Frame {
    channel: Authenticated,
    clean: bool,
}
impl Frame {
    pub fn new(channel: Authenticated) -> Self {
        Self {
            channel,
            clean: true,
        }
    }
    pub fn peer(&self) -> &Peer {
        self.channel.peer()
    }
    pub fn expires(&self) -> Instant {
        self.channel.expires()
    }
    pub fn valid(&self) -> bool {
        self.clean && Instant::now() < self.expires()
    }
    fn start(&mut self) -> io::Result<()> {
        if !self.valid() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        self.clean = false;
        Ok(())
    }
    pub async fn send(&mut self, m: &Message) -> io::Result<()> {
        self.start()?;
        write(&mut self.channel.stream, m).await?;
        self.clean = true;
        Ok(())
    }
    pub async fn receive(
        &mut self,
        validate: impl FnOnce(&Protocol, &[u8], usize) -> io::Result<()>,
    ) -> io::Result<Message> {
        self.start()?;
        let m = read(&mut self.channel.stream, validate).await?;
        self.clean = true;
        Ok(m)
    }

    /// No data is legal while a request is being serviced.
    pub async fn disconnected(&mut self) {
        let _ = self.channel.stream.read(&mut [0u8; 1]).await;
        self.clean = false;
    }
    pub fn idle(&mut self) -> bool {
        self.valid() && self.disconnected().now_or_never().is_none()
    }
}

#[cfg(feature = "drc-test-support")]
impl Frame {
    /// Send an intentionally incomplete response on an isolated test connection.
    pub async fn send_prefix(&mut self, m: &Message, count: usize) -> io::Result<()> {
        self.start()?;
        let mut encoded = BytesMut::new();
        m.encode(&mut encoded).map_err(|e| e.into_raw())?;
        if count >= encoded.len() {
            return Err(invalid());
        }
        self.channel.stream.write_all(&encoded[..count]).await?;
        self.channel.stream.flush().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    #[tokio::test]
    async fn fragmented_roundtrip_and_truncated_frames() {
        let msg = message(
            PAGE,
            5,
            ResponseStatus::Success,
            b"tag",
            DataSlice::Bytes(Bytes::from_static(b"data")),
        )
        .unwrap();
        let (mut tx, mut rx) = tokio::io::duplex(2);
        let (sent, received) = tokio::join!(
            write(&mut tx, &msg),
            read(&mut rx, |p, h, n| {
                assert_eq!((p.req_id, h, n), (5, b"tag".as_slice(), 4));
                Ok(())
            })
        );
        sent.unwrap();
        assert_eq!(received.unwrap().data.as_slice(), b"data");
        let mut bytes = BytesMut::new();
        msg.encode(&mut bytes).unwrap();
        for cut in [1, PROTOCOL_USIZE + 1, bytes.len() - 1] {
            assert!(read(&mut &bytes[..cut], |_, _, _| Ok(())).await.is_err());
        }
        // No body present: invalid metadata must fail before attempting the body.
        assert!(
            matches!(read(&mut &bytes[..bytes.len()-4],|_,_,_|Err(invalid())).await,Err(e) if e.kind()==io::ErrorKind::InvalidData)
        );
    }

    #[tokio::test]
    async fn bounded_before_allocation() {
        let m = message(
            STAT,
            1,
            ResponseStatus::Undefined,
            &vec![1; MAX_HEADER],
            DataSlice::Empty,
        )
        .unwrap();
        assert!(check(&m.protocol, MAX_HEADER + 1, 0).is_err());
        assert!(check(&m.protocol, 1, 1).is_err());
        let p = Protocol {
            code: PAGE,
            status: Status(RequestStatus::Rpc, ResponseStatus::Success),
            ..m.protocol
        };
        assert!(check(&p, 1, MAX_BODY).is_ok());
        assert!(check(&p, 1, MAX_BODY + 1).is_err());
        let mut bytes = BytesMut::new();
        m.encode(&mut bytes).unwrap();
        bytes[..4].copy_from_slice(&i32::MAX.to_be_bytes());
        assert!(read(&mut &bytes[..PROTOCOL_USIZE], |_, _, _| panic!())
            .await
            .is_err());
    }
}
