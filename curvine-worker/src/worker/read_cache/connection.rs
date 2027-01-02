// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! One request at a time. The owner supplies an already accepted socket,
//! oversees connection tasks and drops them when the endpoint is retired.
use super::service::{PageReply, Service};
use curvine_io::DataSlice;
use curvine_model::read_cache::wire::Failure;
use curvine_proto::{
    DrcError, DrcReadPageRequest, DrcReadPageResponse, DrcStatRequest, DrcStatResponse, DrcTarget,
};
use curvine_rpc::{
    message::{Message, ResponseStatus},
    read_cache::{
        auth::{Peer, ServerAuth},
        frame::{self, Frame, PAGE, STAT},
    },
};
use prost::Message as _;
use std::{io, time::Duration};
use tokio::{
    net::TcpStream,
    time::{timeout_at, Instant},
};

fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}
fn error(e: Failure) -> DrcError {
    DrcError {
        code: Some(e as i32),
    }
}

fn deadline(t: &DrcTarget, limit: Instant) -> Instant {
    let ms = t.remaining_ms.unwrap_or_default().min(30000);
    limit.min(Instant::now() + Duration::from_millis(ms))
}

struct Response {
    message: Message,
    until: Instant,
    _page: Option<PageReply>,
}

impl Service {
    async fn dispatch(&self, peer: &Peer, m: &Message, limit: Instant) -> io::Result<Response> {
        let header = m.header_bytes().ok_or_else(invalid)?;
        let mut until = limit;
        let mut hold = None;
        let (payload, err) = match m.code() {
            STAT => {
                let request = DrcStatRequest::decode(header).map_err(|_| invalid())?;
                let t = request.target.as_ref().ok_or_else(invalid)?;
                let scope = request.scope.as_ref().ok_or_else(invalid)?;
                let end = deadline(t, limit);
                let mut response = DrcStatResponse::default();
                match self.handle_stat(peer, t, scope, end).await {
                    Ok(meta) => {
                        let (_, expires) = self.authorize(peer, t, scope).map_err(|_| invalid())?;
                        until = end.min(expires).min(meta.expires);
                        response.length = Some(meta.value.length);
                        response.modified_ms = meta.value.modified_ms;
                        response.valid_ms = Some(
                            meta.expires
                                .min(expires)
                                .saturating_duration_since(Instant::now())
                                .as_millis()
                                .min(u64::MAX as u128) as u64,
                        );
                        response.etag = meta.value.object.as_ref().map(|o| o.etag().to_owned());
                    }
                    Err(e) => response.error = Some(error(e)),
                }
                response.request = Some(request);
                (response.encode_to_vec(), response.error.is_some())
            }
            PAGE => {
                let request = DrcReadPageRequest::decode(header).map_err(|_| invalid())?;
                let t = request.target.as_ref().ok_or_else(invalid)?;
                let p = request.page.as_ref().ok_or_else(invalid)?;
                let end = deadline(t, limit);
                let mut response = DrcReadPageResponse::default();
                match self.handle_page(peer, t, p, end).await {
                    Ok(page) => {
                        #[cfg(feature = "drc-test-support")]
                        if self
                            .faults
                            .pause_dispatch
                            .swap(false, std::sync::atomic::Ordering::AcqRel)
                        {
                            self.faults.paused.notify_one();
                            timeout_at(end, self.faults.resume.notified()).await?;
                        }
                        let (_, expires) = self
                            .delivery(peer, &page.target, &page.scope)
                            .map_err(|_| invalid())?;
                        until = end.min(expires);
                        hold = Some(page);
                    }
                    Err(e) => response.error = Some(error(e)),
                }
                response.request = Some(request);
                (response.encode_to_vec(), response.error.is_some())
            }
            _ => return Err(invalid()),
        };
        let status = if err {
            ResponseStatus::Error
        } else {
            ResponseStatus::Success
        };
        let data = hold
            .as_ref()
            .map_or(DataSlice::Empty, |r| DataSlice::Bytes(r.data.clone()));
        Ok(Response {
            message: frame::message(m.code(), m.req_id(), status, &payload, data)?,
            until,
            _page: hold,
        })
    }

    pub async fn serve_connection(
        &self,
        socket: TcpStream,
        auth: &ServerAuth,
        io_limit: Duration,
    ) -> io::Result<()> {
        if !self.active() || auth.identity().peer != self.worker || io_limit.is_zero() {
            return Err(invalid());
        }
        let _connection = self.budget.connections.reserve(1).ok_or_else(invalid)?;
        let mut stop = self.stop.subscribe();
        tokio::select! {
            biased;
            _=stop.wait_for(|v|*v)=>Ok(()),
            result=self.exchange(socket,auth,io_limit)=>result,
        }
    }

    async fn exchange(
        &self,
        socket: TcpStream,
        auth: &ServerAuth,
        io_limit: Duration,
    ) -> io::Result<()> {
        let start = || Instant::now().checked_add(io_limit).ok_or_else(invalid);
        let mut frame = {
            let _handshake = self.budget.handshakes.reserve(1).ok_or_else(invalid)?;
            Frame::new(timeout_at(start()?, auth.accept(socket)).await??)
        };
        let peer = frame.peer().clone();
        let mut last = 0;
        while self.active() && frame.valid() {
            let expiry = frame.expires();
            let request = timeout_at(
                start()?.min(expiry),
                frame.receive(|p, _, n| {
                    if p.req_id <= last || p.status.1 != ResponseStatus::Undefined || n != 0 {
                        return Err(invalid());
                    }
                    Ok(())
                }),
            )
            .await??;
            last = request.req_id();
            let limit = start()?.min(expiry);
            let response = tokio::select! {
                biased;
                _=frame.disconnected()=>return Ok(()),
                result=timeout_at(limit,self.dispatch(&peer,&request,limit))=>result??,
            };
            if Instant::now() >= response.until {
                return Err(invalid());
            }
            #[cfg(feature = "drc-test-support")]
            if response._page.is_some() {
                use std::sync::atomic::Ordering;
                if self.faults.pause.swap(false, Ordering::AcqRel) {
                    self.faults.paused.notify_one();
                    timeout_at(response.until, self.faults.resume.notified()).await?;
                }
            }
            if let Some(page) = &response._page {
                self.delivery(&peer, &page.target, &page.scope)
                    .map_err(|_| invalid())?;
            } else if !self.active() {
                return Err(invalid());
            }
            if !frame.valid() || Instant::now() >= response.until {
                return Err(invalid());
            }
            #[cfg(feature = "drc-test-support")]
            if response._page.is_some() {
                if self
                    .faults
                    .cut
                    .swap(false, std::sync::atomic::Ordering::AcqRel)
                {
                    let n = curvine_rpc::message::PROTOCOL_USIZE
                        + response.message.header_len()
                        + response.message.data_len() / 2;
                    timeout_at(response.until, frame.send_prefix(&response.message, n)).await??;
                    return Ok(());
                }
            }
            timeout_at(response.until, frame.send(&response.message)).await??;
            if !response.message.is_success() {
                break;
            }
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "drc-test-support"))]
mod tests {
    use super::super::service::tests::{service, target};
    use super::*;
    use curvine_rpc::read_cache::{auth::ClientAuth, fixture::directory};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn wrong_view_returns_correlated_error_then_closes() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let worker = Peer::Worker {
            cluster: "c".into(),
            id: 1,
            session: 2,
            endpoint,
        };
        let (s, b) = service(worker.clone());
        let limit = Duration::from_secs(5);
        let mut certs = directory(
            vec![worker.clone(), Peer::Reader("r".into())],
            Instant::now() + limit,
        );
        let c =
            ClientAuth::new(certs.pop().unwrap(), "worker.invalid".try_into().unwrap()).unwrap();
        let a = ServerAuth::new(certs.pop().unwrap()).unwrap();
        let server = async {
            s.serve_connection(listener.accept().await.unwrap().0, &a, limit)
                .await
                .unwrap();
        };
        let client = async {
            let mut f = Frame::new(
                c.connect(TcpStream::connect(endpoint).await.unwrap(), &worker)
                    .await
                    .unwrap(),
            );
            let mut t = target();
            t.epoch = Some(7);
            let req = DrcStatRequest {
                target: Some(t),
                scope: b.scope("key"),
            };
            let msg = frame::message(
                STAT,
                3,
                ResponseStatus::Undefined,
                &req.encode_to_vec(),
                DataSlice::Empty,
            )
            .unwrap();
            f.send(&msg).await.unwrap();
            let m = f
                .receive(|p, _, n| {
                    assert_eq!(p.req_id, 3);
                    assert_eq!(p.status.1, ResponseStatus::Error);
                    assert_eq!(n, 0);
                    Ok(())
                })
                .await
                .unwrap();
            let r = DrcStatResponse::decode(m.header_bytes().unwrap()).unwrap();
            assert_eq!(r.request, Some(req));
            assert_eq!(r.error, Some(error(Failure::DrcStaleView)));
        };
        timeout_at(Instant::now() + limit, async {
            tokio::join!(server, client);
        })
        .await
        .unwrap();
        s.shutdown().await;
        assert!(s.budget().idle());
    }
}
