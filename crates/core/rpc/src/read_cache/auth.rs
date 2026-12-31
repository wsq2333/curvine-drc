// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Explicit mutual authentication for the isolated read-only endpoint.
//! The trusted directory binds a distinct leaf to each role/session.
use std::{io, net::SocketAddr, sync::Arc};
use tokio::{net::TcpStream, time::Instant};
use tokio_rustls::{
    rustls::{
        self,
        pki_types::{CertificateDer, PrivateKeyDer, ServerName},
        RootCertStore,
    },
    TlsAcceptor, TlsConnector, TlsStream,
};

const ALPN: &[u8] = b"curvine-drc/1";

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum Peer {
    Worker {
        cluster: String,
        id: u32,
        session: u64,
        endpoint: SocketAddr,
    },
    Reader(String),
}

#[derive(Clone)]
pub struct Identity {
    pub peer: Peer,
    pub leaf: CertificateDer<'static>,
    /// The provisioning authority caps this at the certificate expiry.
    pub expires: Instant,
}

pub struct Credentials {
    pub own_identity: Identity,
    pub key: PrivateKeyDer<'static>,
    pub roots: RootCertStore,
    pub peers: Vec<Identity>,
}

pub struct ClientAuth {
    connector: TlsConnector,
    name: ServerName<'static>,
    own_identity: Identity,
    peers: Vec<Identity>,
}

pub struct ServerAuth {
    acceptor: TlsAcceptor,
    own_identity: Identity,
    peers: Vec<Identity>,
}

pub struct Authenticated {
    pub(super) stream: TlsStream<TcpStream>,
    peer: Peer,
    expires: Instant,
}

fn denied() -> io::Error {
    io::ErrorKind::PermissionDenied.into()
}

impl Authenticated {
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.stream.get_ref().0.local_addr()
    }
    pub fn peer(&self) -> &Peer {
        &self.peer
    }
    pub fn expires(&self) -> Instant {
        self.expires
    }
    fn verify(
        stream: TlsStream<TcpStream>,
        own_identity: &Identity,
        peers: &[Identity],
    ) -> io::Result<Self> {
        let (_, state) = stream.get_ref();
        if state.alpn_protocol() != Some(ALPN) {
            return Err(denied());
        }
        let leaf = state
            .peer_certificates()
            .and_then(|c| c.first())
            .ok_or_else(denied)?;
        let mut matches = peers.iter().filter(|entry| entry.leaf == *leaf);
        let identity = matches.next().ok_or_else(denied)?;
        let expires = own_identity.expires.min(identity.expires);
        if matches.next().is_some() || leaf == &own_identity.leaf || expires <= Instant::now() {
            return Err(denied());
        }
        Ok(Self {
            stream,
            peer: identity.peer.clone(),
            expires,
        })
    }
}

impl ClientAuth {
    pub fn new(c: Credentials, name: ServerName<'static>) -> io::Result<Self> {
        if !matches!(&c.own_identity.peer,Peer::Reader(id) if !id.is_empty()) {
            return Err(denied());
        }
        let mut cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|_| denied())?
        .with_root_certificates(c.roots)
        .with_client_auth_cert(vec![c.own_identity.leaf.clone()], c.key)
        .map_err(|_| denied())?;
        cfg.alpn_protocols = vec![ALPN.to_vec()];
        cfg.resumption = rustls::client::Resumption::disabled();
        cfg.enable_early_data = false;
        Ok(Self {
            connector: TlsConnector::from(Arc::new(cfg)),
            name,
            own_identity: c.own_identity,
            peers: c.peers,
        })
    }
    pub fn identity(&self) -> &Identity {
        &self.own_identity
    }
    pub async fn connect(&self, io: TcpStream, expected: &Peer) -> io::Result<Authenticated> {
        let Peer::Worker { endpoint, .. } = expected else {
            return Err(denied());
        };
        if io.peer_addr()? != *endpoint {
            return Err(denied());
        }
        let tls = self
            .connector
            .connect(self.name.clone(), io)
            .await
            .map_err(|_| denied())?;
        let channel = Authenticated::verify(tls.into(), &self.own_identity, &self.peers)?;
        if channel.peer() != expected {
            return Err(denied());
        }
        Ok(channel)
    }
}

impl ServerAuth {
    pub fn new(c: Credentials) -> io::Result<Self> {
        if !matches!(&c.own_identity.peer,Peer::Worker{cluster,id,session,..} if !cluster.is_empty() && *id!=0 && *session!=0)
        {
            return Err(denied());
        }
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(c.roots),
            provider.clone(),
        )
        .build()
        .map_err(|_| denied())?;
        let mut cfg = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|_| denied())?
            .with_client_cert_verifier(verifier)
            .with_single_cert(vec![c.own_identity.leaf.clone()], c.key)
            .map_err(|_| denied())?;
        cfg.alpn_protocols = vec![ALPN.to_vec()];
        cfg.send_tls13_tickets = 0;
        cfg.max_early_data_size = 0;
        cfg.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
        Ok(Self {
            acceptor: TlsAcceptor::from(Arc::new(cfg)),
            own_identity: c.own_identity,
            peers: c.peers,
        })
    }
    pub fn identity(&self) -> &Identity {
        &self.own_identity
    }
    pub async fn accept(&self, io: TcpStream) -> io::Result<Authenticated> {
        let Peer::Worker { endpoint, .. } = &self.own_identity.peer else {
            return Err(denied());
        };
        if io.local_addr()? != *endpoint {
            return Err(denied());
        }
        let tls = self.acceptor.accept(io).await.map_err(|_| denied())?;
        let channel = Authenticated::verify(tls.into(), &self.own_identity, &self.peers)?;
        if !matches!(channel.peer(),Peer::Reader(id) if !id.is_empty()) {
            return Err(denied());
        }
        Ok(channel)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::read_cache::fixture::directory;
    use tokio::{io::AsyncWriteExt, net::TcpListener, time::Duration};

    #[tokio::test]
    async fn scoped_tls_rejects_rebound_peer_expiry_and_plaintext() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let worker = Peer::Worker {
            cluster: "c".into(),
            id: 1,
            session: 1,
            endpoint,
        };
        let reader = Peer::Reader("r".into());
        let mut certs = directory(
            vec![worker.clone(), reader.clone()],
            Instant::now() + Duration::from_secs(60),
        );
        let client =
            ClientAuth::new(certs.pop().unwrap(), "worker.invalid".try_into().unwrap()).unwrap();
        let server = ServerAuth::new(certs.pop().unwrap()).unwrap();
        for expected in [
            worker.clone(),
            Peer::Worker {
                cluster: "c".into(),
                id: 1,
                session: 2,
                endpoint,
            },
            Peer::Worker {
                cluster: "other".into(),
                id: 1,
                session: 1,
                endpoint,
            },
        ] {
            let (a, b) = tokio::join!(
                async { server.accept(listener.accept().await.unwrap().0).await },
                async {
                    client
                        .connect(TcpStream::connect(endpoint).await.unwrap(), &expected)
                        .await
                }
            );
            assert_eq!(b.is_ok(), expected == worker);
            if expected == worker {
                assert_eq!(a.unwrap().peer(), &reader);
            }
        }
        let mut raw = TcpStream::connect(endpoint).await.unwrap();
        raw.write_all(b"legacy").await.unwrap();
        raw.shutdown().await.unwrap();
        assert!(server
            .accept(listener.accept().await.unwrap().0)
            .await
            .is_err());
        let mut expired = directory(vec![worker.clone(), reader], Instant::now());
        let c =
            ClientAuth::new(expired.pop().unwrap(), "worker.invalid".try_into().unwrap()).unwrap();
        let s = ServerAuth::new(expired.pop().unwrap()).unwrap();
        let (a, b) = tokio::join!(
            async { s.accept(listener.accept().await.unwrap().0).await },
            async {
                c.connect(TcpStream::connect(endpoint).await.unwrap(), &worker)
                    .await
            }
        );
        assert!(a.is_err() && b.is_err());
    }
}
