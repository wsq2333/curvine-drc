// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Loopback only, ephemeral credentials, no Master or storage dependencies.
use curvine_client_core::read_cache::{
    pool::{Limits as ClientLimits, Pool},
    route::{Router, ViewProvider},
};
use curvine_model::read_cache::{
    ring::{Member, Snapshot},
    wire::{Binding, Failure},
};
use curvine_rpc::read_cache::{
    auth::{ClientAuth, Peer, ServerAuth},
    fixture::directory,
};
use curvine_ufs_opendal::read_cache::test_support::Origin;
use curvine_unified_fs::read_cache::reader::{Open, PageReader};
use curvine_worker::read_cache::{
    budget::{Budget, Limits},
    service::{Grant, Mount, Service},
};
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::oneshot,
    task::{JoinHandle, JoinSet},
    time::Instant,
};

struct NoRefresh;
impl ViewProvider for NoRefresh {
    fn refresh(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<(Snapshot, Instant), Failure>> + Send + '_>> {
        Box::pin(async { panic!("unexpected refresh") })
    }
}

pub fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(15)
}

pub struct Node {
    pub svc: Arc<Service>,
    exit: oneshot::Sender<()>,
    server: JoinHandle<()>,
}

impl Node {
    pub async fn close(self) {
        let _ = self.exit.send(());
        self.server.await.unwrap();
        self.svc.shutdown().await;
        assert!(self.svc.budget().idle());
    }
}

pub struct Rig {
    pub origin: Origin,
    pub nodes: Vec<Node>,
    pub binding: Binding,
    pub router: Arc<Router>,
}

impl Rig {
    pub async fn new(count: u32) -> Self {
        let origin = Origin::start().await;
        let binding = origin.source.mount().binding("fixture", 4 << 20).unwrap();
        let until = Instant::now() + Duration::from_secs(90);
        let mut listeners = vec![];
        let mut peers = vec![];
        let mut members = vec![];
        for id in 1..=count {
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let endpoint = listener.local_addr().unwrap();
            listeners.push(listener);
            peers.push(Peer::Worker {
                cluster: binding.cluster.clone(),
                id,
                session: 1,
                endpoint,
            });
            members.push(Member {
                id,
                session: 1,
                weight: 1,
                ready: true,
                protocol: 1,
                endpoint,
            });
        }
        peers.push(Peer::Reader("reader".into()));
        let mut identities = directory(peers, until);
        let client = ClientAuth::new(
            identities.pop().unwrap(),
            "worker.invalid".try_into().unwrap(),
        )
        .unwrap();
        let mut nodes = vec![];
        for (listener, credentials) in listeners.into_iter().zip(identities) {
            let auth = Arc::new(ServerAuth::new(credentials).unwrap());
            let budget = Arc::new(Budget::new(Limits {
                connections: 64,
                handshakes: 64,
                tasks: 128,
                waiters: 128,
                per_key: 64,
                heads: 1,
                gets: 1,
                bytes: 8 << 20,
            }));
            let mount = Mount {
                source: origin.source.clone(),
                binding: binding.clone(),
                grants: vec![Grant {
                    subject: "reader".into(),
                    expires: until,
                }],
            };
            let svc = Arc::new(
                Service::new(
                    auth.identity().peer.clone(),
                    1,
                    vec![mount],
                    budget,
                    Duration::from_secs(60),
                    Duration::from_secs(12),
                )
                .unwrap(),
            );
            let (exit, mut stop) = oneshot::channel();
            let owner = svc.clone();
            let server = tokio::spawn(async move {
                let mut tasks = JoinSet::new();
                loop {
                    tokio::select! {
                        _=&mut stop=>break,
                        result=tasks.join_next(),if !tasks.is_empty()=>{result.unwrap().unwrap();}
                        socket=listener.accept(),if tasks.len()<64=>{
                            let (io,_)=socket.unwrap();
                            let (auth,s)=(auth.clone(),owner.clone());
                            tasks.spawn(async move{let _=s.serve_connection(io,&auth,Duration::from_secs(15)).await;});
                        }
                    }
                }
                owner.shutdown().await;
                while let Some(done) = tasks.join_next().await {
                    done.unwrap();
                }
            });
            nodes.push(Node { svc, exit, server });
        }
        let snap = Snapshot {
            cluster: binding.cluster.clone(),
            epoch: 1,
            members,
        };
        let limits = ClientLimits {
            connections: 64,
            idle: 48,
            idle_time: Duration::from_secs(10),
            bytes: 192 << 20,
        };
        let pool = Pool::new(binding.clone(), client, until, snap, until, limits).unwrap();
        let router =
            Arc::new(Router::new(pool, Arc::new(NoRefresh), Duration::from_secs(10)).unwrap());
        Self {
            origin,
            nodes,
            binding,
            router,
        }
    }
    pub async fn open(&self, name: &str) -> Box<PageReader> {
        let Open::Opened(reader) =
            PageReader::open_pinned(self.router.clone(), name, true, deadline())
                .await
                .unwrap()
        else {
            panic!()
        };
        reader
    }
    pub async fn close(mut self) {
        self.router.pool.revoke();
        for node in self.nodes {
            node.close().await;
        }
        self.origin.shutdown().await;
        assert_eq!(self.router.pool.usage(), (0, 0, 0));
    }
}
