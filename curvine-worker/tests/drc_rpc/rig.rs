// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Loopback only, ephemeral credentials, no Master or production storage dependencies.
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
    pub other: Option<Arc<Router>>,
}

impl Rig {
    pub async fn new(count: u32) -> Self {
        Self::with_options(count, 4 << 20, false).await
    }
    pub async fn with_options(count: u32, size: u32, dual: bool) -> Self {
        Self::configured(Origin::start().await, count, size, dual, 1, false, |svc| {
            svc
        })
        .await
    }
    pub async fn configured(
        origin: Origin,
        count: u32,
        size: u32,
        dual: bool,
        session: u64,
        local: bool,
        mut configure: impl FnMut(Service) -> Service,
    ) -> Self {
        let alternate = dual.then(|| origin.other_source());
        let other_binding = alternate
            .as_ref()
            .map(|s| s.mount().binding("second", size).unwrap());
        let binding = origin.source.mount().binding("fixture", size).unwrap();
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
                session,
                endpoint,
            });
            members.push(Member {
                id,
                session,
                weight: 1,
                ready: true,
                protocol: 1,
                endpoint,
            });
        }
        peers.push(Peer::Reader("reader".into()));
        if dual {
            peers.push(Peer::Reader("other".into()));
        }
        let mut identities = directory(peers, until);
        let other_client = dual.then(|| {
            ClientAuth::new(
                identities.pop().unwrap(),
                "worker.invalid".try_into().unwrap(),
            )
            .unwrap()
        });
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
                heads: if dual { 2 } else { 1 },
                gets: if dual { 2 } else { 1 },
                bytes: if !local {
                    8 << 20
                } else if dual {
                    32 << 20
                } else {
                    (12 << 20) + (64 << 10)
                },
            }));
            let mount = Mount {
                source: origin.source.clone(),
                binding: binding.clone(),
                grants: vec![Grant {
                    subject: "reader".into(),
                    expires: until,
                }],
            };
            let mut mounts = vec![mount];
            if let (Some(source), Some(b)) = (&alternate, &other_binding) {
                mounts.push(Mount {
                    source: source.clone(),
                    binding: b.clone(),
                    grants: vec![Grant {
                        subject: "other".into(),
                        expires: until,
                    }],
                });
            }
            let svc = Arc::new(configure(
                Service::new(
                    auth.identity().peer.clone(),
                    1,
                    mounts,
                    budget,
                    Duration::from_secs(60),
                    Duration::from_secs(12),
                )
                .unwrap(),
            ));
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
        let other = other_client.zip(other_binding).map(|(auth, b)| {
            let snap = Snapshot {
                cluster: b.cluster.clone(),
                epoch: 1,
                members: members.clone(),
            };
            let limits = ClientLimits {
                connections: 4,
                idle: 2,
                idle_time: Duration::from_secs(10),
                bytes: 8 << 20,
            };
            let pool = Pool::new(b, auth, until, snap, until, limits).unwrap();
            Arc::new(Router::new(pool, Arc::new(NoRefresh), Duration::from_secs(10)).unwrap())
        });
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
            other,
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
    pub async fn close(self) {
        self.disconnect().await.shutdown().await;
    }
    pub async fn disconnect(self) -> Origin {
        self.router.pool.revoke();
        if let Some(other) = self.other {
            other.pool.revoke();
            assert_eq!(other.pool.usage(), (0, 0, 0));
        }
        for node in self.nodes {
            node.close().await;
        }
        assert_eq!(self.router.pool.usage(), (0, 0, 0));
        self.origin
    }
}
