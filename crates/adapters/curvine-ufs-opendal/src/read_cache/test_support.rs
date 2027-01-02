// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Real OSS signing and HTTP on loopback, adapted from the RT range probe.
//! The fixture never reads external credentials or contacts a production endpoint.
use super::*;
use curvine_config::{read_cache::ReadCachePolicy, MasterConf};
use curvine_model::MountInfo;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

pub const LENGTH: u64 = 6 * 1024 * 1024 + 17;
pub const TAG: &str = "\"fixed\"";
pub const REPLACED: &str = "\"v2\"";
pub const PAGE: u32 = 4 << 20;
pub const PINNED_LEN: u64 = 6 << 20;
const MODIFIED: &str = "Wed, 01 Jan 2025 00:00:00 GMT";

pub fn mount(endpoint: &str) -> CacheMount {
    mount_as(endpoint, Some("fixture"), Some("fixture"))
}

pub fn mount_as(endpoint: &str, id: Option<&str>, secret: Option<&str>) -> CacheMount {
    scoped_mount(endpoint, id, secret, "training", "root")
}

fn scoped_mount(
    endpoint: &str,
    id: Option<&str>,
    secret: Option<&str>,
    domain: &str,
    prefix: &str,
) -> CacheMount {
    let m = MountInfo {
        cv_path: "/cache".into(),
        ufs_path: format!("oss://bucket/{prefix}"),
        provider: Some(curvine_model::Provider::Opendal),
        block_size: Some(8 << 20),
        properties: [
            (OssHdfsConf::USER_ENDPOINT, Some(endpoint)),
            (OssHdfsConf::USER_ACCESS_KEY_ID, id),
            (OssHdfsConf::USER_ACCESS_KEY_SECRET, secret),
        ]
        .into_iter()
        .filter_map(|(k, v)| Some((k.into(), v?.into())))
        .collect(),
        ..Default::default()
    };
    ReadCachePolicy {
        enabled: true,
        immutable: true,
        cluster: "test".into(),
        domain: domain.into(),
        generation: 1,
    }
    .validate(&m, &MasterConf::default(), false)
    .unwrap()
    .unwrap()
}

#[derive(Default)]
pub struct Log {
    pub paths: Vec<String>,
    pub ranges: Vec<String>,
    pub bytes: u64,
    pub abnormal_bytes: u64,
    pub pause_head: bool,
    pub deny_head: bool,
    pub deny_get: bool,
    pub pause_get: bool,
    pub signed: usize,
    pub replaced: bool,
    pub conditions: Vec<String>,
}
pub struct Origin {
    pub source: Arc<PageSource>,
    addr: std::net::SocketAddr,
    pub release: Arc<Notify>,
    stop: Arc<Notify>,
    pub seen: Arc<Mutex<Log>>,
    pub pending: Arc<Notify>,
    server: JoinHandle<()>,
}
impl Drop for Origin {
    fn drop(&mut self) {
        self.server.abort();
    }
}

pub fn byte(i: u64) -> u8 {
    (i % 251) as u8
}

impl Origin {
    pub async fn start() -> Self {
        Self::start_as("fixture").await
    }

    pub async fn start_as(id: &'static str) -> Self {
        Self::with_client(id, reqwest::Client::builder()).await
    }

    pub(super) async fn with_client(id: &'static str, client: reqwest::ClientBuilder) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let source = PageSource::build(
            mount_as(
                &format!("http://origin.invalid:{}", addr.port()),
                Some(id),
                Some("fixture"),
            ),
            client.resolve("bucket.origin.invalid", addr),
        )
        .unwrap();
        let seen = Arc::new(Mutex::new(Log::default()));
        let log = seen.clone();
        let pending = Arc::new(Notify::new());
        let wait = pending.clone();
        let payload: Bytes = (0..LENGTH).map(byte).collect::<Vec<_>>().into();
        let release = Arc::new(Notify::new());
        let gate = release.clone();
        let stop = Arc::new(Notify::new());
        let stopping = stop.clone();
        let server = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (socket, _) = tokio::select! {
                    _=stopping.notified()=>break,
                    result=connections.join_next(),if !connections.is_empty()=>{result.unwrap().unwrap();continue;}
                    socket=listener.accept(),if connections.len()<128=>socket.unwrap()
                };
                let gate = gate.clone();
                let log = log.clone();
                let wait = wait.clone();
                let payload = payload.clone();
                connections.spawn(respond(socket, id, gate, log, wait, payload));
            }
            connections.shutdown().await;
        });
        Self {
            source: Arc::new(source),
            addr,
            release,
            stop,
            seen,
            pending,
            server,
        }
    }

    pub fn other_source(&self) -> Arc<PageSource> {
        let view = scoped_mount(
            &format!("http://origin.invalid:{}", self.addr.port()),
            Some("fixture"),
            Some("fixture"),
            "second",
            "other",
        );
        Arc::new(
            PageSource::build(
                view,
                reqwest::Client::builder().resolve("bucket.origin.invalid", self.addr),
            )
            .unwrap(),
        )
    }
    pub async fn shutdown(&mut self) {
        self.stop.notify_one();
        (&mut self.server).await.unwrap();
    }

    pub fn key(&self, name: &str) -> RouteKey {
        self.source
            .view
            .route_key(&format!("/cache/{name}"))
            .unwrap()
    }
    pub fn page(&self, name: &str, tag: &str, size: u32, n: u64) -> PageKey {
        self.source
            .view
            .object(&self.key(name), 9, tag)
            .unwrap()
            .page(size, n)
            .unwrap()
    }
}

async fn wait_for_disconnect(socket: &mut tokio::net::TcpStream) -> std::io::Result<usize> {
    use tokio::io::AsyncReadExt;
    socket.read(&mut [0]).await
}

async fn respond(
    mut socket: tokio::net::TcpStream,
    id: &str,
    gate: Arc<Notify>,
    log: Arc<Mutex<Log>>,
    wait: Arc<Notify>,
    payload: Bytes,
) {
    let mut lines = BufReader::new(&mut socket).lines();
    let Some(request) = lines.next_line().await.unwrap() else {
        return;
    };
    let mut parts = request.split_whitespace();
    let head = parts.next() == Some("HEAD");
    let path = parts.next().unwrap();
    let other = path.starts_with("/other/");
    let name = path
        .strip_prefix("/root/")
        .or_else(|| path.strip_prefix("/other/"))
        .unwrap_or("unexpected");
    let mut range = String::new();
    let mut tag = String::new();
    let mut signed = false;
    while let Some(line) = lines.next_line().await.unwrap() {
        if line.is_empty() {
            break;
        }
        let (k, v) = line.split_once(':').unwrap();
        if k.eq_ignore_ascii_case("authorization") {
            signed = v.trim().starts_with(&format!("OSS {id}:"));
        }
        if k.eq_ignore_ascii_case("range") {
            range = v.trim().into();
        }
        if k.eq_ignore_ascii_case("if-match") {
            tag = v.trim().into();
        }
    }
    let versioned = matches!(name, "stable" | "respects" | "ignores");
    let (first, replaced) = {
        let mut events = log.lock().unwrap();
        let first = !events.paths.iter().any(|p| p == path);
        events.paths.push(path.into());
        events.signed += usize::from(signed);
        if !head {
            events.ranges.push(range.clone());
            if versioned {
                events.conditions.push(tag.clone());
            }
        }
        (first, events.replaced)
    };
    let pause = {
        let events = log.lock().unwrap();
        if head {
            events.pause_head
        } else {
            events.pause_get
        }
    };
    if pause {
        wait.notify_one();
        gate.notified().await;
    }
    let total = match name {
        _ if versioned => PINNED_LEN,
        "trace" => LENGTH,
        "empty" => 0,
        "large" => (8 << 20) + 1,
        _ => 9,
    };
    let mut status = "200 OK";
    let mut extra = String::new();
    let mut body = Bytes::new();
    let mut length = total;
    if !head {
        let (a, b) = range
            .strip_prefix("bytes=")
            .unwrap()
            .split_once('-')
            .unwrap();
        let start = a.parse::<u64>().unwrap();
        let end = b.parse::<u64>().unwrap();
        length = end - start + 1;
        body = payload.slice(start as usize..=end as usize);
        if !matches!(name, "whole" | "partial200" | "link-whole") {
            status = "206 Partial Content";
            let reported = if name == "offset" { start + 1 } else { start };
            let size = if name == "total" { total + 1 } else { total };
            extra = format!("Content-Range: bytes {reported}-{end}/{size}\r\n");
        }
        if name == "short" {
            body.truncate(body.len() - 1);
        }
        if name == "length" {
            length += 1;
        }
        if name == "concurrent" && tag == "\"other\"" {
            body = Bytes::from_static(b"else");
        }
    } else {
        tag = TAG.into();
    }
    if versioned {
        // Unlike the simple range fixture, the origin owns its ETag.
        let current = if replaced { REPLACED } else { TAG };
        if !head && tag != current && name != "ignores" {
            status = "412 Precondition Failed";
            length = 0;
            body = Bytes::new();
            extra.clear();
        } else if replaced && !head {
            body = Bytes::from(vec![0xff; length as usize]);
        }
        tag = current.into();
    }
    match name {
        "redirect" => {
            status = "307 Temporary Redirect";
            extra = "Location: /bucket/other\r\n".into();
        }
        "denied" => status = "403 Forbidden",
        "changed" => status = "412 Precondition Failed",
        "unavailable" if first => status = "503 Service Unavailable",
        "not-found" | "gone" if first => status = "404 Not Found",
        "throttle" | "slow" if first => status = "429 Too Many Requests",
        "timeout" if first => status = "408 Request Timeout",
        "wrong" => tag = "\"bad\"".into(),
        "weak" => tag = "W/\"v\"".into(),
        "missing" => tag.clear(),
        _ => {}
    }
    if other && !head && !body.is_empty() {
        body = Bytes::from(vec![0x5a; body.len()]);
    }
    let kind = match name {
        "link" => "Symlink",
        "link-get" | "link-whole" if !head => "Symlink",
        "multipart" => "Multipart",
        "append" => "Appendable",
        "unknown" => "Other",
        "duplicate" => "Normal\r\nx-oss-object-type: Normal",
        "conflict" => "Normal\r\nx-oss-object-type: Symlink",
        "joined" => "Normal, Symlink",
        "no-type" | "denied" | "changed" => "",
        _ => "Normal",
    };
    if !kind.is_empty() {
        extra.push_str(&format!("x-oss-object-type: {kind}\r\n"));
    }
    {
        let events = log.lock().unwrap();
        if (head && events.deny_head) || (!head && events.deny_get) {
            status = "403 Forbidden";
            length = 0;
            body = Bytes::new();
            extra.clear();
        }
    }
    let validator = if tag.is_empty() {
        String::new()
    } else {
        format!("ETag: {tag}\r\n")
    };
    let header = format!("HTTP/1.1 {status}\r\n{extra}{validator}Last-Modified: {MODIFIED}\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n");
    let bad = !status.starts_with('2')
        || matches!(
            name,
            "offset"
                | "total"
                | "partial200"
                | "wrong"
                | "link-get"
                | "link-whole"
                | "short"
                | "length"
        )
        || (!head && body.len() as u64 != length)
        || (!head && versioned && replaced && name == "ignores");
    if socket.write_all(header.as_bytes()).await.is_err() {
        return;
    }
    if matches!(name, "cancel" | "stall") && first {
        wait.notify_one();
        let _ = wait_for_disconnect(&mut socket).await;
    } else if !head {
        let mut sent = 0;
        while sent < body.len() {
            let Ok(n) = socket.write(&body[sent..]).await else {
                break;
            };
            if n == 0 {
                break;
            }
            sent += n;
        }
        let mut events = log.lock().unwrap();
        if bad || sent != body.len() {
            events.abnormal_bytes += sent as u64;
        } else {
            events.bytes += sent as u64;
        }
    }
}
