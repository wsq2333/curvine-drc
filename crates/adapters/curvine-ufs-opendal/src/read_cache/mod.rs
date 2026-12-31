// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Read-only OSS adapter for immutable, verified page reads. Not used by
//! ordinary OpenDAL opens. The caller must authenticate the scope separately.
use super::{http_metrics, OssHdfsConf, Path};
use bytes::Bytes;
use curvine_config::read_cache::CacheMount;
use curvine_model::read_cache::{ObjectKey, PageKey, RouteKey};
use http::{header, Method, Request, Response, StatusCode, Uri};
use opendal::layers::HttpClientLayer;
use opendal::raw::{
    oio::Read, percent_encode_path, Access, BytesRange, HttpBody, HttpClient, HttpFetch, OpRead,
    OpStat,
};
use opendal::{Buffer, Operator};
use std::{cell::RefCell, future::Future, ops::Range, time::Duration};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceError {
    Invalid,
    Denied,
    Changed,
    Unavailable,
    NotFound,
    Throttled,
}

use SourceError::*;
type Result<T> = std::result::Result<T, SourceError>;

pub struct Observation {
    pub length: u64,
    pub modified_ms: Option<i64>,
    /// None only for empty or oversized objects, before choosing DRC.
    pub object: Option<ObjectKey>,
}

pub struct PageSource {
    view: CacheMount,
    op: Operator,
    base: String,
}

impl PageSource {
    /// Local trusted state only. Never send the mount in an RPC response.
    pub fn mount(&self) -> &CacheMount {
        &self.view
    }

    pub fn new(view: CacheMount) -> Result<Self> {
        Self::build(view, reqwest::Client::builder())
    }

    fn build(view: CacheMount, client: reqwest::ClientBuilder) -> Result<Self> {
        let m = view.info();
        let root = Path::new(&m.ufs_path).map_err(|_| Invalid)?;
        let bucket = root.authority().ok_or(Invalid)?;
        if root.scheme() != Some("oss")
            || bucket.is_empty()
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(Invalid);
        }
        let p = &m.properties;
        let ep = p.get(OssHdfsConf::USER_ENDPOINT).ok_or(Invalid)?;
        let endpoint: Uri = ep.parse().map_err(|_| Invalid)?;
        let authority = endpoint.authority().ok_or(Invalid)?.as_str();
        if !matches!(endpoint.scheme_str(), Some("http" | "https"))
            || authority.contains('@')
            || endpoint.query().is_some()
            || endpoint.path() != "/"
            || ep.contains('#')
        {
            return Err(Invalid);
        }
        // OpenDAL 0.55 overlays the process environment one field at a time.
        // Pin both static fields together and never mix in an ambient STS token.
        let credential = |key: &str| {
            p.get(key)
                .filter(|v| {
                    !v.is_empty() && !v.chars().any(|c| c.is_whitespace() || c.is_control())
                })
                .ok_or(Denied)
        };
        let id = credential(OssHdfsConf::USER_ACCESS_KEY_ID)?;
        let secret = credential(OssHdfsConf::USER_ACCESS_KEY_SECRET)?;
        if id.contains([':', ',']) || std::env::var_os("ALIBABA_CLOUD_SECURITY_TOKEN").is_some() {
            return Err(Denied);
        }
        let builder = opendal::services::Oss::default()
            .bucket(bucket)
            .endpoint(ep)
            .access_key_id(id)
            .access_key_secret(secret);
        let base = format!(
            "{}://{bucket}.{authority}",
            endpoint.scheme_str().ok_or(Invalid)?
        );
        let transport = client
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|_| Invalid)?;
        // Install on a fresh operator. Do not mutate an ordinary mount's shared client.
        let op = Operator::new(builder)
            .map_err(|_| Invalid)?
            .finish()
            .layer(HttpClientLayer::new(HttpClient::with(Checked {
                transport,
                signer: format!("OSS {id}:"),
            })));
        Ok(Self {
            view,
            op: http_metrics::instrument(op),
            base,
        })
    }

    fn target(&self, route: &RouteKey) -> Result<(String, Uri)> {
        let source = self.view.source(route).ok_or(Denied)?;
        let key = source.path().strip_prefix('/').ok_or(Invalid)?.to_owned();
        let uri = format!("{}/{}", self.base, percent_encode_path(&key))
            .parse()
            .map_err(|_| Invalid)?;
        Ok((key, uri))
    }

    pub async fn stat(&self, route: &RouteKey) -> Result<Observation> {
        let (key, uri) = self.target(route)?;
        let meta = verified(uri, None, async {
            self.op
                .inner()
                .stat(&key, OpStat::default())
                .await
                .map(|r| r.into_metadata())
        })
        .await?;
        let length = meta.content_length();
        let object = if self.view.eligible(length, 0, true) {
            Some(
                self.view
                    .object(route, length, meta.etag().ok_or(Invalid)?)
                    .ok_or(Invalid)?,
            )
        } else {
            None
        };
        Ok(Observation {
            length,
            modified_ms: meta
                .last_modified()
                .map(|m| m.into_inner().as_millisecond()),
            object,
        })
    }

    pub async fn read_page(&self, page: &PageKey) -> Result<Bytes> {
        self.read_range(page.object(), page.range()).await
    }

    async fn read_range(&self, object: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        let route = object.route();
        if self
            .view
            .object(route, object.length(), object.etag())
            .as_ref()
            != Some(object)
        {
            return Err(Denied);
        }
        let (key, uri) = self.target(route)?;
        let size = range.end.checked_sub(range.start).ok_or(Invalid)?;
        if size == 0 || size > 4 * 1024 * 1024 || range.end > object.length() {
            return Err(Invalid);
        }
        let args = OpRead::new()
            .with_range(BytesRange::new(range.start, Some(size)))
            .with_if_match(object.etag());
        let expected = Expected {
            range,
            total: object.length(),
            etag: object.etag().to_owned(),
        };
        let data = verified(uri, Some(expected), async {
            let (_, mut body) = self.op.inner().read(&key, args).await?;
            body.read_all().await
        })
        .await?;
        if data.len() as u64 != size {
            return Err(Invalid);
        }
        Ok(data.to_bytes())
    }
}

struct Expected {
    range: Range<u64>,
    total: u64,
    etag: String,
}

// OSS RpRead discards HTTP headers. Scope validation to this future, including
// cancellation. A missing, second or unrelated transport call fails closed.
struct Attempt {
    target: Uri,
    get: Option<Expected>,
    outcome: Option<Result<()>>,
}

tokio::task_local! {
    static ATTEMPT: RefCell<Attempt>;
}

async fn verified<T>(
    target: Uri,
    get: Option<Expected>,
    call: impl Future<Output = opendal::Result<T>>,
) -> Result<T> {
    ATTEMPT
        .scope(
            RefCell::new(Attempt {
                target,
                get,
                outcome: None,
            }),
            async {
                let data = call.await;
                ATTEMPT.with(|a| a.borrow().outcome).ok_or(Invalid)??;
                // A body-length mismatch can also be "temporary" in OpenDAL.
                // Only a proven transport timeout is safe to classify as unavailable.
                data.map_err(|error| {
                    use std::error::Error;
                    let mut cause = error.source();
                    while let Some(err) = cause {
                        if err
                            .downcast_ref::<reqwest::Error>()
                            .is_some_and(reqwest::Error::is_timeout)
                        {
                            return Unavailable;
                        }
                        cause = err.source();
                    }
                    Invalid
                })
            },
        )
        .await
}

struct Checked {
    transport: reqwest::Client,
    signer: String,
}

impl Checked {
    // The pinned OSS signer uses exactly one "OSS id:signature" header.
    fn signed_for_mount(&self, headers: &http::HeaderMap) -> bool {
        let mut auth = headers.get_all(header::AUTHORIZATION).iter();
        auth.next()
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix(&self.signer))
            .is_some_and(|signature| {
                !signature.is_empty() && !signature.contains([',', ':', ' ', '\t'])
            })
            && auth.next().is_none()
            && !headers.contains_key("x-oss-security-token")
    }
}

fn rejected() -> opendal::Error {
    opendal::Error::new(opendal::ErrorKind::Unexpected, "unverified cache response")
}

impl HttpFetch for Checked {
    async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let allowed = ATTEMPT
            .try_with(|a| {
                let mut a = a.borrow_mut();
                if a.outcome.replace(Err(Invalid)).is_some() || req.uri() != &a.target {
                    return false;
                }
                if !self.signed_for_mount(req.headers()) {
                    a.outcome = Some(Err(Denied));
                    return false;
                }
                match &a.get {
                    None => req.method() == Method::HEAD,
                    Some(e) => {
                        req.method() == Method::GET
                            && req
                                .headers()
                                .get(header::IF_MATCH)
                                .is_some_and(|v| v == e.etag.as_str())
                            && req.headers().get(header::RANGE).is_some_and(|v| {
                                v == format!("bytes={}-{}", e.range.start, e.range.end - 1).as_str()
                            })
                    }
                }
            })
            .unwrap_or(false);
        if !allowed {
            return Err(rejected());
        }
        let response = self.transport.fetch(req).await;
        let result = ATTEMPT.with(|a| {
            let mut a = a.borrow_mut();
            let result = match &response {
                Ok(resp) => check_response(resp, a.get.as_ref()),
                Err(e) if e.is_temporary() => Err(Unavailable),
                Err(_) => Err(Invalid),
            };
            a.outcome = Some(result);
            result
        });
        result.map_err(|_| rejected())?;
        response
    }
}

fn check_response(resp: &Response<HttpBody>, get: Option<&Expected>) -> Result<()> {
    let status = resp.status();
    match status.as_u16() {
        401 | 403 => return Err(Denied),
        412 => return Err(Changed),
        404 => return Err(NotFound),
        429 => return Err(Throttled),
        408 | 500..=599 => return Err(Unavailable),
        _ => {}
    }
    let h = resp.headers();
    if h.contains_key(header::CONTENT_ENCODING) || h.contains_key(header::TRANSFER_ENCODING) {
        return Err(Invalid);
    }
    let one = |key| {
        let mut values = h.get_all(key).iter();
        let v = values
            .next()
            .ok_or(Invalid)?
            .to_str()
            .map_err(|_| Invalid)?;
        if values.next().is_some() {
            return Err(Invalid);
        }
        Ok(v)
    };
    // OSS can serve a symlink target under the original URI with the target's
    // ETag and length. Require a single allowed type on both HEAD and GET.
    match one(header::HeaderName::from_static("x-oss-object-type"))? {
        "Normal" | "Multipart" => {}
        "Symlink" => return Err(Denied),
        _ => return Err(Invalid),
    }
    let len = one(header::CONTENT_LENGTH)?
        .parse::<u64>()
        .map_err(|_| Invalid)?;
    let Some(e) = get else {
        if status != StatusCode::OK || h.contains_key(header::CONTENT_RANGE) {
            return Err(Invalid);
        }
        if len > 0 {
            one(header::ETAG)?;
        }
        return Ok(());
    };
    if one(header::ETAG)? != e.etag {
        return Err(Changed);
    }
    if len != e.range.end - e.range.start {
        return Err(Invalid);
    }
    match status {
        StatusCode::PARTIAL_CONTENT
            if one(header::CONTENT_RANGE)?
                == format!("bytes {}-{}/{}", e.range.start, e.range.end - 1, e.total) =>
        {
            Ok(())
        }
        StatusCode::OK
            if e.range.start == 0 && len == e.total && !h.contains_key(header::CONTENT_RANGE) =>
        {
            Ok(())
        }
        _ => Err(Invalid),
    }
}

#[cfg(any(test, feature = "drc-test-support"))]
pub mod test_support;

#[cfg(test)]
mod tests;
