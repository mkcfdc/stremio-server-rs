//! Native FTP streaming (/ftp/create, /ftp/create/:key, /ftp/:fileName, /ftp/stream/:key/:fileName).
//!
//! Preserves full backward compatibility with Stremio's legacy FTP and `lz` Ftp routes
//! (including `ftp://` URLs with inline credentials and stable `hash_id` keys), while
//! sharing the pooled `crate::fs::ftp::FtpPool` engine:
//! - Reuses authenticated control connections across seeks (no login per seek).
//! - Supports IPv6 + EPSV with automatic PASV fallback.
//! - Redacts passwords in `Debug` and logs.
//! - Rejects CR/LF/NUL injection in host, credentials, and paths.
//! - Evicts oldest entries via true LRU (cap 64) instead of clearing the whole registry.

use crate::fs::config::SecretString;
use crate::fs::ftp::{FtpEndpoint, FtpPool};
use crate::fs::path::{mime_for_path, reject_control_chars};
use crate::{archives::parse_byte_range, hash_id, percent_decode, query_str, Shared};
use axum::{
    body::Body,
    extract::{Path as AxPath, RawQuery, State},
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::Mutex;

const MAX_FTP_STREAMS: usize = 64;
const MAX_FTP_POOLS: usize = 32;

#[derive(Clone)]
pub struct FtpSpec {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub pass: SecretString,
    pub filepath: String,
    pub size: u64,
    pub supports_seek: bool,
    pub stream_url: String,
    pub ftps: bool,
}

impl fmt::Debug for FtpSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FtpSpec")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("pass", &"[REDACTED]")
            .field("filepath", &self.filepath)
            .field("size", &self.size)
            .field("supports_seek", &self.supports_seek)
            .field("stream_url", &self.stream_url)
            .field("ftps", &self.ftps)
            .finish()
    }
}

struct PoolEntry {
    pool: Arc<FtpPool>,
    last_touch: u64,
}

pub struct FtpManager {
    pub streams: Mutex<HashMap<String, FtpSpec>>,
    touches: Mutex<HashMap<String, u64>>,
    pools: Mutex<HashMap<FtpEndpoint, PoolEntry>>,
    tick: AtomicU64,
}

impl FtpManager {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            streams: Mutex::new(HashMap::new()),
            touches: Mutex::new(HashMap::new()),
            pools: Mutex::new(HashMap::new()),
            tick: AtomicU64::new(1),
        })
    }

    fn next_tick(&self) -> u64 {
        self.tick.fetch_add(1, Ordering::Relaxed)
    }

    pub async fn insert_spec(&self, key: String, spec: FtpSpec) {
        let tick = self.next_tick();
        let mut map = self.streams.lock().await;
        let mut touches = self.touches.lock().await;
        map.insert(key.clone(), spec);
        touches.insert(key, tick);
        while map.len() > MAX_FTP_STREAMS {
            if let Some(oldest_k) = map
                .keys()
                .min_by_key(|k| touches.get(*k).copied().unwrap_or(0))
                .cloned()
            {
                map.remove(&oldest_k);
                touches.remove(&oldest_k);
            } else {
                break;
            }
        }
    }

    pub async fn get_spec(&self, key: &str) -> Option<FtpSpec> {
        let tick = self.next_tick();
        let map = self.streams.lock().await;
        if let Some(spec) = map.get(key) {
            self.touches.lock().await.insert(key.to_string(), tick);
            return Some(spec.clone());
        }
        None
    }

    pub async fn evict_idle(&self) {
        let mut map = self.streams.lock().await;
        let mut touches = self.touches.lock().await;
        while map.len() > MAX_FTP_STREAMS {
            if let Some(oldest_k) = map
                .keys()
                .min_by_key(|k| touches.get(*k).copied().unwrap_or(0))
                .cloned()
            {
                map.remove(&oldest_k);
                touches.remove(&oldest_k);
            } else {
                break;
            }
        }
    }

    async fn get_pool(&self, ep: FtpEndpoint) -> Arc<FtpPool> {
        let tick = self.next_tick();
        let mut pools = self.pools.lock().await;
        if let Some(e) = pools.get_mut(&ep) {
            e.last_touch = tick;
            return e.pool.clone();
        }
        while pools.len() >= MAX_FTP_POOLS {
            if let Some(oldest) = pools
                .iter()
                .min_by_key(|(_, v)| v.last_touch)
                .map(|(k, _)| k.clone())
            {
                pools.remove(&oldest);
            } else {
                break;
            }
        }
        let pool = FtpPool::new(ep.clone(), 4);
        pools.insert(
            ep,
            PoolEntry {
                pool: pool.clone(),
                last_touch: tick,
            },
        );
        pool
    }
}

/// Parse an `ftp://` or `ftps://` URL (supports IPv4, bracketed IPv6, and inline credentials)
/// and reject any CR/LF/NUL injection in host, username, password, or path.
pub fn parse_ftp_url(raw: &str) -> Result<(String, u16, String, String, String, bool), String> {
    let (ftps, rest) = if let Some(r) = raw.strip_prefix("ftp://") {
        (false, r)
    } else if let Some(r) = raw.strip_prefix("ftps://") {
        (true, r)
    } else {
        return Err("expected ftp:// or ftps:// URL".to_string());
    };
    let (authority, path_part) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, "/"),
    };
    let (user, pass, hostport) = if let Some((creds, hp)) = authority.rsplit_once('@') {
        let (u, p) = creds.split_once(':').unwrap_or((creds, ""));
        (percent_decode(u), percent_decode(p), hp)
    } else {
        ("anonymous".into(), "anonymous@".into(), authority)
    };
    let (host, port) = if hostport.starts_with('[') {
        if let Some(end) = hostport.find(']') {
            let h = hostport[1..end].to_string();
            let port = hostport[end + 1..]
                .strip_prefix(':')
                .and_then(|p| p.parse::<u16>().ok())
                .unwrap_or(21);
            (h, port)
        } else {
            return Err("invalid IPv6 host in ftp URL".into());
        }
    } else if let Some((h, p)) = hostport.rsplit_once(':') {
        (h.to_string(), p.parse::<u16>().unwrap_or(21))
    } else {
        (hostport.to_string(), 21)
    };
    let filepath = percent_decode(path_part);
    reject_control_chars(&host, "ftp host")?;
    reject_control_chars(&user, "ftp user")?;
    reject_control_chars(&pass, "ftp password")?;
    reject_control_chars(&filepath, "ftp path")?;
    Ok((host, port, user, pass, filepath, ftps))
}

async fn probe_ftp(mgr: &FtpManager, url: &str) -> Result<FtpSpec, String> {
    let (host, port, user, pass, filepath, ftps) = parse_ftp_url(url)?;
    let ep = FtpEndpoint {
        host: host.clone(),
        port,
        user: user.clone(),
        pass: SecretString::new(pass.clone()),
        ftps,
        tls_insecure: false,
    };
    let pool = mgr.get_pool(ep).await;
    let st = pool.stat_path(&filepath).await.map_err(|e| e.to_string())?;
    let filename = filepath.rsplit('/').next().unwrap_or("stream.bin");
    let key = hash_id(url);
    Ok(FtpSpec {
        host,
        port,
        user,
        pass: SecretString::new(pass),
        filepath: filepath.clone(),
        size: st.size,
        supports_seek: st.supports_seek,
        stream_url: format!("/ftp/stream/{}/{}", key, filename),
        ftps,
    })
}

async fn do_ftp_create(
    app: &Shared,
    explicit_key: Option<String>,
    method: Method,
    qs: &str,
    body: &[u8],
) -> Response {
    let compressed = if method != Method::POST {
        crate::lz::parse(qs)
    } else {
        None
    };
    let mut compressed_key = None;
    let compressed_url = match compressed {
        Some(Err(r)) => return r,
        Some(Ok(payload)) => {
            let Some(u) = payload
                .data
                .get("ftpUrl")
                .and_then(|v| v.as_str())
                .filter(|u| !u.is_empty())
            else {
                return crate::lz::error("Cannot parse JSON data, err 3");
            };
            compressed_key = Some(payload.key);
            Some(u.to_string())
        }
        None => None,
    };
    let legacy_url = if !body.is_empty() {
        serde_json::from_slice::<Value>(body)
            .ok()
            .and_then(|v| {
                v.get("url")
                    .or_else(|| v.get("ftpUrl"))
                    .and_then(|u| u.as_str())
                    .map(|s| s.to_string())
            })
            .or_else(|| query_str(qs, &["url", "from"]))
    } else {
        query_str(qs, &["url", "from"])
    };
    let url = compressed_url.or(legacy_url);
    let Some(url) = url else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "Cannot parse FTP URL").into_response();
    };
    let mut spec = match probe_ftp(&app.ftp, &url).await {
        Ok(s) => s,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("ftp error: {}", e),
            )
                .into_response()
        }
    };
    let compressed = compressed_key.is_some();
    let key = compressed_key
        .or(explicit_key)
        .unwrap_or_else(|| hash_id(&url));
    let mut filename = spec
        .filepath
        .rsplit('/')
        .next()
        .unwrap_or("stream.bin")
        .to_string();
    if compressed {
        filename = crate::lz::encode(&filename);
    }
    spec.stream_url = format!("/ftp/stream/{}/{}", key, filename);
    let redirect_to = spec.stream_url.clone();
    app.ftp.insert_spec(key.clone(), spec).await;

    if method == Method::POST {
        Json(json!({ "key": key })).into_response()
    } else {
        Response::builder()
            .status(StatusCode::FOUND)
            .header(header::LOCATION, redirect_to)
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
    }
}

pub async fn ftp_create(
    State(app): State<Shared>,
    method: Method,
    RawQuery(q): RawQuery,
    body: axum::body::Bytes,
) -> Response {
    do_ftp_create(&app, None, method, q.as_deref().unwrap_or(""), &body).await
}

pub async fn ftp_create_with_key(
    State(app): State<Shared>,
    AxPath(create_key): AxPath<String>,
    method: Method,
    RawQuery(q): RawQuery,
    body: axum::body::Bytes,
) -> Response {
    do_ftp_create(
        &app,
        Some(create_key),
        method,
        q.as_deref().unwrap_or(""),
        &body,
    )
    .await
}

pub async fn ftp_create_filename(
    State(app): State<Shared>,
    AxPath(_file_name): AxPath<String>,
    method: Method,
    RawQuery(q): RawQuery,
    body: axum::body::Bytes,
) -> Response {
    do_ftp_create(&app, None, method, q.as_deref().unwrap_or(""), &body).await
}

pub async fn ftp_stream(
    State(app): State<Shared>,
    AxPath((key, _file_name)): AxPath<(String, String)>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let Some(spec) = app.ftp.get_spec(&key).await else {
        return (StatusCode::NOT_FOUND, "ftp stream key not found").into_response();
    };
    let mime = mime_for_path(&spec.filepath);
    if method == Method::HEAD {
        return Response::builder()
            .status(StatusCode::OK)
            .header(
                header::ACCEPT_RANGES,
                if spec.supports_seek { "bytes" } else { "none" },
            )
            .header(header::CONTENT_LENGTH, spec.size.to_string())
            .header(header::CONTENT_TYPE, mime)
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }

    let range_hdr = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let (status, start, end) = if let Some(rh) = range_hdr {
        if !spec.supports_seek
            && rh != "bytes=0-"
            && rh != format!("bytes=0-{}", spec.size.saturating_sub(1))
        {
            return (StatusCode::METHOD_NOT_ALLOWED, "").into_response();
        }
        match parse_byte_range(rh, spec.size) {
            Some((s, e)) => (StatusCode::PARTIAL_CONTENT, s, e),
            None => {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::CONTENT_RANGE, format!("bytes */{}", spec.size))
                    .body(Body::empty())
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
            }
        }
    } else {
        (StatusCode::OK, 0, spec.size.saturating_sub(1))
    };

    let len = if spec.size == 0 {
        0
    } else {
        end.saturating_sub(start).saturating_add(1)
    };
    let ep = FtpEndpoint {
        host: spec.host.clone(),
        port: spec.port,
        user: spec.user.clone(),
        pass: spec.pass.clone(),
        ftps: spec.ftps,
        tls_insecure: false,
    };
    let pool = app.ftp.get_pool(ep).await;
    let body = if len == 0 {
        Body::empty()
    } else {
        match pool
            .open_range_stream(spec.filepath.clone(), spec.size, start, end)
            .await
        {
            Ok(stream) => Body::from_stream(stream),
            Err(e) => return (StatusCode::BAD_GATEWAY, e.to_string()).into_response(),
        }
    };

    let mut b = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, mime)
        .header(header::CONTENT_LENGTH, len.to_string())
        .header(
            header::ACCEPT_RANGES,
            if spec.supports_seek { "bytes" } else { "none" },
        );
    if status == StatusCode::PARTIAL_CONTENT {
        b = b.header(
            header::CONTENT_RANGE,
            format!("bytes {}-{}/{}", start, end, spec.size),
        );
    }
    b.body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
