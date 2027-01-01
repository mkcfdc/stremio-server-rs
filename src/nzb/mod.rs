//! Native Usenet / NZB streaming engine for stremio-rs.
//!
//! Routes:
//!   - GET/POST /nzb/create
//!   - GET/POST /nzb/create/:createKey
//!   - GET/HEAD /nzb/stream?key=...&fileIdx=...
//!   - GET/HEAD /nzb/stream/:key/:fileName
//!
//! Streams files on demand over pooled NNTP/NNTPS (TLS) connections with yEnc
//! decoding, HTTP Range / seek support, background read-ahead, bounded L1
//! memory + L2 disk segment caching, and pure-Rust stored RAR4/RAR5 streaming.

mod cache;
mod diag;
#[cfg(test)]
mod monitor_tests;
mod nntp;
mod parser;
mod rar;
mod stats;
mod stream;
#[cfg(test)]
mod tests;

use axum::{
    body::Body,
    extract::{Path as AxPath, RawQuery, State},
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

use crate::{query_str, query_url, Shared};
use cache::SegmentCache;
use nntp::NntpPool;
pub use parser::parse_nzb_xml;
use parser::{
    archive_type_of, decode_nzb_bytes, has_sample_token, is_sample_like, is_video,
    load_local_nntp_servers, nzb_urls, parse_servers_from_json, pick_playback_file,
    rar_volume_sort_key, resolve_effective_servers, PlaybackPick,
};
use rar::{probe_rar_archive, RarArchive, RarProbeError};
pub(crate) use stats::{NntpSummary, ProviderSummary};
use stream::{probe_file, stream_file_range, NzbFileMeta};

const NZB_MAX_ENTRIES: usize = 64;
const NZB_ENTRY_TTL: Duration = Duration::from_secs(1800);

#[derive(Clone)]
pub struct NntpServerCfg {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub pass: String,
    pub tls: bool,
    pub max_conns: usize,
}

impl std::fmt::Debug for NntpServerCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NntpServerCfg")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("pass", &"[REDACTED]")
            .field("tls", &self.tls)
            .field("max_conns", &self.max_conns)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct NzbSegment {
    pub number: u32,
    pub bytes: u64,
    pub message_id: String,
}

#[derive(Clone, Debug)]
pub struct NzbFile {
    pub name: String,
    pub segments: Vec<NzbSegment>,
    pub estimated_size: u64,
}

#[derive(Clone)]
pub struct NzbEntry {
    pub files: Vec<NzbFile>,
    pub servers: Vec<NntpServerCfg>,
    pub file_metas: Arc<Mutex<HashMap<usize, Arc<NzbFileMeta>>>>,
    pub rar_archive: Arc<Mutex<Option<Arc<RarArchive>>>>,
    failures: Arc<std::sync::Mutex<HashMap<String, diag::Failure>>>,
    pub touched: Instant,
}

impl NzbEntry {
    pub fn new(files: Vec<NzbFile>, servers: Vec<NntpServerCfg>) -> Self {
        Self {
            files,
            servers,
            file_metas: Arc::new(Mutex::new(HashMap::new())),
            rar_archive: Arc::new(Mutex::new(None)),
            failures: Arc::new(std::sync::Mutex::new(HashMap::new())),
            touched: Instant::now(),
        }
    }
}

pub struct NzbManager {
    pub entries: Mutex<HashMap<String, NzbEntry>>,
    pub pool: Arc<NntpPool>,
    pub cache: Arc<SegmentCache>,
}

impl NzbManager {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            entries: Mutex::new(HashMap::new()),
            pool: NntpPool::new(),
            cache: SegmentCache::new(),
        })
    }

    pub async fn insert_entry(&self, key: String, entry: NzbEntry) {
        let mut map = self.entries.lock().await;
        if map.len() >= NZB_MAX_ENTRIES && !map.contains_key(&key) {
            if let Some(oldest) = map
                .iter()
                .min_by_key(|(_, e)| e.touched)
                .map(|(k, _)| k.clone())
            {
                map.remove(&oldest);
            }
        }
        map.insert(key, entry);
    }

    pub async fn evict_idle(&self) {
        let mut map = self.entries.lock().await;
        map.retain(|_, e| e.touched.elapsed() < NZB_ENTRY_TTL);
        drop(map);
        self.pool.evict_idle().await;
    }
}

async fn create_compressed(
    app: &Shared,
    payload: crate::lz::LzPayload,
    headers: &HeaderMap,
) -> Response {
    let data = &payload.data;
    let urls = nzb_urls(data);
    let local_servers = load_local_nntp_servers(&app.cfg.cache);
    let req_servers = parse_servers_from_json(data);
    let servers = resolve_effective_servers(req_servers, local_servers);
    if servers.is_empty() {
        return crate::lz::error("Cannot parse JSON data, err 3");
    }
    if urls.is_empty() {
        let has_field = ["nzbUrl", "nzbUrls", "url", "urls"]
            .iter()
            .any(|k| data.get(*k).map(crate::lz::truthy).unwrap_or(false));
        return crate::lz::error(if has_field {
            "Cannot parse JSON data, err 4"
        } else {
            "Cannot parse JSON data, err 3"
        });
    }

    let key = payload.key.clone();
    let mut all_files = Vec::new();
    for u in urls {
        let Ok(resp) = app.relay_client.get(&u).send().await else {
            continue;
        };
        if !resp.status().is_success() {
            continue;
        }
        let Ok(raw_bytes) = resp.bytes().await else {
            continue;
        };
        let Ok(txt) = decode_nzb_bytes(&raw_bytes) else {
            continue;
        };
        let mut files = parse_nzb_xml(&txt);
        let videos: Vec<_> = files
            .iter()
            .filter(|f| is_video(&f.name) && !has_sample_token(&f.name))
            .cloned()
            .collect();
        let archives: Vec<_> = files
            .iter()
            .filter(|f| archive_type_of(&f.name).is_some())
            .cloned()
            .collect();
        if !videos.is_empty() {
            files = videos;
            files.sort_by_key(|a| std::cmp::Reverse(a.estimated_size));
        } else if !archives.is_empty() {
            files = archives;
        } else {
            // Only sample clips (or nothing playable): not a usable release.
            files.retain(|f| is_video(&f.name) && !has_sample_token(&f.name));
        }
        if !files.is_empty() {
            all_files = files;
            break;
        }
    }
    if all_files.is_empty() {
        return crate::lz::error("Error: all nzb files failed checks");
    }

    let first = &all_files[0];
    let archive_type = archive_type_of(&first.name);
    let location = if let Some(kind) = archive_type {
        all_files.retain(|f| archive_type_of(&f.name) == Some(kind));
        if kind == "rar" {
            all_files.sort_by_key(|f| rar_volume_sort_key(&f.name));
            // Stream stored RAR directly via /nzb/stream without full-archive download.
            format!(
                "/nzb/stream/{}/{}",
                key,
                crate::lz::encode(&all_files[0].name)
            )
        } else {
            all_files.sort_by_key(|f| {
                let n = &f.name;
                n.rsplit('.')
                    .next()
                    .and_then(|x| x.parse::<u64>().ok())
                    .unwrap_or(if kind == "zip" { 99999 } else { 0 })
            });
            let host = headers
                .get(header::HOST)
                .and_then(|h| h.to_str().ok())
                .filter(|h| !h.is_empty() && !h.contains('/') && !h.contains(' '))
                .map(str::to_string)
                .unwrap_or_else(|| format!("127.0.0.1:{}", app.cfg.port));
            let parts: Vec<String> = all_files
                .iter()
                .map(|f| {
                    format!(
                        "http://{}/nzb/stream/{}/{}?raw=1",
                        host,
                        key,
                        crate::lz::encode(&f.name)
                    )
                })
                .collect();
            app.archives.keys.lock().await.entry(key.clone()).or_insert(
                crate::archives::ArchiveEntry {
                    archive_type: kind.to_string(),
                    urls: parts,
                    compressed: true,
                    touched: Instant::now(),
                },
            );
            format!("/{}/stream?key={}", kind, key)
        }
    } else {
        format!("/nzb/stream/{}/{}", key, crate::lz::encode(&first.name))
    };
    app.nzb
        .insert_entry(key, NzbEntry::new(all_files, servers))
        .await;
    crate::lz::redirect(&location)
}

fn parse_range(hdr: &str, total: u64) -> Option<(u64, u64)> {
    let s = hdr.trim().strip_prefix("bytes=")?;
    let first = s.split(',').next()?.trim();
    let (a, b) = first.split_once('-')?;
    if total == 0 {
        return None;
    }
    if a.is_empty() {
        let suf: u64 = b.parse().ok()?;
        if suf == 0 {
            return None;
        }
        let start = total.saturating_sub(suf);
        Some((start, total - 1))
    } else {
        let start: u64 = a.parse().ok()?;
        if start >= total {
            return None;
        }
        let end = if b.is_empty() {
            total - 1
        } else {
            b.parse::<u64>().ok()?.min(total - 1)
        };
        if end < start {
            None
        } else {
            Some((start, end))
        }
    }
}

fn mime_for_name(name: &str) -> &'static str {
    let l = name.to_ascii_lowercase();
    if l.ends_with(".mp4") || l.ends_with(".m4v") {
        "video/mp4"
    } else if l.ends_with(".mkv") {
        "video/x-matroska"
    } else if l.ends_with(".webm") {
        "video/webm"
    } else if l.ends_with(".avi") {
        "video/x-msvideo"
    } else if l.ends_with(".ts") || l.ends_with(".m2ts") {
        "video/mp2t"
    } else if l.ends_with(".mov") {
        "video/quicktime"
    } else if l.ends_with(".mp3") {
        "audio/mpeg"
    } else if l.ends_with(".txt") || l.ends_with(".nfo") {
        "text/plain; charset=utf-8"
    } else {
        "application/octet-stream"
    }
}

fn build_range_response(
    method: &Method,
    headers: &HeaderMap,
    total: u64,
    content_type: &'static str,
    make_body: impl FnOnce(u64, u64) -> Body,
) -> Response {
    let range_hdr = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let (status, start, end) = if let Some(rh) = range_hdr {
        match parse_range(rh, total) {
            Some((s, e)) => (StatusCode::PARTIAL_CONTENT, s, e),
            None => {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::CONTENT_RANGE, format!("bytes */{}", total))
                    .body(Body::empty())
                    .unwrap_or_else(|_| StatusCode::RANGE_NOT_SATISFIABLE.into_response());
            }
        }
    } else {
        (StatusCode::OK, 0, total.saturating_sub(1))
    };
    let len = if total == 0 { 0 } else { end - start + 1 };
    let mut b = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, len.to_string());
    if status == StatusCode::PARTIAL_CONTENT {
        b = b.header(
            header::CONTENT_RANGE,
            format!("bytes {}-{}/{}", start, end, total),
        );
    }
    if *method == Method::HEAD {
        return b
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }
    b.body(make_body(start, end))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// POST/GET /nzb/create and /nzb/create/:createKey
pub async fn nzb_create(
    State(app): State<Shared>,
    key_opt: Option<AxPath<String>>,
    RawQuery(q): RawQuery,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let q = q.unwrap_or_default();
    if body.is_empty() {
        if let Some(parsed) = crate::lz::parse(&q) {
            return match parsed {
                Ok(payload) => create_compressed(&app, payload, &headers).await,
                Err(r) => r,
            };
        }
    }
    let parsed_body = serde_json::from_slice::<Value>(&body).ok();

    let mut nzb_xml = String::new();
    let mut servers: Vec<NntpServerCfg> = Vec::new();
    if let Some(ref v) = parsed_body {
        servers = parse_servers_from_json(v);
        if let Some(raw) = v.get("nzb").and_then(|x| x.as_str()) {
            nzb_xml = raw.to_string();
        } else if let Some(u) = v
            .get("nzbUrl")
            .or_else(|| v.get("url"))
            .and_then(|x| x.as_str())
        {
            if let Ok(resp) = app.relay_client.get(u).send().await {
                if resp.status().is_success() {
                    if let Ok(raw) = resp.bytes().await {
                        if let Ok(txt) = decode_nzb_bytes(&raw) {
                            nzb_xml = txt;
                        }
                    }
                }
            }
        }
    } else if !body.is_empty() {
        if let Ok(s) = decode_nzb_bytes(&body) {
            if s.contains("<nzb") || s.contains("<file") {
                nzb_xml = s;
            }
        }
    }
    if nzb_xml.is_empty() {
        if let Some(u) = query_url(&q, &["nzbUrl", "url"]) {
            if let Ok(resp) = app.relay_client.get(&u).send().await {
                if resp.status().is_success() {
                    if let Ok(raw) = resp.bytes().await {
                        if let Ok(txt) = decode_nzb_bytes(&raw) {
                            nzb_xml = txt;
                        }
                    }
                }
            }
        }
    }
    if nzb_xml.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "nzb XML or nzbUrl required" })),
        )
            .into_response();
    }
    let local_servers = load_local_nntp_servers(&app.cfg.cache);
    servers = resolve_effective_servers(servers, local_servers);
    if servers.is_empty() {
        let settings = app.settings.lock().await;
        let sv = Value::Object(settings.clone());
        servers = parse_servers_from_json(&sv);
    }

    let files = parse_nzb_xml(&nzb_xml);
    if files.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "no files found in NZB" })),
        )
            .into_response();
    }

    let key = key_opt
        .map(|AxPath(k)| k)
        .or_else(|| query_str(&q, &["key"]))
        .unwrap_or_else(|| crate::hash_id(&nzb_xml));
    let file_list: Vec<Value> = files
        .iter()
        .enumerate()
        .map(|(i, f)| {
            json!({
                "index": i,
                "name": f.name,
                "length": f.estimated_size,
                "segments": f.segments.len()
            })
        })
        .collect();
    app.nzb
        .insert_entry(key.clone(), NzbEntry::new(files, servers))
        .await;
    Json(json!({ "key": key, "files": file_list })).into_response()
}

fn pick_sample_message_ids(
    files: &[NzbFile],
    sample_limit: usize,
) -> Result<Vec<String>, &'static str> {
    let pick = pick_playback_file(files);
    let idx = match pick {
        PlaybackPick::Index(i) => i,
        PlaybackPick::OnlySample => return Err("sample-only"),
        PlaybackPick::Nothing => return Err("no-video"),
    };
    let limit = sample_limit.clamp(1, 10);
    let mut mids: Vec<String> = Vec::new();
    fn push_unique(mids: &mut Vec<String>, mid: &str) {
        if !mid.is_empty() && !mids.iter().any(|m| m == mid) {
            mids.push(mid.to_string());
        }
    }

    if archive_type_of(&files[idx].name) == Some("rar") {
        let mut rar_vols: Vec<usize> = files
            .iter()
            .enumerate()
            .filter(|(_, f)| archive_type_of(&f.name) == Some("rar") && !f.segments.is_empty())
            .map(|(i, _)| i)
            .collect();
        rar_vols.sort_by_key(|&i| rar_volume_sort_key(&files[i].name));
        if !rar_vols.is_empty() {
            let first = &files[rar_vols[0]].segments;
            if let Some(s) = first.first() {
                push_unique(&mut mids, &s.message_id);
            }
            let mid_vol = &files[rar_vols[rar_vols.len() / 2]].segments;
            if !mid_vol.is_empty() {
                push_unique(&mut mids, &mid_vol[mid_vol.len() / 2].message_id);
            }
            let last_vol = &files[*rar_vols.last().unwrap()].segments;
            if let Some(s) = last_vol.last() {
                push_unique(&mut mids, &s.message_id);
            }
        }
    }

    if mids.is_empty() {
        let segs = &files[idx].segments;
        if let Some(s) = segs.first() {
            push_unique(&mut mids, &s.message_id);
        }
        if segs.len() > 2 {
            push_unique(&mut mids, &segs[segs.len() / 2].message_id);
        }
        if segs.len() > 1 {
            if let Some(s) = segs.last() {
                push_unique(&mut mids, &s.message_id);
            }
        }
    }

    mids.truncate(limit);
    if mids.is_empty() {
        return Err("no-segments");
    }
    Ok(mids)
}

/// POST /nzb/check — probe a small sample of segments via NNTP STAT across all
/// configured providers to check whether a release is available before playback.
pub async fn nzb_check(
    State(app): State<Shared>,
    RawQuery(q): RawQuery,
    body: axum::body::Bytes,
) -> Response {
    let q = q.unwrap_or_default();
    let parsed_body = serde_json::from_slice::<Value>(&body).ok();

    let mut nzb_xml = String::new();
    let mut servers: Vec<NntpServerCfg> = Vec::new();
    let mut sample_limit: usize = 3;
    let mut timeout_ms: u64 = 4000;

    if let Some(ref v) = parsed_body {
        servers = parse_servers_from_json(v);
        if let Some(n) = v.get("sample").and_then(|x| x.as_u64()) {
            sample_limit = n as usize;
        }
        if let Some(ms) = v.get("timeoutMs").and_then(|x| x.as_u64()) {
            timeout_ms = ms;
        }
        if let Some(raw) = v.get("nzb").and_then(|x| x.as_str()) {
            nzb_xml = raw.to_string();
        } else if let Some(u) = v
            .get("nzbUrl")
            .or_else(|| v.get("url"))
            .and_then(|x| x.as_str())
        {
            if let Ok(resp) = app.relay_client.get(u).send().await {
                if resp.status().is_success() {
                    if let Ok(raw) = resp.bytes().await {
                        if let Ok(txt) = decode_nzb_bytes(&raw) {
                            nzb_xml = txt;
                        }
                    }
                }
            }
        }
    } else if !body.is_empty() {
        if let Ok(s) = decode_nzb_bytes(&body) {
            if s.contains("<nzb") || s.contains("<file") {
                nzb_xml = s;
            }
        }
    }
    if nzb_xml.is_empty() {
        if let Some(u) = query_url(&q, &["nzbUrl", "url"]) {
            if let Ok(resp) = app.relay_client.get(&u).send().await {
                if resp.status().is_success() {
                    if let Ok(raw) = resp.bytes().await {
                        if let Ok(txt) = decode_nzb_bytes(&raw) {
                            nzb_xml = txt;
                        }
                    }
                }
            }
        }
    }
    if nzb_xml.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "nzb XML or nzbUrl required" })),
        )
            .into_response();
    }

    let local_servers = load_local_nntp_servers(&app.cfg.cache);
    servers = resolve_effective_servers(servers, local_servers);
    if servers.is_empty() {
        let settings = app.settings.lock().await;
        let sv = Value::Object(settings.clone());
        servers = parse_servers_from_json(&sv);
    }
    if servers.is_empty() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "no NNTP servers configured" })),
        )
            .into_response();
    }

    let files = parse_nzb_xml(&nzb_xml);
    if files.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "no files found in NZB" })),
        )
            .into_response();
    }

    let mids = match pick_sample_message_ids(&files, sample_limit) {
        Ok(m) => m,
        Err(reason) => {
            return Json(json!({
                "available": false,
                "reason": reason,
                "checked": 0,
                "present": 0,
                "missing": 0,
                "errors": 0,
                "providers": servers.len(),
            }))
            .into_response();
        }
    };

    let deadline = Duration::from_millis(timeout_ms.clamp(500, 15_000));
    let servers = Arc::new(servers);
    let mut handles = Vec::with_capacity(mids.len());
    for mid in mids {
        let pool = app.nzb.pool.clone();
        let srvs = servers.clone();
        handles.push(tokio::spawn(async move {
            let mut saw_missing = false;
            let mut saw_error = false;
            for srv in srvs.iter() {
                match pool.stat_article(srv, &mid).await {
                    Ok(true) => return Some(true),
                    Ok(false) => saw_missing = true,
                    Err(_) => saw_error = true,
                }
            }
            if saw_missing && !saw_error {
                Some(false)
            } else {
                None
            }
        }));
    }

    let mut present = 0usize;
    let mut missing = 0usize;
    let mut errors = 0usize;
    let _ = tokio::time::timeout(deadline, async {
        for h in handles {
            match h.await {
                Ok(Some(true)) => present += 1,
                Ok(Some(false)) => missing += 1,
                _ => errors += 1,
            }
        }
    })
    .await;

    let checked = present + missing;
    let available = missing == 0 && present > 0;
    let reason = if missing > 0 {
        Some("missing-article")
    } else if present == 0 {
        Some("check-failed")
    } else {
        None
    };

    Json(json!({
        "available": available,
        "reason": reason,
        "checked": checked,
        "present": present,
        "missing": missing,
        "errors": errors,
        "providers": servers.len(),
    }))
    .into_response()
}

/// GET/HEAD /nzb/stream?key=...&fileIdx=... and /nzb/stream/:key/:fileName
pub async fn nzb_stream(
    app: State<Shared>,
    key_opt: Option<AxPath<(String, String)>>,
    q: RawQuery,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let session = if app.0.cfg.metrics && method == Method::GET {
        let key = match &key_opt {
            Some(AxPath((k, _))) => Some(k.clone()),
            None => q.0.as_deref().and_then(|q| query_str(q, &["key"])),
        };
        key.as_deref().map(crate::monitor::nzb_session)
    } else {
        None
    };
    let mut response = diag::DIAG
        .scope(
            std::sync::Mutex::new(diag::Diag::default()),
            diag::run(nzb_stream_inner(app, key_opt, q, method, headers)),
        )
        .await;
    if let Some(session) = session {
        response.extensions_mut().insert(session);
    }
    response
}

async fn nzb_stream_inner(
    State(app): State<Shared>,
    key_opt: Option<AxPath<(String, String)>>,
    RawQuery(q): RawQuery,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let q = q.unwrap_or_default();
    let (key, req_name) = match key_opt {
        Some(AxPath((k, n))) => (k, Some(n)),
        None => {
            let Some(k) = query_str(&q, &["key"]) else {
                return (StatusCode::BAD_REQUEST, "missing key").into_response();
            };
            (k, query_str(&q, &["fileName", "file"]))
        }
    };
    let entry = {
        let mut map = app.nzb.entries.lock().await;
        match map.get_mut(&key) {
            Some(e) => {
                e.touched = Instant::now();
                e.clone()
            }
            None => return (StatusCode::NOT_FOUND, "nzb key not found").into_response(),
        }
    };

    let raw_mode = query_str(&q, &["raw"]).as_deref() == Some("1");
    let explicit_idx = query_str(&q, &["fileIdx"]).and_then(|s| s.parse::<usize>().ok());

    let file_idx: usize = explicit_idx
        .or_else(|| {
            req_name.as_deref().and_then(|n| {
                entry
                    .files
                    .iter()
                    .position(|f| f.name.eq_ignore_ascii_case(n))
            })
        })
        .unwrap_or_else(|| {
            // Prefer largest non-sample video, else first RAR volume, else largest
            // non-recovery file. Never a sample while a real video or RAR exists.
            match pick_playback_file(&entry.files) {
                PlaybackPick::Index(i) => i,
                PlaybackPick::OnlySample | PlaybackPick::Nothing => usize::MAX,
            }
        });

    if file_idx == usize::MAX && explicit_idx.is_none() {
        let only_sample = pick_playback_file(&entry.files) == PlaybackPick::OnlySample;
        if only_sample {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                "NZB contains only a sample clip, not the full video",
            )
                .into_response();
        }
    }
    let Some(file) = entry.files.get(file_idx) else {
        return (StatusCode::NOT_FOUND, "file index out of range").into_response();
    };

    let reason = if explicit_idx.is_some() {
        "explicit fileIdx"
    } else if req_name
        .as_deref()
        .is_some_and(|n| entry.files.iter().any(|f| f.name.eq_ignore_ascii_case(n)))
    {
        "requested filename"
    } else if is_video(&file.name) && !is_sample_like(&file.name, file.estimated_size) {
        "largest non-sample video"
    } else if archive_type_of(&file.name) == Some("rar") {
        "first RAR volume"
    } else {
        "largest non-recovery fallback file"
    };
    let failure_key = format!("{}:{}", file_idx, raw_mode);
    diag::set(&key, file_idx, file, reason, &entry, &failure_key);
    if let Some(failure) = diag::cached_failure(&entry, &failure_key) {
        return failure.response();
    }

    let mut archive_kind = archive_type_of(&file.name);
    let mut detected_mime = None;
    if !raw_mode && archive_kind.is_none() && !is_video(&file.name) {
        if diag::is_recovery_file(&file.name) {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                "NZB selection contains only recovery or metadata files",
            )
                .into_response();
        }
        if let Some(seg) = file.segments.first() {
            match stream::fetch_first(&app, &entry.servers, &seg.message_id).await {
                Ok(sig) => {
                    if sig.starts_with(b"Rar!\x1a\x07") {
                        archive_kind = Some("rar");
                    } else if sig.starts_with(&[0x37, 0x7a, 0xbc, 0xaf, 0x27, 0x1c]) {
                        archive_kind = Some("7zip");
                    } else if sig.starts_with(b"PK\x03\x04") {
                        archive_kind = Some("zip");
                    } else if sig.starts_with(&[0x1a, 0x45, 0xdf, 0xa3]) {
                        detected_mime = Some("video/x-matroska");
                    } else if sig.len() >= 8 && &sig[4..8] == b"ftyp" {
                        detected_mime = Some("video/mp4");
                    } else if sig.starts_with(b"PAR2\x00PKT") {
                        return (
                            StatusCode::UNPROCESSABLE_ENTITY,
                            "selected obfuscated NZB file is PAR2 recovery data",
                        )
                            .into_response();
                    }
                }
                Err(e) => return (StatusCode::BAD_GATEWAY, e).into_response(),
            }
        }
    }
    if !raw_mode {
        if let Some(kind @ ("7zip" | "zip" | "tar" | "tgz")) = archive_kind {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("{} archive cannot be streamed on demand", kind),
            )
                .into_response();
        }
    }

    // Stored RAR4/RAR5 on-demand streaming (unless ?raw=1 was requested).
    if !raw_mode && archive_kind == Some("rar") {
        let rar_arc = {
            let cached = entry.rar_archive.lock().await.clone();
            if let Some(arc) = cached {
                arc
            } else {
                let mut rar_vols: Vec<NzbFile> = entry
                    .files
                    .iter()
                    .filter(|f| archive_type_of(&f.name) == Some("rar"))
                    .cloned()
                    .collect();
                if rar_vols.is_empty() {
                    // An obfuscated filename whose content starts with a RAR signature.
                    rar_vols.push(file.clone());
                }
                rar_vols.sort_by_key(|f| rar_volume_sort_key(&f.name));
                match probe_rar_archive(&app, &entry.servers, rar_vols).await {
                    Ok(arc) => {
                        diag::selected();
                        *entry.rar_archive.lock().await = Some(arc.clone());
                        arc
                    }
                    Err(RarProbeError::Unsupported(msg)) => {
                        return (StatusCode::UNPROCESSABLE_ENTITY, msg).into_response();
                    }
                    Err(e) => {
                        return (StatusCode::BAD_GATEWAY, e.to_string()).into_response();
                    }
                }
            }
        };
        let ct = mime_for_name(&rar_arc.inner_name);
        let total = rar_arc.total_size;
        let app_c = app.clone();
        let servers_c = entry.servers.clone();
        return build_range_response(&method, &headers, total, ct, move |start, end| {
            rar_arc.stream_range(app_c, servers_c, start, end)
        });
    }

    // Direct file on-demand streaming.
    let meta = {
        let cached = entry.file_metas.lock().await.get(&file_idx).cloned();
        if let Some(m) = cached {
            m
        } else {
            match probe_file(&app, &entry.servers, file).await {
                Ok(m) => {
                    diag::selected();
                    entry.file_metas.lock().await.insert(file_idx, m.clone());
                    m
                }
                Err(e) => return (StatusCode::BAD_GATEWAY, e).into_response(),
            }
        }
    };

    let ct = detected_mime.unwrap_or_else(|| mime_for_name(&file.name));
    let total = meta.total_size;
    let app_c = app.clone();
    let servers_c = entry.servers.clone();
    let file_c = file.clone();
    build_range_response(&method, &headers, total, ct, move |start, end| {
        stream_file_range(app_c, servers_c, file_c, meta, start, end)
    })
}
