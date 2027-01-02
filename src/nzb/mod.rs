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
mod container;
mod diag;
#[cfg(test)]
mod monitor_tests;
mod nntp;
pub(crate) mod parser;
mod prewarm;
pub use prewarm::nzb_prewarm;
mod rar;
mod stats;
mod stream;
#[cfg(test)]
mod tests;
mod volumes;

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
    pub preferred_provider: Arc<std::sync::atomic::AtomicUsize>,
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
            preferred_provider: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            failures: Arc::new(std::sync::Mutex::new(HashMap::new())),
            touched: Instant::now(),
        }
    }
}

pub struct NzbManager {
    pub(crate) activity: prewarm::Activity,
    pub entries: Mutex<HashMap<String, NzbEntry>>,
    pub pool: Arc<NntpPool>,
    pub cache: Arc<SegmentCache>,
}

impl NzbManager {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            activity: prewarm::Activity::default(),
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
        } else if files
            .iter()
            .any(|f| is_video(&f.name) && has_sample_token(&f.name))
            && !files.iter().any(|f| {
                !is_video(&f.name)
                    && archive_type_of(&f.name).is_none()
                    && !diag::is_recovery_file(&f.name)
            })
        {
            // Only sample clips (or nothing playable): not a usable release.
            files.retain(|f| is_video(&f.name) && !has_sample_token(&f.name));
        } else {
            // Obfuscated post: names do not say what the files are. Keep them
            // (largest first) so /nzb/stream can identify volumes by content.
            files.retain(|f| {
                !diag::is_recovery_file(&f.name) || f.name.to_ascii_lowercase().ends_with(".par2")
            });
            files.sort_by_key(|f| std::cmp::Reverse(f.estimated_size));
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
            // Stored 7z/zip entries can be streamed by range from /nzb/stream;
            // it falls back to the extract path for compressed entries.
            if kind == "7zip" || kind == "zip" {
                all_files.sort_by_key(|f| {
                    let n = &f.name;
                    n.rsplit('.')
                        .next()
                        .and_then(|x| x.parse::<u64>().ok())
                        .unwrap_or(if kind == "zip" { 99999 } else { 0 })
                });
            }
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
            if kind == "7zip" || kind == "zip" {
                format!(
                    "/nzb/stream/{}/{}",
                    key,
                    crate::lz::encode(&all_files[0].name)
                )
            } else {
                format!("/{}/stream?key={}", kind, key)
            }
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

/// 422 for an archive that cannot be streamed, with a machine-readable reason
/// in the ` + "`x-archive-reason`" + String.raw` header.
fn archive_error(reason: &'static str, msg: impl Into<String>) -> Response {
    let mut r = (StatusCode::UNPROCESSABLE_ENTITY, msg.into()).into_response();
    r.headers_mut()
        .insert("x-archive-reason", header::HeaderValue::from_static(reason));
    r
}

/// Stream a stored entry of an NZB-backed 7z/zip archive by byte range. When the
/// selected entry is compressed or encrypted, redirect to the existing
/// download-and-extract archive path.
#[allow(clippy::too_many_arguments)]
async fn stream_container(
    app: &Shared,
    entry: &NzbEntry,
    key: &str,
    kind: container::ContainerKind,
    file: &NzbFile,
    method: &Method,
    headers: &HeaderMap,
    q: &str,
) -> Response {
    let aff = Some(&entry.preferred_provider);
    let label = if kind == container::ContainerKind::SevenZ {
        "7zip"
    } else {
        "zip"
    };
    let mut vols: Vec<NzbFile> = entry
        .files
        .iter()
        .filter(|f| archive_type_of(&f.name) == Some(label))
        .cloned()
        .collect();
    if vols.is_empty() {
        if kind == container::ContainerKind::SevenZ {
            let d = volumes::discover(app, &entry.servers, &entry.files, aff).await;
            vols = d.sevenz;
        }
        if vols.is_empty() {
            vols.push(file.clone());
        }
    }
    vols.sort_by_key(|f| {
        f.name
            .rsplit('.')
            .next()
            .and_then(|x| x.parse::<u64>().ok())
            .unwrap_or(if label == "zip" { 99999 } else { 0 })
    });
    let joined = match container::Joined::open(app, &entry.servers, vols.clone(), aff).await {
        Ok(j) => j,
        Err(_) => {
            return archive_error(
                "unsupported-archive",
                format!("{} archive cannot be streamed on demand", kind.label()),
            );
        }
    };
    let mut reader = container::BlockingJoined::new(
        joined.clone(),
        app.clone(),
        entry.servers.clone(),
        Some(entry.preferred_provider.clone()),
    );
    let parsed = tokio::task::spawn_blocking(move || match kind {
        container::ContainerKind::SevenZ => container::parse_7z_reader(&mut reader),
        container::ContainerKind::Zip => container::parse_zip_reader(&mut reader),
    })
    .await
    .unwrap_or_else(|e| Err(e.to_string()));
    let info = match parsed {
        Ok(i) => i,
        Err(e) if e == "encrypted 7z headers" => {
            return archive_error("encrypted-archive", e);
        }
        Err(e) => return archive_error("archive-parse-failed", e),
    };
    let idx_q = query_str(q, &["fileIdx"]).and_then(|s| s.parse::<usize>().ok());
    let must = query_str(q, &["fileMustInclude"]);
    let Some(sel) = container::pick_container_entry(&info.entries, idx_q, must.as_deref()) else {
        return archive_error("no-playable-file", "archive contains no playable file");
    };
    let target = info.entries[sel].clone();
    if !target.stored && crate::disc::detect::is_disc_extension(&target.name) {
        return crate::disc::DiscError::CompressedArchive(
            "disc image is inside a compressed archive and cannot be streamed on demand".into(),
        )
        .into_response();
    }
    if !target.stored || target.encrypted || info.header_encrypted {
        // Compressed or encrypted: keep the existing extract behaviour.
        register_extract_archive(app, key, label, &vols, headers).await;
        let mut loc = format!("/{}/stream?key={}", label, key);
        if let Some(i) = idx_q {
            loc.push_str(&format!("&fileIdx={}", i));
        }
        return axum::response::Redirect::temporary(&loc).into_response();
    }
    let ct = mime_for_name(&target.name);
    let total = target.size;
    let base = target.offset;
    let app_c = app.clone();
    let servers_c = entry.servers.clone();
    let aff_c = entry.preferred_provider.clone();
    build_range_response(method, headers, total, ct, move |start, end| {
        container_body(
            joined,
            app_c,
            servers_c,
            base + start,
            end - start + 1,
            aff_c,
        )
    })
}

async fn register_extract_archive(
    app: &Shared,
    key: &str,
    kind: &str,
    vols: &[NzbFile],
    headers: &HeaderMap,
) {
    let host = headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .filter(|h| !h.is_empty() && !h.contains('/') && !h.contains(' '))
        .map(str::to_string)
        .unwrap_or_else(|| format!("127.0.0.1:{}", app.cfg.port));
    let parts: Vec<String> = vols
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
    app.archives
        .keys
        .lock()
        .await
        .entry(key.to_string())
        .or_insert(crate::archives::ArchiveEntry {
            archive_type: kind.to_string(),
            urls: parts,
            compressed: true,
            touched: Instant::now(),
        });
}

fn container_body(
    joined: container::Joined,
    app: Shared,
    servers: Vec<NntpServerCfg>,
    start: u64,
    len: u64,
    affinity: Arc<std::sync::atomic::AtomicUsize>,
) -> Body {
    let s = futures_util::stream::unfold((start, len), move |(pos, remaining)| {
        let joined = joined.clone();
        let app = app.clone();
        let servers = servers.clone();
        let affinity = affinity.clone();
        async move {
            if remaining == 0 {
                return None;
            }
            let want = remaining.min(4 * 1024 * 1024) as usize;
            match joined
                .read(&app, &servers, pos, want, Some(&affinity))
                .await
            {
                Ok(b) if !b.is_empty() => {
                    let n = b.len() as u64;
                    Some((
                        Ok::<_, std::io::Error>(axum::body::Bytes::from(b)),
                        (pos + n, remaining.saturating_sub(n)),
                    ))
                }
                Ok(_) => Some((
                    Err(std::io::Error::other("unexpected end of archive")),
                    (pos, 0),
                )),
                Err(e) => Some((Err(std::io::Error::other(e)), (pos, 0))),
            }
        }
    });
    Body::from_stream(s)
}

/// Start offset of a satisfiable Range request, if any.
fn requested_range_start(headers: &HeaderMap, total: u64) -> Option<u64> {
    let rh = headers.get(header::RANGE).and_then(|v| v.to_str().ok())?;
    parse_range(rh, total).map(|(s, _)| s)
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

const MAX_CHECK_SAMPLES: usize = 100;

fn default_check_samples() -> usize {
    std::env::var("STREMIO_RS_NZB_CHECK_SAMPLES")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(20)
        .clamp(1, MAX_CHECK_SAMPLES)
}

/// Segments in playback order: the main video, or the RAR volumes from the first.
fn playback_segments(files: &[NzbFile], idx: usize) -> Vec<&NzbSegment> {
    if archive_type_of(&files[idx].name) == Some("rar") {
        let mut vols: Vec<&NzbFile> = files
            .iter()
            .filter(|f| archive_type_of(&f.name) == Some("rar") && !f.segments.is_empty())
            .collect();
        vols.sort_by_key(|f| rar_volume_sort_key(&f.name));
        if !vols.is_empty() {
            return vols.into_iter().flat_map(|f| f.segments.iter()).collect();
        }
    }
    files[idx].segments.iter().collect()
}

fn pick_sample_message_ids(
    files: &[NzbFile],
    sample_limit: usize,
) -> Result<Vec<String>, &'static str> {
    let idx = match pick_playback_file(files) {
        PlaybackPick::Index(i) => i,
        PlaybackPick::OnlySample => return Err("sample-only"),
        PlaybackPick::Nothing => return Err("no-video"),
    };
    let segs: Vec<&NzbSegment> = playback_segments(files, idx)
        .into_iter()
        .filter(|s| !s.message_id.is_empty())
        .collect();
    if segs.is_empty() {
        return Err("no-segments");
    }
    let count = sample_limit.clamp(1, MAX_CHECK_SAMPLES).min(segs.len());
    let mut mids: Vec<String> = Vec::with_capacity(count);
    for i in 0..count {
        let pos = if count == 1 {
            0
        } else {
            i * (segs.len() - 1) / (count - 1)
        };
        let mid = &segs[pos].message_id;
        if !mids.contains(mid) {
            mids.push(mid.clone());
        }
    }
    Ok(mids)
}

#[derive(Default)]
struct CheckCounts {
    present: usize,
    missing: usize,
    errors: usize,
    early_stopped: bool,
    timed_out: bool,
}

/// Check one pipelined batch and forward unavailable articles to the next
/// provider as soon as they are reported, without waiting for the rest of the batch.
fn check_provider_pipeline(
    pool: Arc<NntpPool>,
    servers: Arc<Vec<NntpServerCfg>>,
    provider: usize,
    pending: Vec<(String, bool)>,
    stop: Arc<std::sync::atomic::AtomicBool>,
    tx: tokio::sync::mpsc::UnboundedSender<Option<bool>>,
) -> futures_util::future::BoxFuture<'static, ()> {
    Box::pin(async move {
        if pending.is_empty()
            || provider >= servers.len()
            || stop.load(std::sync::atomic::Ordering::Acquire)
        {
            return;
        }
        let ids: Vec<String> = pending.iter().map(|(m, _)| m.clone()).collect();
        let (report_tx, mut report_rx) =
            tokio::sync::mpsc::unbounded_channel::<(usize, Result<bool, String>)>();
        let stop_pipe = stop.clone();
        let pipeline = async {
            let mut report = |i, r| {
                let _ = report_tx.send((i, r));
            };
            pool.stat_pipeline_cancellable(&servers[provider], &ids, Some(&stop_pipe), &mut report)
                .await;
            drop(report_tx);
        };
        let failover = async {
            use futures_util::StreamExt;
            // Run backup checks concurrently so a slow backup lookup does not
            // delay forwarding other missing articles.
            let mut backups = futures_util::stream::FuturesUnordered::new();
            let mut closed = false;
            loop {
                if closed && backups.is_empty() {
                    break;
                }
                let first = tokio::select! {
                    msg = report_rx.recv(), if !closed => match msg {
                        Some(m) => m,
                        None => {
                            closed = true;
                            continue;
                        }
                    },
                    Some(()) = backups.next(), if !backups.is_empty() => continue,
                };
                let mut next = Vec::new();
                let mut current = Some(first);
                while let Some((i, r)) = current.take() {
                    match r {
                        Ok(true) => {
                            let _ = tx.send(Some(true));
                        }
                        other => {
                            let saw_error = pending[i].1 || other.is_err();
                            if provider + 1 == servers.len() {
                                let _ = tx.send(if saw_error { None } else { Some(false) });
                            } else {
                                next.push((pending[i].0.clone(), saw_error));
                            }
                        }
                    }
                    current = report_rx.try_recv().ok();
                }
                if !next.is_empty() && !stop.load(std::sync::atomic::Ordering::Acquire) {
                    backups.push(check_provider_pipeline(
                        pool.clone(),
                        servers.clone(),
                        provider + 1,
                        next,
                        stop.clone(),
                        tx.clone(),
                    ));
                }
            }
        };
        tokio::join!(pipeline, failover);
    })
}

/// Some providers answer pipelined STAT commands one at a time. Spread small
/// pipelines across pooled connections, leaving half of the pool for playback.
fn check_workers(total: usize, max_conns: usize) -> usize {
    let max = max_conns.clamp(1, 32);
    let cap = (max / 2).clamp(1, 10);
    let desired = total.div_ceil(2);
    desired.min(cap).min(total).max(1)
}

async fn check_articles(
    pool: Arc<NntpPool>,
    servers: Arc<Vec<NntpServerCfg>>,
    mids: Vec<String>,
    deadline: Duration,
) -> CheckCounts {
    let total = mids.len();
    let max_conns = servers.first().map(|s| s.max_conns).unwrap_or(1);
    let workers = check_workers(total, max_conns);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Option<bool>>();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut tasks = tokio::task::JoinSet::new();
    for w in 0..workers {
        let batch: Vec<String> = mids.iter().skip(w).step_by(workers).cloned().collect();
        let pool = pool.clone();
        let servers = servers.clone();
        let stop = stop.clone();
        let tx = tx.clone();
        tasks.spawn(async move {
            let pending = batch.into_iter().map(|m| (m, false)).collect();
            check_provider_pipeline(pool, servers, 0, pending, stop, tx).await;
        });
    }
    drop(tx);

    let mut c = CheckCounts::default();
    let result = tokio::time::timeout(deadline, async {
        let mut received = 0usize;
        while let Some(r) = rx.recv().await {
            received += 1;
            match r {
                Some(true) => c.present += 1,
                Some(false) => {
                    c.missing += 1;
                    c.early_stopped = received < total;
                    break;
                }
                None => c.errors += 1,
            }
            if received == total {
                break;
            }
        }
    })
    .await;
    if result.is_err() {
        c.timed_out = true;
    }
    // Signal workers to stop; let them briefly drain small in-flight STAT batches
    // in the background so clean connections return to the pool instead of churning.
    stop.store(true, std::sync::atomic::Ordering::Release);
    if !tasks.is_empty() {
        tokio::spawn(async move {
            let _ = tokio::time::timeout(Duration::from_secs(2), async {
                while tasks.join_next().await.is_some() {}
            })
            .await;
            tasks.abort_all();
        });
    }
    if c.missing == 0 {
        c.errors = total - c.present;
    }
    c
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
    let mut sample_limit: usize = default_check_samples();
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

    let started = Instant::now();
    let deadline = Duration::from_millis(timeout_ms.clamp(500, 15_000));
    let requested = mids.len();
    let providers = servers.len();
    let CheckCounts {
        present,
        missing,
        errors,
        early_stopped,
        timed_out,
    } = check_articles(
        app.nzb.pool.clone(),
        Arc::new(servers.clone()),
        mids,
        deadline,
    )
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

    let archive = if timed_out {
        None
    } else {
        let left = deadline.saturating_sub(started.elapsed());
        tokio::time::timeout(
            left.max(Duration::from_millis(1500)),
            classify_archive(&app, &servers, &files),
        )
        .await
        .ok()
        .flatten()
    };
    let mut out = json!({
        "available": available,
        "reason": reason,
        "checked": checked,
        "requested": requested,
        "present": present,
        "missing": missing,
        "errors": errors,
        "earlyStopped": early_stopped,
        "timedOut": timed_out,
        "elapsedMs": started.elapsed().as_millis() as u64,
        "providers": providers,
    });
    if let Some(a) = archive {
        out["archive"] = a;
    }
    Json(out).into_response()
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
    let playback_start = (method == Method::GET).then(|| prewarm::PlaybackStart::new(&app.0.nzb));
    let mut response = diag::DIAG
        .scope(
            std::sync::Mutex::new(diag::Diag::default()),
            diag::run(nzb_stream_inner(app, key_opt, q, method, headers)),
        )
        .await;
    drop(playback_start);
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
            match stream::fetch_first(
                &app,
                &entry.servers,
                &seg.message_id,
                Some(&entry.preferred_provider),
            )
            .await
            {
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
    // Obfuscated 7z multi-volume set: the selected file may be a later part,
    // which carries no signature. Look for the first volume by content.
    if !raw_mode
        && archive_kind.is_none()
        && detected_mime.is_none()
        && !is_video(&file.name)
        && !entry
            .files
            .iter()
            .any(|f| archive_type_of(&f.name).is_some() || is_video(&f.name))
    {
        let d = volumes::discover(
            &app,
            &entry.servers,
            &entry.files,
            Some(&entry.preferred_provider),
        )
        .await;
        if !d.sevenz.is_empty() {
            archive_kind = Some("7zip");
        } else if !d.zip.is_empty() {
            archive_kind = Some("zip");
        }
    }
    if !raw_mode {
        if let Some(kind @ ("7zip" | "zip")) = archive_kind {
            let ck = if kind == "7zip" {
                container::ContainerKind::SevenZ
            } else {
                container::ContainerKind::Zip
            };
            return stream_container(&app, &entry, &key, ck, file, &method, &headers, &q).await;
        }
        if let Some(kind @ ("tar" | "tgz")) = archive_kind {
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
                let mut obfuscated = false;
                if rar_vols.len() > 1 {
                    // Group named volumes by set; keep the set of the requested file.
                    if let Some(set) = parser::rar_set_key(&file.name) {
                        rar_vols.retain(|f| {
                            parser::rar_set_key(&f.name).as_deref() == Some(set.as_str())
                        });
                    } else if let Some(set) =
                        rar_vols.first().and_then(|f| parser::rar_set_key(&f.name))
                    {
                        rar_vols.retain(|f| {
                            parser::rar_set_key(&f.name).as_deref() == Some(set.as_str())
                        });
                    }
                    rar_vols.sort_by_key(|f| rar_volume_sort_key(&f.name));
                    let names: Vec<String> = rar_vols.iter().map(|f| f.name.clone()).collect();
                    if let Some(reason) = parser::named_rar_gap(&names) {
                        return archive_error("incomplete-rar-set", reason);
                    }
                } else if archive_type_of(&file.name) != Some("rar") {
                    // Obfuscated names: find the volumes by their content.
                    let d = volumes::discover(
                        &app,
                        &entry.servers,
                        &entry.files,
                        Some(&entry.preferred_provider),
                    )
                    .await;
                    if let Some(reason) = d.rar_unordered {
                        return archive_error("rar-order-unknown", reason);
                    }
                    if d.rar.len() > 1 {
                        rar_vols = d.rar;
                        obfuscated = true;
                    }
                }
                match probe_rar_archive(
                    &app,
                    &entry.servers,
                    rar_vols,
                    Some(&entry.preferred_provider),
                )
                .await
                {
                    Ok(arc) => {
                        diag::selected();
                        arc.obfuscated
                            .store(obfuscated, std::sync::atomic::Ordering::Relaxed);
                        *entry.rar_archive.lock().await = Some(arc.clone());
                        arc
                    }
                    Err(RarProbeError::CompressedDisc(msg)) => {
                        return crate::disc::DiscError::CompressedArchive(msg).into_response();
                    }
                    Err(RarProbeError::Unsupported(msg)) => {
                        return archive_error("unsupported-archive", msg);
                    }
                    Err(RarProbeError::Incomplete(msg)) => {
                        return archive_error("incomplete-rar-set", msg);
                    }
                    Err(e) => {
                        return (StatusCode::BAD_GATEWAY, e.to_string()).into_response();
                    }
                }
            }
        };
        let ct = mime_for_name(&rar_arc.inner_name);
        let total = rar_arc.total_size;
        if let Some(start) = requested_range_start(&headers, total) {
            if let Err(e) = rar_arc
                .preflight(&app, &entry.servers, start, Some(&entry.preferred_provider))
                .await
            {
                if e.starts_with("incomplete RAR set") {
                    return archive_error("incomplete-rar-set", e);
                }
            }
        }
        let app_c = app.clone();
        let servers_c = entry.servers.clone();
        let aff_c = entry.preferred_provider.clone();
        return build_range_response(&method, &headers, total, ct, move |start, end| {
            rar_arc.stream_range(app_c, servers_c, start, end, aff_c)
        });
    }

    // Direct file on-demand streaming.
    let meta = {
        let cached = entry.file_metas.lock().await.get(&file_idx).cloned();
        if let Some(m) = cached {
            m
        } else {
            match probe_file(&app, &entry.servers, file, Some(&entry.preferred_provider)).await {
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
    let aff_c = entry.preferred_provider.clone();
    build_range_response(&method, &headers, total, ct, move |start, end| {
        stream_file_range(app_c, servers_c, file_c, meta, start, end, aff_c)
    })
}

/// Archive classification for the availability check. Best effort: returns
/// None when the NZB is not an archive or the headers cannot be read in time.
pub(super) async fn classify_archive(
    app: &Shared,
    servers: &[NntpServerCfg],
    files: &[NzbFile],
) -> Option<Value> {
    let named_rar: Vec<NzbFile> = {
        let mut v: Vec<NzbFile> = files
            .iter()
            .filter(|f| archive_type_of(&f.name) == Some("rar"))
            .cloned()
            .collect();
        v.sort_by_key(|f| rar_volume_sort_key(&f.name));
        v
    };
    let named_7z: Vec<NzbFile> = files
        .iter()
        .filter(|f| archive_type_of(&f.name) == Some("7zip"))
        .cloned()
        .collect();
    let named_zip: Vec<NzbFile> = files
        .iter()
        .filter(|f| archive_type_of(&f.name) == Some("zip"))
        .cloned()
        .collect();

    if !named_rar.is_empty() {
        let names: Vec<String> = named_rar.iter().map(|f| f.name.clone()).collect();
        let gap = parser::named_rar_gap(&names);
        return classify_rar(app, servers, &named_rar, false, gap).await;
    }
    if !named_7z.is_empty() || !named_zip.is_empty() {
        let (kind, mut vols) = if !named_7z.is_empty() {
            (container::ContainerKind::SevenZ, named_7z)
        } else {
            (container::ContainerKind::Zip, named_zip)
        };
        vols.sort_by_key(|f| {
            f.name
                .rsplit('.')
                .next()
                .and_then(|x| x.parse::<u64>().ok())
                .unwrap_or(0)
        });
        return classify_container(app, servers, kind, vols).await;
    }
    // Obfuscated: look at content.
    let d = volumes::discover(app, servers, files, None).await;
    if !d.rar.is_empty() {
        return classify_rar(app, servers, &d.rar, true, None).await;
    }
    if let Some(reason) = d.rar_unordered {
        return Some(json!({
            "format": "rar",
            "obfuscated": true,
            "complete": false,
            "reason": reason,
        }));
    }
    if !d.sevenz.is_empty() {
        return classify_container(app, servers, container::ContainerKind::SevenZ, d.sevenz).await;
    }
    if !d.zip.is_empty() {
        return classify_container(app, servers, container::ContainerKind::Zip, d.zip).await;
    }
    None
}

async fn classify_rar(
    app: &Shared,
    servers: &[NntpServerCfg],
    vols: &[NzbFile],
    obfuscated: bool,
    gap: Option<String>,
) -> Option<Value> {
    let meta = stream::probe_file(app, servers, &vols[0], None)
        .await
        .ok()?;
    let hdr = stream::read_bytes_at(app, servers, &vols[0], &meta, 0, 64 * 1024, None)
        .await
        .ok()?;
    let Ok(parsed) = rar::parse_volume(&hdr) else {
        // RAR5 with encrypted headers starts with an encryption header (type 4).
        if hdr.starts_with(b"Rar!\x1a\x07\x01\x00") && rar::rar5_headers_encrypted(&hdr) {
            return Some(json!({
                "format": "rar5",
                "encrypted": true,
                "volumes": vols.len(),
                "streamable": false,
            }));
        }
        return None;
    };
    let format = match parsed.format {
        rar::RarFormat::Rar4 => "rar4",
        rar::RarFormat::Rar5 => "rar5",
    };
    let target = parsed
        .entries
        .iter()
        .filter(|e| is_video(&e.name) && !has_sample_token(&e.name))
        .max_by_key(|e| e.unp_size)
        .or_else(|| {
            parsed
                .entries
                .iter()
                .filter(|e| !has_sample_token(&e.name))
                .max_by_key(|e| e.unp_size)
        });
    let nested = parsed
        .entries
        .iter()
        .any(|e| matches!(archive_type_of(&e.name), Some("rar" | "7zip" | "zip")));
    let stored = target.map(|t| t.stored).unwrap_or(false);
    let encrypted = target.map(|t| t.encrypted).unwrap_or(false);
    let mut complete = gap.is_none() && parsed.info.first;
    let mut reason = gap;
    if vols.len() == 1 && target.is_some_and(|t| t.split_after) {
        complete = false;
        reason.get_or_insert_with(|| "incomplete RAR set: later volumes are missing".into());
    }
    if !parsed.info.first {
        reason.get_or_insert_with(|| "incomplete RAR set: the first volume is missing".into());
    }
    Some(json!({
        "format": format,
        "stored": stored,
        "compressed": !stored,
        "encrypted": encrypted,
        "solid": parsed.info.solid,
        "nested": nested,
        "sevenZStored": false,
        "volumes": vols.len(),
        "complete": complete,
        "reason": reason,
        "obfuscated": obfuscated,
        "innerName": target.map(|t| t.name.clone()),
        "innerSize": target.map(|t| t.unp_size),
        "streamable": stored && !encrypted && complete,
    }))
}

async fn classify_container(
    app: &Shared,
    servers: &[NntpServerCfg],
    kind: container::ContainerKind,
    vols: Vec<NzbFile>,
) -> Option<Value> {
    let n = vols.len();
    let joined = container::Joined::open(app, servers, vols, None)
        .await
        .ok()?;
    let mut reader = container::BlockingJoined::new(joined, app.clone(), servers.to_vec(), None);
    let parsed = tokio::task::spawn_blocking(move || match kind {
        container::ContainerKind::SevenZ => container::parse_7z_reader(&mut reader),
        container::ContainerKind::Zip => container::parse_zip_reader(&mut reader),
    })
    .await
    .ok()?;
    let info = match parsed {
        Ok(i) => i,
        Err(e) if e == "encrypted 7z headers" => {
            return Some(json!({
                "format": kind.label(),
                "encrypted": true,
                "volumes": n,
                "streamable": false,
            }));
        }
        Err(_) => return None,
    };
    let sel = container::pick_container_entry(&info.entries, None, None);
    let target = sel.map(|i| info.entries[i].clone());
    let stored = target.as_ref().map(|t| t.stored).unwrap_or(false);
    let encrypted = info.encrypted();
    Some(json!({
        "format": kind.label(),
        "stored": stored,
        "compressed": !stored,
        "encrypted": encrypted,
        "solid": info.solid,
        "nested": info.nested,
        "sevenZStored": kind == container::ContainerKind::SevenZ && stored && !encrypted,
        "volumes": n,
        "complete": true,
        "reason": Value::Null,
        "obfuscated": false,
        "innerName": target.as_ref().map(|t| t.name.clone()),
        "innerSize": target.as_ref().map(|t| t.size),
        "streamable": stored && !encrypted,
    }))
}
pub(crate) use parser::has_sample_token as has_sample_token_pub;
#[cfg(test)]
mod archive_tests;
