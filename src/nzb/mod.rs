//! Native Usenet / NZB streaming engine for stremio-rs.
//!
//! Routes:
//!   - GET/POST /nzb/create
//!   - GET/POST /nzb/create/:createKey
//!   - GET/HEAD /nzb/stream?key=...&fileIdx=...
//!   - GET/HEAD /nzb/stream/:key/:fileName

mod nntp;
mod parser;
#[cfg(test)]
mod tests;

use axum::{
    body::{Body, Bytes},
    extract::{Path as AxPath, RawQuery, State},
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::Mutex;

use crate::{query_str, query_url, Shared};
use nntp::fetch_file_bytes;
pub use parser::parse_nzb_xml;
use parser::{archive_type_of, is_video, nzb_urls, parse_servers_from_json};

const NZB_MAX_ENTRIES: usize = 64;
const NZB_ENTRY_TTL: Duration = Duration::from_secs(1800);
const NZB_SEG_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct NntpServerCfg {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub pass: String,
    pub tls: bool,
    #[allow(dead_code)]
    pub max_conns: usize,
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
    pub touched: Instant,
}

pub struct NzbManager {
    pub entries: Mutex<HashMap<String, NzbEntry>>,
    pub seg_cache: Mutex<HashMap<String, Bytes>>,
}

impl NzbManager {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            entries: Mutex::new(HashMap::new()),
            seg_cache: Mutex::new(HashMap::new()),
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

    pub async fn cache_segment(&self, key: String, data: Bytes) {
        let mut cache = self.seg_cache.lock().await;
        let total: usize = cache.values().map(|b| b.len()).sum();
        if total.saturating_add(data.len()) > NZB_SEG_CACHE_MAX_BYTES {
            cache.clear();
        }
        if data.len() <= NZB_SEG_CACHE_MAX_BYTES {
            cache.insert(key, data);
        }
    }

    pub async fn evict_idle(&self) {
        let mut map = self.entries.lock().await;
        map.retain(|_, e| e.touched.elapsed() < NZB_ENTRY_TTL);
    }
}

async fn create_compressed(
    app: &Shared,
    payload: crate::lz::LzPayload,
    headers: &HeaderMap,
) -> Response {
    let data = &payload.data;
    let urls = nzb_urls(data);
    if !data.get("servers").map(crate::lz::truthy).unwrap_or(false) {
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
    let servers = parse_servers_from_json(data);
    if servers.is_empty() {
        return crate::lz::error("Cannot parse JSON data, err 3");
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
        let Ok(txt) = resp.text().await else { continue };
        let mut files = parse_nzb_xml(&txt);
        let archives: Vec<_> = files
            .iter()
            .filter(|f| archive_type_of(&f.name).is_some())
            .cloned()
            .collect();
        if !archives.is_empty() {
            files = archives;
        } else {
            files.retain(|f| is_video(&f.name));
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
            all_files.sort_by_key(|f| {
                let n = f.name.to_ascii_lowercase();
                let re = parser::part_regex();
                re.captures(&n)
                    .and_then(|c| c[1].parse::<u64>().ok())
                    .unwrap_or(0)
            });
        } else {
            all_files.sort_by_key(|f| {
                let n = &f.name;
                n.rsplit('.')
                    .next()
                    .and_then(|x| x.parse::<u64>().ok())
                    .unwrap_or(if kind == "zip" { 99999 } else { 0 })
            });
        }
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
    } else {
        format!("/nzb/stream/{}/{}", key, crate::lz::encode(&first.name))
    };
    app.nzb.entries.lock().await.insert(
        key,
        NzbEntry {
            files: all_files,
            servers,
            touched: Instant::now(),
        },
    );
    crate::lz::redirect(&location)
}

fn parse_range(hdr: &str, total: u64) -> Option<(u64, u64)> {
    if total == 0 {
        return None;
    }
    let spec = hdr.strip_prefix("bytes=")?.split(',').next()?.trim();
    let (a, b) = spec.split_once('-')?;
    if a.is_empty() {
        let suf: u64 = b.parse().ok()?;
        if suf == 0 {
            return None;
        }
        return Some((total.saturating_sub(suf), total - 1));
    }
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
        return None;
    }
    Some((start, end))
}

fn mime_for_name(name: &str) -> &'static str {
    let l = name.to_ascii_lowercase();
    if l.ends_with(".mp4") || l.ends_with(".m4v") {
        "video/mp4"
    } else if l.ends_with(".mkv") {
        "video/x-matroska"
    } else if l.ends_with(".avi") {
        "video/x-msvideo"
    } else if l.ends_with(".webm") {
        "video/webm"
    } else if l.ends_with(".ts") {
        "video/mp2t"
    } else if l.ends_with(".txt") {
        "text/plain; charset=utf-8"
    } else {
        "application/octet-stream"
    }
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
                    if let Ok(txt) = resp.text().await {
                        nzb_xml = txt;
                    }
                }
            }
        }
    } else if !body.is_empty() {
        let s = String::from_utf8_lossy(&body);
        if s.contains("<nzb") || s.contains("<file") {
            nzb_xml = s.into_owned();
        }
    }
    if nzb_xml.is_empty() {
        if let Some(u) = query_url(&q, &["nzbUrl", "url"]) {
            if let Ok(resp) = app.relay_client.get(&u).send().await {
                if resp.status().is_success() {
                    if let Ok(txt) = resp.text().await {
                        nzb_xml = txt;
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
    app.nzb.entries.lock().await.insert(
        key.clone(),
        NzbEntry {
            files,
            servers,
            touched: Instant::now(),
        },
    );
    Json(json!({ "key": key, "files": file_list })).into_response()
}

pub async fn nzb_stream(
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

    let file_idx: usize = query_str(&q, &["fileIdx"])
        .and_then(|s| s.parse().ok())
        .or_else(|| {
            req_name.as_deref().and_then(|n| {
                entry
                    .files
                    .iter()
                    .position(|f| f.name.eq_ignore_ascii_case(n))
            })
        })
        .unwrap_or_else(|| {
            entry
                .files
                .iter()
                .enumerate()
                .max_by_key(|(_, f)| f.estimated_size)
                .map(|(i, _)| i)
                .unwrap_or(0)
        });

    let Some(file) = entry.files.get(file_idx) else {
        return (StatusCode::NOT_FOUND, "file index out of range").into_response();
    };

    let data: Bytes = match fetch_file_bytes(&app, &entry, file).await {
        Ok(d) => Bytes::from(d),
        Err(e) => return (StatusCode::BAD_GATEWAY, e).into_response(),
    };
    let out_name = file.name.clone();

    let lower = out_name.to_ascii_lowercase();
    if (lower.ends_with(".rar") || lower.ends_with(".7z"))
        && query_str(&q, &["raw"]).as_deref() != Some("1")
    {
        let work = app.cfg.cache.join("nzb_work").join(&key);
        let _ = tokio::fs::create_dir_all(&work).await;
        let arc_path = work.join(&out_name);
        if tokio::fs::write(&arc_path, &data).await.is_ok() {
            if let Ok((extracted_path, extracted_name)) =
                crate::archives::extract_7z_or_rar_pub(&arc_path, &work, None, None).await
            {
                if let Ok(meta) = tokio::fs::metadata(&extracted_path).await {
                    let total = meta.len();
                    let ct = mime_for_name(&extracted_name);
                    let range_hdr = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
                    let (status, start, end) = if let Some(rh) = range_hdr {
                        match parse_range(rh, total) {
                            Some((s, e)) => (StatusCode::PARTIAL_CONTENT, s, e),
                            None => {
                                let _ = tokio::fs::remove_dir_all(&work).await;
                                return Response::builder()
                                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                                    .header(header::CONTENT_RANGE, format!("bytes */{}", total))
                                    .body(Body::empty())
                                    .unwrap_or_else(|_| {
                                        StatusCode::RANGE_NOT_SATISFIABLE.into_response()
                                    });
                            }
                        }
                    } else {
                        (StatusCode::OK, 0, total.saturating_sub(1))
                    };
                    let len = if total == 0 { 0 } else { end - start + 1 };
                    let mut b = Response::builder()
                        .status(status)
                        .header(header::CONTENT_TYPE, ct)
                        .header(header::ACCEPT_RANGES, "bytes")
                        .header(header::CONTENT_LENGTH, len.to_string());
                    if status == StatusCode::PARTIAL_CONTENT {
                        b = b.header(
                            header::CONTENT_RANGE,
                            format!("bytes {}-{}/{}", start, end, total),
                        );
                    }
                    if method == Method::HEAD {
                        let _ = tokio::fs::remove_dir_all(&work).await;
                        return b
                            .body(Body::empty())
                            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
                    }
                    if let Ok(mut f) = tokio::fs::File::open(&extracted_path).await {
                        // On Linux, unlinking while the file descriptor is open frees the temp dir immediately
                        // while allowing zero-copy streaming from the open fd.
                        let _ = tokio::fs::remove_dir_all(&work).await;
                        if f.seek(std::io::SeekFrom::Start(start)).await.is_ok() {
                            let stream = tokio_util::io::ReaderStream::new(f.take(len));
                            return b.body(Body::from_stream(stream)).unwrap_or_else(|_| {
                                StatusCode::INTERNAL_SERVER_ERROR.into_response()
                            });
                        }
                    }
                }
            }
        }
        let _ = tokio::fs::remove_dir_all(&work).await;
    }

    let total = data.len() as u64;
    let ct = mime_for_name(&out_name);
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
        .header(header::CONTENT_TYPE, ct)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, len.to_string());
    if status == StatusCode::PARTIAL_CONTENT {
        b = b.header(
            header::CONTENT_RANGE,
            format!("bytes {}-{}/{}", start, end, total),
        );
    }
    if method == Method::HEAD {
        return b
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }
    let slice = if total == 0 {
        Bytes::new()
    } else {
        data.slice(start as usize..=end as usize)
    };
    b.body(Body::from(slice))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
