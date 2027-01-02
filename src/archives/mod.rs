//! Native archive streaming engine for stremio-rs:
//!   - ZIP  (/zip/create, /zip/stream)
//!   - TAR  (/tar/create, /tar/stream)
//!   - TGZ  (/tgz/create, /tgz/stream)
//!   - RAR  (/rar/create, /rar/stream) via 7zz / 7z / unrar
//!   - 7ZIP (/7zip/create, /7zip/stream) via 7zz / 7z

mod extract;
mod stream;

use axum::{
    extract::{Path as AxPath, RawQuery, State},
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::fs::File;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::Mutex;

use crate::{hash_id, percent_decode, query_str, Shared};
use extract::{extract_7z_or_rar, extract_tar_sync, extract_zip_sync, CompatSelect};
pub use stream::parse_byte_range;
use stream::serve_file_with_range;

const ARCHIVE_MAX_ENTRIES: usize = 32;
const ARCHIVE_ENTRY_TTL: Duration = Duration::from_secs(1800);

#[derive(Clone)]
pub struct ArchiveEntry {
    #[allow(dead_code)]
    pub archive_type: String,
    pub urls: Vec<String>,
    /// Created from a compressed Stremio client request.
    pub compressed: bool,
    pub touched: Instant,
}

pub struct ArchiveManager {
    pub keys: Mutex<HashMap<String, ArchiveEntry>>,
}

impl ArchiveManager {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            keys: Mutex::new(HashMap::new()),
        })
    }

    pub async fn insert(&self, key: String, entry: ArchiveEntry) {
        let mut map = self.keys.lock().await;
        if map.len() >= ARCHIVE_MAX_ENTRIES && !map.contains_key(&key) {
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

    pub async fn evict_idle(&self, cache_root: &Path) {
        let expired: Vec<String> = {
            let mut map = self.keys.lock().await;
            let dead: Vec<String> = map
                .iter()
                .filter(|(_, e)| e.touched.elapsed() > ARCHIVE_ENTRY_TTL)
                .map(|(k, _)| k.clone())
                .collect();
            for k in &dead {
                map.remove(k);
            }
            dead
        };
        let arch_dir = cache_root.join("archives");
        for k in expired {
            let _ = tokio::fs::remove_dir_all(arch_dir.join(k)).await;
        }
    }
}

pub(crate) fn is_media_name(name: &str) -> bool {
    let ext = name.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    matches!(
        ext.as_str(),
        "mp4"
            | "m4v"
            | "mkv"
            | "webm"
            | "avi"
            | "mov"
            | "ts"
            | "m2ts"
            | "flv"
            | "wmv"
            | "mpg"
            | "mpeg"
            | "vob"
            | "iso"
            | "img"
            | "bin"
    )
}

fn parse_create_urls(body: &[u8], qs: &str) -> Vec<String> {
    let mut urls = Vec::new();
    if let Ok(Value::Array(arr)) = serde_json::from_slice::<Value>(body) {
        for el in arr {
            if let Some(s) = el.as_str() {
                urls.push(s.to_string());
            } else if let Some(u) = el.get("url").and_then(|v| v.as_str()) {
                urls.push(u.to_string());
            } else if let Some(a) = el.as_array() {
                if let Some(u) = a.first().and_then(|v| v.as_str()) {
                    urls.push(u.to_string());
                }
            }
        }
    }
    if urls.is_empty() {
        if let Some(u) = query_str(qs, &["url", "from"]) {
            urls.push(u);
        }
    }
    urls
}

async fn do_create(
    app: &Shared,
    archive_type: &str,
    explicit_key: Option<String>,
    qs: &str,
    body: &[u8],
) -> Response {
    if let Some(parsed) = crate::lz::parse(qs) {
        let payload = match parsed {
            Ok(p) => p,
            Err(r) => return r,
        };
        return create_compressed(app, archive_type, payload).await;
    }
    let urls = parse_create_urls(body, qs);
    if urls.is_empty() {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            [(header::CONTENT_TYPE, "text/plain")],
            "Cannot parse JSON data, err 1",
        )
            .into_response();
    }
    let key =
        explicit_key.unwrap_or_else(|| hash_id(&format!("{}:{}", archive_type, urls.join("|"))));
    app.archives
        .insert(
            key.clone(),
            ArchiveEntry {
                archive_type: archive_type.to_string(),
                urls,
                compressed: false,
                touched: Instant::now(),
            },
        )
        .await;
    Json(json!({ "key": key })).into_response()
}

pub async fn archive_create(
    State(app): State<Shared>,
    AxPath(archive_type): AxPath<String>,
    RawQuery(q): RawQuery,
    body: axum::body::Bytes,
) -> Response {
    do_create(&app, &archive_type, None, q.as_deref().unwrap_or(""), &body).await
}

pub async fn archive_create_with_key(
    State(app): State<Shared>,
    AxPath((archive_type, create_key)): AxPath<(String, String)>,
    RawQuery(q): RawQuery,
    body: axum::body::Bytes,
) -> Response {
    do_create(
        &app,
        &archive_type,
        Some(create_key),
        q.as_deref().unwrap_or(""),
        &body,
    )
    .await
}

fn volume_order(archive_type: &str, url: &str) -> u64 {
    let (pattern, default) = match archive_type {
        "zip" => (r"(?i)\.z(\d{1,5})$", 99999),
        "7zip" => (r"(?i)\.7z\.(\d{1,5})$", 0),
        "tar" => (r"(?i)\.tar\.(\d{1,5})$", 0),
        "tgz" => (r"\.(\d{1,5})$", 0),
        _ => return 0,
    };
    let path = url.split('?').next().unwrap_or("");
    regex::Regex::new(pattern)
        .ok()
        .and_then(|r| r.captures(path).and_then(|c| c[1].parse().ok()))
        .unwrap_or(default)
}

async fn create_compressed(
    app: &Shared,
    archive_type: &str,
    payload: crate::lz::LzPayload,
) -> Response {
    let data = &payload.data;
    let Some(list) = data
        .get("urls")
        .and_then(|v| v.as_array())
        .filter(|a| !a.is_empty())
    else {
        return crate::lz::error("Cannot parse JSON data, err 3");
    };
    let mut urls = Vec::new();
    for el in list {
        let u = el
            .as_str()
            .or_else(|| el.get("url").and_then(|v| v.as_str()))
            .or_else(|| {
                el.as_array()
                    .and_then(|a| a.first())
                    .and_then(|v| v.as_str())
            });
        match u {
            Some(u) if !u.is_empty() => urls.push(u.to_string()),
            _ => return crate::lz::error("Cannot parse JSON data, err 3"),
        }
    }
    if archive_type != "rar" {
        urls.sort_by_cached_key(|u| volume_order(archive_type, u));
    }
    let mut opts = Vec::new();
    if let Some(v) = data.get("fileMustInclude").filter(|v| crate::lz::truthy(v)) {
        opts.push(format!("\"fileMustInclude\":{}", v));
    }
    if let Some(v) = data
        .get("maxFiles")
        .filter(|v| v.as_f64().map(|n| n > 0.0).unwrap_or(false))
    {
        opts.push(format!("\"maxFiles\":{}", v));
    }
    if let Some(v) = data.get("fileIdx").filter(|v| crate::lz::truthy(v)) {
        let n = v
            .as_f64()
            .or_else(|| v.as_str().and_then(|s| s.parse().ok()));
        if n.map(|n| n > -1.0).unwrap_or(false) {
            opts.push(format!("\"fileIdx\":{}", v));
        }
    }
    {
        let mut keys = app.archives.keys.lock().await;
        keys.entry(payload.key.clone()).or_insert(ArchiveEntry {
            archive_type: archive_type.to_string(),
            urls,
            compressed: true,
            touched: Instant::now(),
        });
    }
    let mut location = format!("/{}/stream?key={}", archive_type, payload.key);
    if !opts.is_empty() {
        location.push_str("&o=");
        location.push_str(&crate::lz::encode(&format!("{{{}}}", opts.join(","))));
    }
    crate::lz::redirect(&location)
}

/// Stream an HTTP(S) or local archive source directly to disk in 64 KiB chunks
/// so multi-gigabyte archives never buffer in RAM.
pub(super) async fn fetch_source_to_file(
    app: &Shared,
    url: &str,
    dst: &Path,
) -> Result<(), String> {
    if let Some(local) = url.strip_prefix("file://") {
        tokio::fs::copy(local, dst)
            .await
            .map_err(|e| e.to_string())?;
        return Ok(());
    }
    if url.starts_with('/') {
        tokio::fs::copy(url, dst).await.map_err(|e| e.to_string())?;
        return Ok(());
    }
    let resp = app
        .relay_client
        .get(url)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("upstream status {}", resp.status()));
    }
    let file = tokio::fs::File::create(dst)
        .await
        .map_err(|e| e.to_string())?;
    let mut writer = BufWriter::with_capacity(64 * 1024, file);
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let bytes = chunk.map_err(|e| e.to_string())?;
        writer.write_all(&bytes).await.map_err(|e| e.to_string())?;
    }
    writer.flush().await.map_err(|e| e.to_string())?;
    Ok(())
}

async fn do_stream(
    app: &Shared,
    archive_type: &str,
    key: &str,
    qs: &str,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let entry = {
        let keys = app.archives.keys.lock().await;
        keys.get(key).cloned()
    };
    let Some(entry) = entry else {
        return (StatusCode::NOT_FOUND, "archive key not found").into_response();
    };
    let Some(src_url) = entry.urls.first().cloned() else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "empty archive urls").into_response();
    };
    let file_idx = query_str(qs, &["fileIdx"]).and_then(|s| s.parse::<usize>().ok());
    let must_include = query_str(qs, &["fileMustInclude"]);
    let compressed_opts: Option<Value> = if let Some(o) = query_str(qs, &["o"]) {
        match serde_json::from_str::<Value>(&o) {
            Ok(v) if v.is_object() => Some(v),
            _ => return (StatusCode::BAD_REQUEST, "invalid archive options").into_response(),
        }
    } else if entry.compressed && file_idx.is_none() && must_include.is_none() {
        Some(json!({}))
    } else {
        None
    };
    let compat = match compressed_opts.as_ref() {
        Some(o) => match CompatSelect::new(o, archive_type) {
            Ok(c) => Some(c),
            Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
        },
        None => None,
    };
    let opts_tag = compressed_opts
        .as_ref()
        .map(|o| o.to_string())
        .unwrap_or_default();

    let work_dir = app
        .cfg
        .cache
        .join("archives")
        .join(format!("{}-{}", archive_type, key));
    let _ = tokio::fs::create_dir_all(&work_dir).await;
    let src_path = work_dir.join(format!("source.{}", archive_type));
    if !src_path.exists() {
        if entry.compressed {
            // Fetch to a temporary file so an incomplete download is never cached.
            let tmp = work_dir.join(format!(
                "source.{}.{}.part",
                archive_type,
                crate::random_token()
            ));
            let result = async {
                let first = File::create(&tmp).await;
                if let Err(e) = first {
                    return Err(e.to_string());
                }
                for (i, u) in entry.urls.iter().enumerate() {
                    if i == 0 {
                        fetch_source_to_file(app, u, &tmp).await?;
                    } else {
                        let part = PathBuf::from(format!("{}.{}", tmp.display(), i));
                        let r = async {
                            fetch_source_to_file(app, u, &part).await?;
                            let mut dst = tokio::fs::OpenOptions::new()
                                .append(true)
                                .open(&tmp)
                                .await
                                .map_err(|e| e.to_string())?;
                            let mut src = File::open(&part).await.map_err(|e| e.to_string())?;
                            tokio::io::copy(&mut src, &mut dst)
                                .await
                                .map_err(|e| e.to_string())?;
                            Ok::<(), String>(())
                        }
                        .await;
                        let _ = tokio::fs::remove_file(&part).await;
                        r?;
                    }
                }
                tokio::fs::rename(&tmp, &src_path)
                    .await
                    .map_err(|e| e.to_string())
            }
            .await;
            if result.is_err() {
                let _ = tokio::fs::remove_file(&tmp).await;
                return (StatusCode::BAD_GATEWAY, "archive fetch error").into_response();
            }
        } else if let Err(e) = fetch_source_to_file(app, &src_url, &src_path).await {
            return (
                StatusCode::BAD_GATEWAY,
                format!("archive fetch error: {}", e),
            )
                .into_response();
        }
    }

    let cache_tag = hash_id(&format!(
        "{}:{}:{}:{}",
        key,
        file_idx.map(|i| i.to_string()).unwrap_or_default(),
        must_include.as_deref().unwrap_or(""),
        opts_tag
    ));
    let meta_path = work_dir.join(format!("{}.name", cache_tag));
    let out_path = work_dir.join(format!("{}.bin", cache_tag));

    if out_path.exists() {
        let name = tokio::fs::read_to_string(&meta_path)
            .await
            .unwrap_or_else(|_| "stream.bin".into());
        return serve_file_with_range(&out_path, &name, &method, &headers).await;
    }

    let extracted_name = match archive_type {
        "zip" => {
            let sp = src_path.clone();
            let op = out_path.clone();
            let mi = must_include.clone();
            let cp = compat.clone();
            match tokio::task::spawn_blocking(move || {
                extract_zip_sync(&sp, &op, file_idx, mi.as_deref(), cp.as_ref())
            })
            .await
            {
                Ok(Ok(n)) => n,
                Ok(Err(e)) => return (StatusCode::INTERNAL_SERVER_ERROR, e).into_response(),
                Err(e) => {
                    return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
                }
            }
        }
        "tar" | "tgz" => {
            let sp = src_path.clone();
            let op = out_path.clone();
            let mi = must_include.clone();
            let cp = compat.clone();
            let gz = archive_type == "tgz";
            match tokio::task::spawn_blocking(move || {
                extract_tar_sync(&sp, &op, gz, file_idx, mi.as_deref(), cp.as_ref())
            })
            .await
            {
                Ok(Ok(n)) => n,
                Ok(Err(e)) => return (StatusCode::INTERNAL_SERVER_ERROR, e).into_response(),
                Err(e) => {
                    return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
                }
            }
        }
        "rar" | "7zip" => {
            match extract_7z_or_rar(
                &src_path,
                &work_dir,
                file_idx,
                must_include.as_deref(),
                compat.as_ref(),
            )
            .await
            {
                Ok((p, n)) => {
                    let _ = tokio::fs::copy(&p, &out_path).await;
                    n
                }
                Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e).into_response(),
            }
        }
        _ => return (StatusCode::BAD_REQUEST, "unsupported archive type").into_response(),
    };
    let _ = tokio::fs::write(&meta_path, &extracted_name).await;
    serve_file_with_range(&out_path, &extracted_name, &method, &headers).await
}

pub async fn archive_stream_query(
    State(app): State<Shared>,
    AxPath(archive_type): AxPath<String>,
    RawQuery(q): RawQuery,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let qs = q.as_deref().unwrap_or("");
    let Some(key) = query_str(qs, &["key"]) else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "No stream key provided").into_response();
    };
    do_stream(&app, &archive_type, &key, qs, method, headers).await
}

pub async fn archive_stream_key(
    State(app): State<Shared>,
    AxPath((archive_type, key, _file_name)): AxPath<(String, String, String)>,
    RawQuery(q): RawQuery,
    method: Method,
    headers: HeaderMap,
) -> Response {
    do_stream(
        &app,
        &archive_type,
        &percent_decode(&key),
        q.as_deref().unwrap_or(""),
        method,
        headers,
    )
    .await
}
