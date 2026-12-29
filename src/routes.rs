//! Native Stage 3 routes for stremio-rs:
//! - GET / (307 redirect to Stremio web shell)
//! - GET /subtitles.vtt, /subtitles.srt, /subtitlesTracks (encoding detection + SRT -> WebVTT)
//! - GET /opensubHash (64-bit OpenSubtitles hash via HTTP Range)
//! - GET /local-addon/* (manifest, catalog, meta, stream)
//! - GET /casting, /casting/* (documented stub — no mDNS/SSDP Chromecast/DLNA stack)
//! - GET /get-https (matches Node when no remote cert is configured)
//! - GET /hwaccel-profiler (checks VAAPI device)
//! - GET/HEAD /proxy, /proxy/* (HTTP stream proxy with Range & optional custom headers)

use axum::{
    body::Body,
    extract::{RawQuery, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use std::path::Path;

use crate::{query_url, Shared};

pub async fn root_redirect() -> Response {
    Response::builder()
        .status(StatusCode::TEMPORARY_REDIRECT)
        .header(header::LOCATION, "https://app.strem.io/shell-v4.4/")
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::TEMPORARY_REDIRECT.into_response())
}

// ---------- /subtitles.vtt, /subtitles.srt, /subtitlesTracks ----------

fn decode_text(bytes: &[u8]) -> String {
    // UTF-8 BOM
    if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        if let Ok(s) = std::str::from_utf8(&bytes[3..]) {
            return s.to_string();
        }
    }
    // UTF-16 LE BOM
    if bytes.starts_with(&[0xFF, 0xFE]) && bytes.len() >= 4 {
        let u16s: Vec<u16> = bytes[2..]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| u16::from_le_bytes([c[0], c[1]]))
            .collect();
        return String::from_utf16_lossy(&u16s);
    }
    // UTF-16 BE BOM
    if bytes.starts_with(&[0xFE, 0xFF]) && bytes.len() >= 4 {
        let u16s: Vec<u16> = bytes[2..]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| u16::from_be_bytes([c[0], c[1]]))
            .collect();
        return String::from_utf16_lossy(&u16s);
    }
    // Valid UTF-8
    if let Ok(s) = std::str::from_utf8(bytes) {
        return s.to_string();
    }
    // Fallback: Windows-1252 / ISO-8859-1
    bytes
        .iter()
        .map(|&b| match b {
            0x80 => '€',
            0x82 => '‚',
            0x83 => 'ƒ',
            0x84 => '„',
            0x85 => '…',
            0x86 => '†',
            0x87 => '‡',
            0x88 => 'ˆ',
            0x89 => '‰',
            0x8A => 'Š',
            0x8B => '‹',
            0x8C => 'Œ',
            0x8E => 'Ž',
            0x91 => '‘',
            0x92 => '’',
            0x93 => '“',
            0x94 => '”',
            0x95 => '•',
            0x96 => '–',
            0x97 => '—',
            0x98 => '˜',
            0x99 => '™',
            0x9A => 'š',
            0x9B => '›',
            0x9C => 'œ',
            0x9E => 'ž',
            0x9F => 'Ÿ',
            other => other as char,
        })
        .collect()
}

fn srt_to_vtt(raw: &str) -> String {
    let norm = raw.replace("\r\n", "\n").replace('\r', "\n");
    let trimmed = norm.trim_start_matches('\u{FEFF}').trim_start();
    if trimmed.starts_with("WEBVTT") {
        return trimmed.to_string();
    }
    let mut out = String::with_capacity(trimmed.len() + 32);
    out.push_str("WEBVTT\n\n");
    for line in trimmed.lines() {
        if line.contains("-->") {
            out.push_str(&line.replace(',', "."));
            out.push('\n');
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

pub async fn subtitles_vtt(State(app): State<Shared>, RawQuery(q): RawQuery) -> Response {
    let q = q.unwrap_or_default();
    let Some(url) = query_url(&q, &["from", "url"]) else {
        return (StatusCode::BAD_REQUEST, "missing from url").into_response();
    };
    let resp = match app.relay_client.get(&url).send().await {
        Ok(r) => r,
        Err(_) => return (StatusCode::BAD_GATEWAY, "subtitle fetch failed").into_response(),
    };
    if !resp.status().is_success() {
        return (StatusCode::BAD_GATEWAY, "subtitle upstream error").into_response();
    }
    let bytes = match resp.bytes().await {
        Ok(b) => b,
        Err(_) => return (StatusCode::BAD_GATEWAY, "subtitle read failed").into_response(),
    };
    let text = decode_text(&bytes);
    let vtt = srt_to_vtt(&text);
    (
        [
            (header::CONTENT_TYPE, "text/vtt; charset=utf-8"),
            (header::CACHE_CONTROL, "public, max-age=3600"),
        ],
        vtt,
    )
        .into_response()
}

pub async fn subtitles_srt(State(app): State<Shared>, RawQuery(q): RawQuery) -> Response {
    let q = q.unwrap_or_default();
    let Some(url) = query_url(&q, &["from", "url"]) else {
        return (StatusCode::BAD_REQUEST, "missing from url").into_response();
    };
    let resp = match app.relay_client.get(&url).send().await {
        Ok(r) if r.status().is_success() => r,
        _ => return (StatusCode::BAD_GATEWAY, "subtitle fetch failed").into_response(),
    };
    let bytes = match resp.bytes().await {
        Ok(b) => b,
        Err(_) => return (StatusCode::BAD_GATEWAY, "subtitle read failed").into_response(),
    };
    let text = decode_text(&bytes);
    (
        [(header::CONTENT_TYPE, "application/x-subrip; charset=utf-8")],
        text,
    )
        .into_response()
}

pub async fn subtitles_tracks() -> Response {
    Json(serde_json::json!([])).into_response()
}

// ---------- /opensubHash ----------

fn parse_total_from_content_range(cr: &str) -> Option<u64> {
    cr.rsplit_once('/')?.1.trim().parse::<u64>().ok()
}

fn sum_u64_le(bytes: &[u8]) -> u64 {
    let mut acc: u64 = 0;
    for chunk in bytes.as_chunks::<8>().0 {
        let w = u64::from_le_bytes([
            chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
        ]);
        acc = acc.wrapping_add(w);
    }
    acc
}

pub async fn opensub_hash(State(app): State<Shared>, RawQuery(q): RawQuery) -> Response {
    let q = q.unwrap_or_default();
    let Some(url) = query_url(&q, &["videoUrl", "url"]) else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": "url required"})),
        )
            .into_response();
    };
    const CHUNK: u64 = 65536;
    // Fetch first 64 KiB (and learn total size from Content-Range or Content-Length)
    let first_resp = match app
        .relay_client
        .get(&url)
        .header(header::RANGE, format!("bytes=0-{}", CHUNK - 1))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() || r.status() == StatusCode::PARTIAL_CONTENT => r,
        _ => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({"error": "failed to read stream head"})),
            )
                .into_response();
        }
    };
    let size = first_resp
        .headers()
        .get(header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_total_from_content_range)
        .or_else(|| {
            first_resp
                .headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
        });
    let head_bytes = match first_resp.bytes().await {
        Ok(b) => b,
        Err(_) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({"error": "failed to buffer stream head"})),
            )
                .into_response();
        }
    };
    let total = size.unwrap_or(head_bytes.len() as u64);
    if total < CHUNK {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": "file too small for opensubtitles hash"})),
        )
            .into_response();
    }
    let tail_start = total - CHUNK;
    let tail_resp = match app
        .relay_client
        .get(&url)
        .header(header::RANGE, format!("bytes={}-{}", tail_start, total - 1))
        .send()
        .await
    {
        Ok(r) if r.status().is_success() || r.status() == StatusCode::PARTIAL_CONTENT => r,
        _ => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({"error": "failed to read stream tail"})),
            )
                .into_response();
        }
    };
    let tail_bytes = match tail_resp.bytes().await {
        Ok(b) => b,
        Err(_) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({"error": "failed to buffer stream tail"})),
            )
                .into_response();
        }
    };
    let hash = total
        .wrapping_add(sum_u64_le(
            &head_bytes[..head_bytes.len().min(CHUNK as usize)],
        ))
        .wrapping_add(sum_u64_le(
            &tail_bytes[..tail_bytes.len().min(CHUNK as usize)],
        ));
    Json(serde_json::json!({
        "result": {
            "hash": format!("{:016x}", hash),
            "size": total
        }
    }))
    .into_response()
}

// ---------- /local-addon/* ----------

pub async fn local_addon_manifest() -> Response {
    Json(serde_json::json!({
        "id": "org.stremio.local",
        "version": "1.10.0",
        "description": "Local add-on to find playable files: .torrent, .mp4, .mkv and .avi",
        "name": "Local Files (without catalog support)",
        "resources": [
            {"name": "meta", "types": ["other"], "idPrefixes": ["local:", "bt:"]},
            {"name": "stream", "types": ["movie", "series"], "idPrefixes": ["tt"]}
        ],
        "types": ["movie", "series", "other"],
        "catalogs": []
    }))
    .into_response()
}

pub async fn local_addon_catalog() -> Response {
    Json(serde_json::json!({"metas": []})).into_response()
}

pub async fn local_addon_meta() -> Response {
    Json(serde_json::json!({"meta": null})).into_response()
}

pub async fn local_addon_stream() -> Response {
    Json(serde_json::json!({"streams": []})).into_response()
}

// ---------- /casting (documented stub) ----------

// ---------- /get-https & /hwaccel-profiler ----------

pub async fn get_https() -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "Cannot get valid certificate",
    )
        .into_response()
}

pub async fn hwaccel_profiler(State(app): State<Shared>) -> Response {
    if Path::new(&app.cfg.vaapi_device).exists() {
        Json(serde_json::json!({
            "availableHardwareAccelerations": true,
            "profiles": ["vaapi"]
        }))
        .into_response()
    } else {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "No viable hardware acceleration profiles detected",
        )
            .into_response()
    }
}
