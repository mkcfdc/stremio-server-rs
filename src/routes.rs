//! Native Stage 3 routes for stremio-rs:
//! - GET / (307 redirect to Stremio web shell)
//! - GET /subtitles.vtt, /subtitles.srt, /subtitlesTracks (encoding detection + SRT -> WebVTT)
//! - GET /opensubHash (64-bit OpenSubtitles hash via HTTP Range)
//! - GET /local-addon/* (manifest, catalog, meta, stream)
//! - GET /casting, /casting/* (documented stub — no mDNS/SSDP Chromecast/DLNA stack)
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

use crate::{query_str, query_url, random_token, Shared};
use axum::extract::Path as AxPath;
use tokio::process::Command;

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

/// `offset` query in milliseconds (official server semantics: positive delays
/// subtitles). Values outside +/- 10 minutes are clamped.
fn query_offset_ms(q: &str) -> i64 {
    query_str(q, &["offset"])
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|v| v.is_finite())
        .map(|v| v.round() as i64)
        .unwrap_or(0)
        .clamp(-600_000, 600_000)
}

fn parse_ts(t: &str, comma: bool) -> Option<i64> {
    let t = t.trim();
    let (hms, ms) = t.rsplit_once(if comma { ',' } else { '.' })?;
    if ms.len() != 3 || !ms.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let parts: Vec<&str> = hms.split(':').collect();
    let (h, m, sec) = match parts.len() {
        3 => (
            parts[0].parse::<i64>().ok()?,
            parts[1].parse::<i64>().ok()?,
            parts[2].parse::<i64>().ok()?,
        ),
        2 => (
            0,
            parts[0].parse::<i64>().ok()?,
            parts[1].parse::<i64>().ok()?,
        ),
        _ => return None,
    };
    Some(((h * 60 + m) * 60 + sec) * 1000 + ms.parse::<i64>().ok()?)
}

fn fmt_ts(ms: i64, comma: bool) -> String {
    let ms = ms.max(0);
    let sep = if comma { ',' } else { '.' };
    format!(
        "{:02}:{:02}:{:02}{}{:03}",
        ms / 3_600_000,
        (ms / 60_000) % 60,
        (ms / 1000) % 60,
        sep,
        ms % 1000
    )
}

/// Shift every cue timing line by `offset_ms`. Works for WebVTT (dot) and SRT
/// (comma). Cues that end at or before 0 are dropped; cues starting before 0
/// are clamped to 0. Trailing cue settings on WebVTT lines are kept.
pub(crate) fn shift_subtitles(text: &str, offset_ms: i64) -> String {
    if offset_ms == 0 {
        return text.to_string();
    }
    let mut out: Vec<String> = Vec::new();
    let lines: Vec<&str> = text.split('\n').collect();
    let mut i = 0;
    while i < lines.len() {
        let line = lines[i];
        if let Some((a, rest)) = line.split_once("-->") {
            let comma = a.contains(',');
            let rest_trim = rest.trim_start();
            let (b, settings) = match rest_trim.find(|c: char| c.is_whitespace()) {
                Some(k) => (&rest_trim[..k], &rest_trim[k..]),
                None => (rest_trim, ""),
            };
            let (Some(sa), Some(sb)) = (parse_ts(a, comma), parse_ts(b, comma)) else {
                out.push(line.to_string());
                i += 1;
                continue;
            };
            let (na, nb) = (sa + offset_ms, sb + offset_ms);
            let mut body = Vec::new();
            let mut j = i + 1;
            while j < lines.len() && !lines[j].trim().is_empty() {
                body.push(lines[j]);
                j += 1;
            }
            if nb <= 0 {
                if let Some(prev) = out.last() {
                    if !prev.trim().is_empty() && !prev.contains("-->") && prev.trim() != "WEBVTT" {
                        out.pop();
                    }
                }
            } else {
                out.push(format!(
                    "{} --> {}{}",
                    fmt_ts(na, comma),
                    fmt_ts(nb, comma),
                    settings
                ));
                out.extend(body.iter().map(|l| l.to_string()));
            }
            i = j;
            continue;
        }
        out.push(line.to_string());
        i += 1;
    }
    out.join("\n")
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
    let vtt = shift_subtitles(&srt_to_vtt(&text), query_offset_ms(&q));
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
    let text = shift_subtitles(&decode_text(&bytes), query_offset_ms(&q));
    (
        [(header::CONTENT_TYPE, "application/x-subrip; charset=utf-8")],
        text,
    )
        .into_response()
}

const BITMAP_SUB_CODECS: &[&str] = &["hdmv_pgs_subtitle", "dvd_subtitle", "dvb_subtitle", "xsub"];

pub(crate) fn is_bitmap_sub(codec: &str) -> bool {
    BITMAP_SUB_CODECS.contains(&codec)
}

async fn ffprobe_streams(app: &Shared, url: &str) -> Option<serde_json::Value> {
    let tok = random_token();
    app.tokens.lock().await.insert(tok.clone(), url.to_string());
    let local_src = format!("http://127.0.0.1:{}/src/{}", app.cfg.port, tok);
    let out = Command::new(&app.cfg.ffprobe)
        .args([
            "-v",
            "quiet",
            "-print_format",
            "json",
            "-show_streams",
            &local_src,
        ])
        .output()
        .await;
    app.tokens.lock().await.remove(&tok);
    let out = out.ok()?;
    if !out.status.success() {
        return None;
    }
    serde_json::from_slice(&out.stdout).ok()
}

fn disp(s: &serde_json::Value, key: &str) -> bool {
    s.get("disposition")
        .and_then(|d| d.get(key))
        .and_then(|v| v.as_i64())
        .unwrap_or(0)
        != 0
}

/// GET /subtitlesTracks?from=<media url>
/// Without a media URL this keeps the old behaviour and returns []. With one it
/// lists the embedded subtitle tracks: `id` is the 0-based index among subtitle
/// streams (the N in `0:s:N`), `text` is false for bitmap tracks (PGS/VobSub),
/// and `url` is a path on this server that returns the track as WebVTT.
pub async fn subtitles_tracks(State(app): State<Shared>, RawQuery(q): RawQuery) -> Response {
    let q = q.unwrap_or_default();
    let Some(url) = query_url(&q, &["from", "url", "mediaURL", "videoUrl"]) else {
        return Json(serde_json::json!([])).into_response();
    };
    let Some(v) = ffprobe_streams(&app, &url).await else {
        return Json(serde_json::json!([])).into_response();
    };
    let mut tracks = Vec::new();
    let mut n = 0usize;
    for s in v
        .get("streams")
        .and_then(|s| s.as_array())
        .into_iter()
        .flatten()
    {
        if s.get("codec_type").and_then(|x| x.as_str()) != Some("subtitle") {
            continue;
        }
        let codec = s.get("codec_name").and_then(|x| x.as_str()).unwrap_or("");
        let tags = s.get("tags");
        let tag = |k: &str| {
            tags.and_then(|t| t.get(k))
                .and_then(|x| x.as_str())
                .unwrap_or("")
        };
        let text = !is_bitmap_sub(codec);
        tracks.push(serde_json::json!({
            "id": n,
            "index": s.get("index").cloned().unwrap_or(serde_json::json!(0)),
            "codec": codec,
            "lang": if tag("language").is_empty() { "und" } else { tag("language") },
            "title": tag("title"),
            "text": text,
            "default": disp(s, "default"),
            "forced": disp(s, "forced"),
            "hearingImpaired": disp(s, "hearing_impaired"),
            "url": if text { format!("/embedded/{}.vtt", n) } else { String::new() },
        }));
        n += 1;
    }
    Json(serde_json::json!(tracks)).into_response()
}

/// GET /embedded/:track?from=<media url>[&offset=ms]
/// Extracts embedded text subtitle track N (0-based among subtitle streams) as
/// WebVTT. Bitmap tracks return 404.
pub async fn embedded_vtt(
    State(app): State<Shared>,
    AxPath(track): AxPath<String>,
    RawQuery(q): RawQuery,
) -> Response {
    let q = q.unwrap_or_default();
    let Some(url) = query_url(&q, &["from", "url", "mediaURL", "videoUrl"]) else {
        return (StatusCode::BAD_REQUEST, "missing from url").into_response();
    };
    let Ok(n) = track
        .strip_suffix(".vtt")
        .unwrap_or(&track)
        .parse::<usize>()
    else {
        return (StatusCode::BAD_REQUEST, "bad track").into_response();
    };
    let tok = random_token();
    app.tokens.lock().await.insert(tok.clone(), url);
    let local_src = format!("http://127.0.0.1:{}/src/{}", app.cfg.port, tok);
    let map_spec = format!("0:s:{}", n);
    let out = Command::new(&app.cfg.ffmpeg)
        .args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-i",
            &local_src,
            "-map",
            &map_spec,
            "-c:s",
            "webvtt",
            "-f",
            "webvtt",
            "pipe:1",
        ])
        .output()
        .await;
    app.tokens.lock().await.remove(&tok);
    match out {
        Ok(o) if o.status.success() && !o.stdout.is_empty() => {
            let vtt = shift_subtitles(&String::from_utf8_lossy(&o.stdout), query_offset_ms(&q));
            (
                [
                    (header::CONTENT_TYPE, "text/vtt; charset=utf-8"),
                    (header::CACHE_CONTROL, "public, max-age=3600"),
                ],
                vtt,
            )
                .into_response()
        }
        _ => (StatusCode::NOT_FOUND, "subtitle track not found").into_response(),
    }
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
    // A 200 means the origin ignored Range: the body is the whole file, so the
    // tail read below would return the start of the file and the hash would be
    // wrong. Only accept 200 when the whole file fits in one chunk.
    let first_is_partial = first_resp.status() == StatusCode::PARTIAL_CONTENT;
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
    if !first_is_partial && size.map(|n| n > CHUNK).unwrap_or(true) {
        return (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({"error": "origin ignored range request"})),
        )
            .into_response();
    }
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
        Ok(r) if r.status() == StatusCode::PARTIAL_CONTENT => r,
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

#[cfg(test)]
mod rs51_tests {
    use super::*;

    #[test]
    fn shift_vtt_positive_and_negative() {
        let vtt = "WEBVTT\n\n1\n00:00:01.000 --> 00:00:03.000 line:80%\nHello\n\n00:00:05.000 --> 00:00:06.500\nWorld\n";
        let s = shift_subtitles(vtt, 1500);
        assert!(s.contains("00:00:02.500 --> 00:00:04.500 line:80%"));
        assert!(s.contains("00:00:06.500 --> 00:00:08.000"));
        let s = shift_subtitles(vtt, -2500);
        assert!(s.contains("00:00:00.000 --> 00:00:00.500 line:80%"));
        assert!(s.contains("Hello"));
        assert!(s.contains("00:00:02.500 --> 00:00:04.000"));
        assert_eq!(shift_subtitles(vtt, 0), vtt);
    }

    #[test]
    fn shift_srt_keeps_comma() {
        let srt = "1\n00:00:10,000 --> 00:00:12,000\nHi\n";
        let s = shift_subtitles(srt, -500);
        assert!(s.contains("00:00:09,500 --> 00:00:11,500"));
    }

    #[test]
    fn offset_parsing() {
        assert_eq!(query_offset_ms("from=http%3A%2F%2Fx&offset=-1500"), -1500);
        assert_eq!(query_offset_ms("offset=abc"), 0);
        assert_eq!(query_offset_ms(""), 0);
    }
}
