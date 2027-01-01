//! Roku BIF (Base Index Frame) scrub thumbnail generator and disk cache.
//!
//! Generates HD (320 px wide) BIF v0 archives lazily in the background using per-seek
//! keyframe-only FFmpeg extraction (`-noaccurate_seek -skip_frame nokey`).
//! Runs at most one job at a time and pauses whenever the server is busy with live playback
//! (`crate::monitor::is_busy`), unless `immediate=1` is requested for testing.

use crate::{hash_id, log, query_str, query_url, random_token, Shared};
use axum::{
    extract::{Path as AxPath, RawQuery, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::{
    process::Command,
    sync::{Mutex, Semaphore},
};

/// Roku BIF magic header: 0x89, 'B', 'I', 'F', CR, LF, 0x1a, LF.
const BIF_MAGIC: [u8; 8] = [0x89, 0x42, 0x49, 0x46, 0x0d, 0x0a, 0x1a, 0x0a];

/// Maximum number of frames per BIF archive (bounds long 4h+ titles).
const MAX_BIF_FRAMES: usize = 400;

#[derive(Clone, Copy, PartialEq, Eq)]
enum JobState {
    Queued,
    Generating,
}

pub struct BifManager {
    dir: PathBuf,
    max_bytes: u64,
    interval_secs: u64,
    jobs: Mutex<HashMap<String, JobState>>,
    sem: Arc<Semaphore>,
}

impl BifManager {
    pub fn new(cache_root: &Path, max_bytes: u64, interval_secs: u64) -> Arc<Self> {
        let dir = cache_root.join("bif");
        if max_bytes > 0 {
            let _ = std::fs::create_dir_all(&dir);
        }
        Arc::new(Self {
            dir,
            max_bytes,
            interval_secs: interval_secs.clamp(10, 30),
            jobs: Mutex::new(HashMap::new()),
            sem: Arc::new(Semaphore::new(1)),
        })
    }

    pub fn enabled(&self) -> bool {
        self.max_bytes > 0
    }

    pub fn bif_path(&self, key: &str) -> PathBuf {
        self.dir.join(format!("{}.bif", key))
    }

    pub fn file_size(&self, key: &str) -> Option<u64> {
        std::fs::metadata(self.bif_path(key))
            .ok()
            .filter(|m| m.is_file() && m.len() >= 64)
            .map(|m| m.len())
    }

    /// Evict oldest .bif files by mtime until total disk usage + incoming <= max_bytes.
    fn enforce_cap(&self, incoming_bytes: u64) {
        if self.max_bytes == 0 {
            return;
        }
        let Ok(rd) = std::fs::read_dir(&self.dir) else {
            return;
        };
        let mut entries: Vec<(PathBuf, u64, SystemTime)> = Vec::new();
        let mut total: u64 = 0;
        for e in rd.flatten() {
            let p = e.path();
            if p.extension().and_then(|s| s.to_str()) != Some("bif") {
                continue;
            }
            if let Ok(md) = e.metadata() {
                let len = md.len();
                let mt = md.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                total = total.saturating_add(len);
                entries.push((p, len, mt));
            }
        }
        if total.saturating_add(incoming_bytes) <= self.max_bytes {
            return;
        }
        entries.sort_by_key(|(_, _, mt)| *mt);
        for (p, len, _) in entries {
            if total.saturating_add(incoming_bytes) <= self.max_bytes {
                break;
            }
            if std::fs::remove_file(&p).is_ok() {
                total = total.saturating_sub(len);
            }
        }
    }
}

/// Normalize a stream URL into a stable 16-hex release cache key.
/// - Torrent URLs (`/<40-hex>/<fileIdx>`) key by `torrent:<hash>:<idx>`.
/// - NZB URLs (`/nzb/stream/<key>/<fileName>`) key by `nzb:<key>:<fileName>`.
/// - Other HTTP URLs key by their full URL.
pub fn bif_key_for_url(media_url: &str) -> String {
    let trimmed = media_url.trim();
    if let Ok(u) = url::Url::parse(trimmed) {
        let segs: Vec<&str> = u.path().split('/').filter(|s| !s.is_empty()).collect();
        if segs.len() >= 2
            && segs[0].len() == 40
            && segs[0].chars().all(|c| c.is_ascii_hexdigit())
            && segs[1].chars().all(|c| c.is_ascii_digit())
        {
            return hash_id(&format!("torrent:{}:{}", segs[0].to_lowercase(), segs[1]));
        }
        if segs.len() >= 4 && segs[0] == "nzb" && segs[1] == "stream" {
            return hash_id(&format!("nzb:{}:{}", segs[2], segs[3]));
        }
    }
    hash_id(&format!("url:{}", trimmed))
}

/// Encode JPEG frames into a Roku BIF v0 archive.
/// Format:
///   [0..8]   magic
///   [8..12]  version = 0 (u32 LE)
///   [12..16] image count N (u32 LE)
///   [16..20] timestamp multiplier in ms (u32 LE)
///   [20..64] 44 zero bytes
///   [64..64+(N+1)*8] index table: N entries of (idx, offset) + sentinel (0xFFFFFFFF, end_offset)
///   [...]    concatenated raw JPEG bytes
pub fn encode_bif(interval_ms: u32, frames: &[Vec<u8>]) -> Vec<u8> {
    let n = frames.len() as u32;
    let index_bytes = (frames.len() + 1) * 8;
    let data_start = 64 + index_bytes;
    let total_data: usize = frames.iter().map(|f| f.len()).sum();
    let mut out = Vec::with_capacity(data_start + total_data);

    out.extend_from_slice(&BIF_MAGIC);
    out.extend_from_slice(&0u32.to_le_bytes()); // version 0
    out.extend_from_slice(&n.to_le_bytes());
    out.extend_from_slice(&interval_ms.to_le_bytes());
    out.resize(64, 0u8);

    let mut offset = data_start as u32;
    for (i, frame) in frames.iter().enumerate() {
        out.extend_from_slice(&(i as u32).to_le_bytes());
        out.extend_from_slice(&offset.to_le_bytes());
        offset = offset.saturating_add(frame.len() as u32);
    }
    // Sentinel entry marks end of last image
    out.extend_from_slice(&0xFFFF_FFFFu32.to_le_bytes());
    out.extend_from_slice(&offset.to_le_bytes());

    for frame in frames {
        out.extend_from_slice(frame);
    }
    out
}

fn safe_bif_key(raw: &str) -> Option<&str> {
    let k = raw.strip_suffix(".bif").unwrap_or(raw);
    if !k.is_empty() && k.len() <= 64 && k.chars().all(|c| c.is_ascii_hexdigit()) {
        Some(k)
    } else {
        None
    }
}

/// GET /bif/check?mediaURL=<url>&trigger=1[&immediate=1]
pub async fn bif_check(State(app): State<Shared>, RawQuery(q): RawQuery) -> Response {
    let q = q.unwrap_or_default();
    if !app.bif.enabled() {
        return Json(json!({ "status": "disabled" })).into_response();
    }
    let Some(media_url) = query_url(&q, &["mediaURL", "url"]) else {
        return (StatusCode::BAD_REQUEST, "mediaURL required").into_response();
    };
    let key = bif_key_for_url(&media_url);
    let bif_url = format!("/bif/{}.bif", key);

    if let Some(sz) = app.bif.file_size(&key) {
        return Json(json!({
            "key": key,
            "status": "ready",
            "bifUrl": bif_url,
            "bytes": sz
        }))
        .into_response();
    }

    let trigger = query_str(&q, &["trigger"]).as_deref() == Some("1");
    let immediate = query_str(&q, &["immediate"]).as_deref() == Some("1");

    let mut jobs = app.bif.jobs.lock().await;
    if let Some(state) = jobs.get(&key) {
        let s = match state {
            JobState::Queued => "queued",
            JobState::Generating => "generating",
        };
        return Json(json!({ "key": key, "status": s, "bifUrl": bif_url })).into_response();
    }

    if !trigger {
        return Json(json!({ "key": key, "status": "idle", "bifUrl": bif_url })).into_response();
    }

    jobs.insert(key.clone(), JobState::Queued);
    drop(jobs);

    let app_bg = app.clone();
    let key_bg = key.clone();
    tokio::spawn(async move {
        generate_bif_job(app_bg, key_bg, media_url, immediate).await;
    });

    Json(json!({ "key": key, "status": "queued", "bifUrl": bif_url })).into_response()
}

/// GET / HEAD /bif/:key (accepts <hex> or <hex>.bif). Supports HTTP Range requests for Roku.
pub async fn bif_serve(
    State(app): State<Shared>,
    AxPath(raw_key): AxPath<String>,
    headers: HeaderMap,
) -> Response {
    let Some(key) = safe_bif_key(&raw_key) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let path = app.bif.bif_path(key);
    let Ok(data) = tokio::fs::read(&path).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let total = data.len();
    if let Some(rng) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        if let Some((start, end)) = parse_byte_range(rng, total) {
            let slice = data[start..=end].to_vec();
            return (
                StatusCode::PARTIAL_CONTENT,
                [
                    (header::CONTENT_TYPE, "application/octet-stream".to_string()),
                    (header::ACCEPT_RANGES, "bytes".to_string()),
                    (
                        header::CONTENT_RANGE,
                        format!("bytes {}-{}/{}", start, end, total),
                    ),
                    (header::CONTENT_LENGTH, slice.len().to_string()),
                ],
                slice,
            )
                .into_response();
        }
    }
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/octet-stream".to_string()),
            (header::ACCEPT_RANGES, "bytes".to_string()),
            (header::CONTENT_LENGTH, total.to_string()),
        ],
        data,
    )
        .into_response()
}

fn parse_byte_range(hdr: &str, total: usize) -> Option<(usize, usize)> {
    let spec = hdr.strip_prefix("bytes=")?;
    let (s, e) = spec.split_once('-')?;
    if total == 0 {
        return None;
    }
    let start: usize = if s.is_empty() { 0 } else { s.parse().ok()? };
    let end: usize = if e.is_empty() {
        total - 1
    } else {
        e.parse::<usize>().ok()?.min(total - 1)
    };
    if start <= end && end < total {
        Some((start, end))
    } else {
        None
    }
}

async fn probe_duration_secs(app: &Shared, local_src: &str) -> Option<f64> {
    let out = Command::new(&app.cfg.ffprobe)
        .args([
            "-v",
            "error",
            "-show_entries",
            "format=duration",
            "-of",
            "csv=p=0",
            local_src,
        ])
        .output()
        .await
        .ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<f64>()
        .ok()
        .filter(|d| d.is_finite() && *d > 10.0)
}

async fn wait_until_idle(app: &Shared, max_wait: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + max_wait;
    while crate::monitor::is_busy(app) {
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    true
}

async fn generate_bif_job(app: Shared, key: String, media_url: String, immediate: bool) {
    let _permit = match app.bif.sem.clone().acquire_owned().await {
        Ok(p) => p,
        Err(_) => {
            app.bif.jobs.lock().await.remove(&key);
            return;
        }
    };

    if app.bif.file_size(&key).is_some() {
        app.bif.jobs.lock().await.remove(&key);
        return;
    }

    if !immediate && !wait_until_idle(&app, Duration::from_secs(600)).await {
        log(&format!("bif[{}] skipped: server stayed busy", key));
        app.bif.jobs.lock().await.remove(&key);
        return;
    }

    app.bif
        .jobs
        .lock()
        .await
        .insert(key.clone(), JobState::Generating);

    let tok = random_token();
    app.tokens.lock().await.insert(tok.clone(), media_url);
    let local_src = format!("http://127.0.0.1:{}/src/{}", app.cfg.port, tok);

    let res = run_bif_extraction(&app, &key, &local_src, immediate).await;
    app.tokens.lock().await.remove(&tok);
    app.bif.jobs.lock().await.remove(&key);

    match res {
        Ok((n, bytes)) => log(&format!(
            "bif[{}] ready: {} frames, {} KiB",
            key,
            n,
            bytes / 1024
        )),
        Err(e) => log(&format!("bif[{}] failed: {}", key, e)),
    }
}

async fn run_bif_extraction(
    app: &Shared,
    key: &str,
    local_src: &str,
    immediate: bool,
) -> Result<(usize, usize), String> {
    let dur = probe_duration_secs(app, local_src)
        .await
        .ok_or_else(|| "could not probe duration".to_string())?;

    let mut interval = app.bif.interval_secs;
    // Automatically widen interval up to 30s if duration would exceed MAX_BIF_FRAMES
    while (dur / interval as f64).ceil() as usize > MAX_BIF_FRAMES && interval < 30 {
        interval += 5;
    }
    let count = ((dur / interval as f64).floor() as usize)
        .max(1)
        .min(MAX_BIF_FRAMES);

    let mut frames: Vec<Vec<u8>> = Vec::with_capacity(count);
    for i in 0..count {
        if !immediate && crate::monitor::is_busy(app) {
            if !wait_until_idle(app, Duration::from_secs(300)).await {
                return Err("preempted by live playback".to_string());
            }
        }
        let ts = i as u64 * interval;
        let out = Command::new(&app.cfg.ffmpeg)
            .args([
                "-hide_banner",
                "-loglevel",
                "error",
                "-noaccurate_seek",
                "-skip_frame",
                "nokey",
                "-probesize",
                "262144",
                "-analyzeduration",
                "500000",
                "-ss",
                &ts.to_string(),
                "-i",
                local_src,
                "-an",
                "-sn",
                "-dn",
                "-frames:v",
                "1",
                "-vf",
                "scale=320:-2",
                "-q:v",
                "5",
                "-f",
                "image2",
                "-vcodec",
                "mjpeg",
                "pipe:1",
            ])
            .output()
            .await
            .map_err(|e| format!("ffmpeg spawn: {}", e))?;

        if out.status.success() && out.stdout.len() > 100 {
            frames.push(out.stdout);
        } else if let Some(prev) = frames.last().cloned() {
            // Keep timestamp alignment if one seek misses
            frames.push(prev);
        }
    }

    if frames.is_empty() {
        return Err("no frames extracted".to_string());
    }

    let bif_bytes = encode_bif((interval * 1000) as u32, &frames);
    app.bif.enforce_cap(bif_bytes.len() as u64);
    let _ = std::fs::create_dir_all(&app.bif.dir);
    let final_path = app.bif.bif_path(key);
    let tmp_path = app.bif.dir.join(format!("{}.bif.tmp", key));
    tokio::fs::write(&tmp_path, &bif_bytes)
        .await
        .map_err(|e| format!("write tmp: {}", e))?;
    tokio::fs::rename(&tmp_path, &final_path)
        .await
        .map_err(|e| format!("rename: {}", e))?;

    Ok((frames.len(), bif_bytes.len()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_bif_header_and_index_match_roku_spec() {
        let f0 = vec![0xFF, 0xD8, 0x01, 0x02, 0xFF, 0xD9];
        let f1 = vec![0xFF, 0xD8, 0x03, 0x04, 0x05, 0xFF, 0xD9];
        let bif = encode_bif(20_000, &[f0.clone(), f1.clone()]);

        assert_eq!(&bif[0..8], &BIF_MAGIC);
        assert_eq!(u32::from_le_bytes(bif[8..12].try_into().unwrap()), 0);
        assert_eq!(u32::from_le_bytes(bif[12..16].try_into().unwrap()), 2);
        assert_eq!(u32::from_le_bytes(bif[16..20].try_into().unwrap()), 20_000);
        assert!(bif[20..64].iter().all(|&b| b == 0));

        // 2 frames + 1 sentinel = 3 * 8 = 24 bytes -> data starts at 88
        let idx0 = u32::from_le_bytes(bif[64..68].try_into().unwrap());
        let off0 = u32::from_le_bytes(bif[68..72].try_into().unwrap()) as usize;
        let idx1 = u32::from_le_bytes(bif[72..76].try_into().unwrap());
        let off1 = u32::from_le_bytes(bif[76..80].try_into().unwrap()) as usize;
        let sent = u32::from_le_bytes(bif[80..84].try_into().unwrap());
        let end = u32::from_le_bytes(bif[84..88].try_into().unwrap()) as usize;

        assert_eq!(idx0, 0);
        assert_eq!(off0, 88);
        assert_eq!(idx1, 1);
        assert_eq!(off1, 88 + f0.len());
        assert_eq!(sent, 0xFFFF_FFFF);
        assert_eq!(end, 88 + f0.len() + f1.len());
        assert_eq!(&bif[off0..off1], f0.as_slice());
        assert_eq!(&bif[off1..end], f1.as_slice());
        assert_eq!(bif.len(), end);
    }

    #[test]
    fn bif_key_normalizes_torrent_and_nzb_urls() {
        let h = "0123456789abcdef0123456789abcdef01234567";
        let k1 = bif_key_for_url(&format!("http://192.168.0.207:11470/{}/0", h));
        let k2 = bif_key_for_url(&format!("http://127.0.0.1:11470/{}/0", h.to_uppercase()));
        assert_eq!(k1, k2);

        let n1 = bif_key_for_url("http://192.168.0.207:11470/nzb/stream/abc123/movie.mkv");
        let n2 = bif_key_for_url("http://127.0.0.1:11470/nzb/stream/abc123/movie.mkv");
        assert_eq!(n1, n2);
        assert_ne!(k1, n1);
    }

    #[test]
    fn parse_byte_range_works() {
        assert_eq!(parse_byte_range("bytes=0-63", 1000), Some((0, 63)));
        assert_eq!(parse_byte_range("bytes=900-", 1000), Some((900, 999)));
        assert_eq!(parse_byte_range("bytes=0-5000", 1000), Some((0, 999)));
        assert_eq!(parse_byte_range("bytes=1000-1005", 1000), None);
    }
}
