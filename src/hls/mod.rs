//! HLS transcoding engine (hlsv2 + Roku VOD playlist) with instant forward/backward seek,
//! bounded ffprobe cache, concurrency limiting, and idle/shutdown cleanup.

pub mod routes;
pub mod segcache;

use crate::config::Config;
use crate::util::{hex, log, log_warn, query_all, query_str, random_token};
use crate::Shared;
use axum::{
    http::{header, StatusCode},
    response::{IntoResponse, Response},
};
use sha1::{Digest, Sha1};
use std::{
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::{process::Command, sync::Mutex};

pub const SEG_DUR: u64 = 2;

/// Segment start times (source PTS seconds) that the HLS muxer produces when
/// stream-copying `src` from the beginning with `-hls_time SEG_DUR`.
/// The muxer starts a new segment at the first video keyframe whose PTS is at
/// least (k * SEG_DUR) after the first video PTS.
pub(crate) fn simulate_copy_segments(first_pts: f64, keyframes: &[f64]) -> Vec<f64> {
    if keyframes.is_empty() {
        return Vec::new();
    }
    let mut starts = vec![keyframes[0]];
    let mut number = 0usize;
    for &k in keyframes.iter().skip(1) {
        let rel = k - first_pts;
        if rel > 0.0 && rel >= SEG_DUR as f64 * (number as f64 + 1.0) - 1e-6 {
            starts.push(k);
            number += 1;
        }
    }
    starts
}

/// Read video keyframe PTS values (decode order does not matter) from `src`.
async fn probe_copy_segments(app: &Shared, src: &str) -> Vec<f64> {
    let fut = Command::new(&app.cfg.ffprobe)
        .args([
            "-v",
            "error",
            "-select_streams",
            "v:0",
            "-show_entries",
            "packet=pts_time,flags",
            "-of",
            "csv=p=0",
            src,
        ])
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .output();
    let Ok(Ok(out)) = tokio::time::timeout(Duration::from_secs(60), fut).await else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let mut first: Option<f64> = None;
    let mut kfs: Vec<f64> = Vec::new();
    for line in text.lines() {
        let mut it = line.split(',');
        let Some(pts) = it.next().and_then(|v| v.trim().parse::<f64>().ok()) else {
            continue;
        };
        let flags = it.next().unwrap_or("");
        if first.is_none() {
            first = Some(pts);
        }
        if flags.contains('K') {
            kfs.push(pts);
        }
    }
    // Packets are listed in decode order; keyframes are in presentation order
    // only after sorting.
    kfs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let Some(first) = first else {
        return Vec::new();
    };
    // The first packet in decode order is the first in presentation order for
    // the start of the stream only if it has the smallest PTS; use the minimum.
    let min_pts = text
        .lines()
        .filter_map(|l| {
            l.split(',')
                .next()
                .and_then(|v| v.trim().parse::<f64>().ok())
        })
        .fold(first, f64::min);
    simulate_copy_segments(min_pts, &kfs)
}

/// Fill `probe.copy_seg_starts` for stream-copy VOD jobs (once per job).
pub(super) async fn ensure_copy_segments(app: &Shared, id: &str) {
    let info = {
        let jobs = app.jobs.lock().await;
        jobs.get(id).map(|j| {
            (
                j.copy_segments_done,
                j.token.clone(),
                j.query.clone(),
                j.probe.clone(),
            )
        })
    };
    let Some((done, token, query, probe)) = info else {
        return;
    };
    if done || !probe.ok || probe.duration <= 0.0 || !video_copy_ok(&probe, &app.cfg, &query) {
        return;
    }
    // Unindexed MPEG-TS / VOB disc streams have no packet index; scanning all packets
    // with ffprobe would download the entire multi-gigabyte disc image on startup.
    let is_disc_src = app
        .tokens
        .lock()
        .await
        .get(&token)
        .is_some_and(|u| u.contains("/disc/"));
    if is_disc_src {
        if let Some(j) = app.jobs.lock().await.get_mut(id) {
            j.copy_segments_done = true;
        }
        return;
    }
    let starts = probe_copy_segments(app, &local_src(app, &token)).await;
    let mut jobs = app.jobs.lock().await;
    if let Some(j) = jobs.get_mut(id) {
        j.copy_segments_done = true;
        if !starts.is_empty() {
            j.probe.copy_seg_starts = starts;
        }
    }
}

/// Seconds added to `-ss`/`-output_ts_offset` on stream-copy seek restarts.
pub const COPY_SEEK_EPS: f64 = 0.25;
pub const SEEK_AHEAD_SEGS: usize = 6;
pub const SEEK_DEBOUNCE_MS: u64 = 250;
const MAX_TOKENS: usize = 512;

pub struct Job {
    pub token: String,
    pub dir: PathBuf,
    pub child: Option<tokio::process::Child>,
    pub touched: Instant,
    pub query: String,
    /// Encoder chosen for this job ("libx264", "h264_vaapi" or "h264_amf").
    pub encoder_used: String,
    /// True once the job runs on libx264 (or copies video), so no HW fallback applies.
    pub fell_back: bool,
    pub probe: Probe,
    pub encode_start_seg: usize,
    pub last_restart: Instant,
    pub seek_lock: Arc<Mutex<()>>,
    pub pending_seek: Arc<AtomicUsize>,
    /// Segment-cache profile key (None when caching does not apply to this job).
    pub cache_key: Option<String>,
    /// Original source URL (kept in memory only, for recomputing the key after fallback).
    pub source_url: String,
    pub cache_hits: u64,
    pub cache_misses: u64,
    /// Highest segment index requested by the client.
    pub last_req_seg: usize,
    pub cache_tracking: std::sync::Mutex<CacheTracking>,
    pub route: &'static str,
    pub copy_segments_done: bool,
}

#[derive(Default)]
pub struct CacheTracking {
    /// First segments of seek runs; their copied audio may start early.
    bad: std::collections::HashSet<usize>,
    /// Segments already offered to the cache; evicted ones are not stored again.
    seen: std::collections::HashSet<usize>,
}

const PROBE_CACHE_MAX: usize = 256;
const PROBE_CACHE_TTL: Duration = Duration::from_secs(600);

type ProbeEntry = (Instant, serde_json::Value);
type ProbeCacheState = (HashMap<String, ProbeEntry>, VecDeque<String>);

pub struct ProbeCache {
    inner: Mutex<ProbeCacheState>,
    raw: Mutex<ProbeCacheState>,
}

impl ProbeCache {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new((HashMap::new(), VecDeque::new())),
            raw: Mutex::new((HashMap::new(), VecDeque::new())),
        }
    }

    pub(crate) fn key_for_url(url: &str) -> String {
        let mut h = Sha1::new();
        h.update(url.as_bytes());
        hex(&h.finalize())
    }

    async fn get_from(store: &Mutex<ProbeCacheState>, key: &str) -> Option<serde_json::Value> {
        let mut guard = store.lock().await;
        if let Some((ts, val)) = guard.0.get(key) {
            if ts.elapsed() < PROBE_CACHE_TTL {
                return Some(val.clone());
            }
            guard.0.remove(key);
        }
        None
    }

    async fn put_into(store: &Mutex<ProbeCacheState>, key: String, val: serde_json::Value) {
        let mut guard = store.lock().await;
        if !guard.0.contains_key(&key) {
            while guard.0.len() >= PROBE_CACHE_MAX {
                if let Some(old) = guard.1.pop_front() {
                    guard.0.remove(&old);
                } else {
                    break;
                }
            }
            guard.1.push_back(key.clone());
        }
        guard.0.insert(key, (Instant::now(), val));
    }

    pub(crate) async fn get(&self, key: &str) -> Option<serde_json::Value> {
        Self::get_from(&self.inner, key).await
    }

    pub(crate) async fn put(&self, key: String, val: serde_json::Value) {
        Self::put_into(&self.inner, key, val).await
    }

    pub(crate) async fn get_raw(&self, key: &str) -> Option<serde_json::Value> {
        Self::get_from(&self.raw, key).await
    }

    pub(crate) async fn put_raw(&self, key: String, val: serde_json::Value) {
        Self::put_into(&self.raw, key, val).await
    }
}

pub(crate) fn local_src(app: &Shared, token: &str) -> String {
    format!("http://127.0.0.1:{}/src/{}", app.cfg.port, token)
}

pub(crate) async fn register_token(app: &Shared, url: String) -> String {
    let token = random_token();
    let mut map = app.tokens.lock().await;
    if map.len() >= MAX_TOKENS {
        // Retain only tokens currently referenced by active jobs
        let active: std::collections::HashSet<String> = {
            let jobs = app.jobs.lock().await;
            jobs.values().map(|j| j.token.clone()).collect()
        };
        map.retain(|k, _| active.contains(k));
        if map.len() >= MAX_TOKENS {
            map.clear();
        }
    }
    map.insert(token.clone(), url);
    token
}

pub(crate) async fn ffprobe_json(app: &Shared, token: &str) -> Option<serde_json::Value> {
    let src = local_src(app, token);
    let fut = Command::new(&app.cfg.ffprobe)
        .args([
            "-v",
            "error",
            "-print_format",
            "json",
            "-show_streams",
            "-show_format",
            &src,
        ])
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .output();
    let out = tokio::time::timeout(Duration::from_secs(25), fut)
        .await
        .ok()?
        .ok()?;
    serde_json::from_slice(&out.stdout).ok()
}

#[derive(Default, Clone, Debug)]
pub struct Probe {
    pub vcodec: String,
    pub vprofile: String,
    pub vlevel: i32,
    pub width: u32,
    pub height: u32,
    pub pix_fmt: String,
    pub color_transfer: String,
    pub color_primaries: String,
    pub color_space: String,
    pub is_hdr: bool,
    pub is_dovi: bool,
    pub dv_profile: Option<u8>,
    pub dv_level: Option<u8>,
    pub dv_bl_compat_id: Option<u8>,
    pub dv_el_present: bool,
    pub vbitrate: u64,
    pub acodec: String,
    pub channels: u32,
    pub abitrate: u64,
    /// Every audio track in order: (codec, channels). Index = audioTrack=N.
    pub audio_tracks: Vec<(String, u32)>,
    /// Stream-copy VOD: source PTS (seconds) at which each HLS segment starts,
    /// following the HLS muxer's split rule. Empty when unknown or not copy.
    pub copy_seg_starts: Vec<f64>,
    pub format_bitrate: u64,
    pub duration: f64,
    pub ok: bool,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum DoviStripPlan {
    /// Normal mode (stripDoVi not requested) or source is not Dolby Vision.
    None,
    /// DV Profile 8.1 (or compatible HDR10 base layer): strip RPU with dovi_rpu=strip=1.
    StripRpuHdr10,
    /// DV Profile 8.4 (HLG base layer): strip RPU with dovi_rpu=strip=1; output is HLG.
    StripRpuHlg,
    /// DV Profile 8.2 (SDR base layer): strip RPU with dovi_rpu=strip=1; output is SDR.
    StripRpuSdr,
    /// DV Profile 7 (dual-layer BL+EL+RPU, HDR10 base layer): dovi_split=mode=bl,dovi_rpu=strip=1.
    SplitAndStripP7,
    /// DV Profile 5 (or Profile 10.0 / no compatible base layer): cannot strip without re-encoding.
    UnsupportedProfile5,
}

fn parse_u64_json(v: &serde_json::Value) -> Option<u64> {
    v.as_u64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
}

pub(crate) fn extract_dovi_info(
    s: &serde_json::Value,
) -> (bool, Option<u8>, Option<u8>, Option<u8>, bool) {
    let mut is_dovi = false;
    let mut dv_profile = None;
    let mut dv_level = None;
    let mut dv_bl_compat_id = None;
    let mut dv_el_present = false;
    if let Some(list) = s.get("side_data_list").and_then(|l| l.as_array()) {
        for d in list {
            let stype = d
                .get("side_data_type")
                .and_then(|t| t.as_str())
                .unwrap_or("");
            if stype.contains("DOVI") {
                is_dovi = true;
                if let Some(v) = d.get("dv_profile").and_then(parse_u64_json) {
                    dv_profile = Some(v as u8);
                }
                if let Some(v) = d.get("dv_level").and_then(parse_u64_json) {
                    dv_level = Some(v as u8);
                }
                if let Some(v) = d
                    .get("dv_bl_signal_compatibility_id")
                    .and_then(parse_u64_json)
                {
                    dv_bl_compat_id = Some(v as u8);
                }
                if let Some(v) = d.get("el_present_flag").and_then(parse_u64_json) {
                    dv_el_present = v != 0;
                }
            }
        }
    }
    (
        is_dovi,
        dv_profile,
        dv_level,
        dv_bl_compat_id,
        dv_el_present,
    )
}

pub(crate) fn summarize(v: &serde_json::Value) -> Probe {
    let mut p = Probe::default();
    if let Some(streams) = v.get("streams").and_then(|s| s.as_array()) {
        for s in streams {
            let kind = s.get("codec_type").and_then(|x| x.as_str()).unwrap_or("");
            let codec = s
                .get("codec_name")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_string();
            if kind == "video"
                && p.vcodec.is_empty()
                && !matches!(codec.as_str(), "mjpeg" | "png" | "bmp" | "gif")
            {
                p.vcodec = codec.clone();
                p.vprofile = s
                    .get("profile")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                p.vlevel = s.get("level").and_then(|x| x.as_i64()).unwrap_or(0) as i32;
                p.width = s.get("width").and_then(|x| x.as_u64()).unwrap_or(0) as u32;
                p.height = s.get("height").and_then(|x| x.as_u64()).unwrap_or(0) as u32;
                p.pix_fmt = s
                    .get("pix_fmt")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                p.color_transfer = s
                    .get("color_transfer")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                p.color_primaries = s
                    .get("color_primaries")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                p.color_space = s
                    .get("color_space")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_string();
                p.is_hdr = p.color_transfer == "smpte2084" || p.color_transfer == "arib-std-b67";
                let (is_dovi, dv_profile, dv_level, dv_bl_compat_id, dv_el_present) =
                    extract_dovi_info(s);
                p.is_dovi = is_dovi;
                p.dv_profile = dv_profile;
                p.dv_level = dv_level;
                p.dv_bl_compat_id = dv_bl_compat_id;
                p.dv_el_present = dv_el_present;
                p.vbitrate = s.get("bit_rate").and_then(parse_u64_json).unwrap_or(0);
            } else if kind == "audio" {
                p.audio_tracks.push((
                    codec.clone(),
                    s.get("channels").and_then(|x| x.as_u64()).unwrap_or(0) as u32,
                ));
            }
            if kind == "audio" && p.acodec.is_empty() {
                p.acodec = codec.clone();
                p.channels = s.get("channels").and_then(|x| x.as_u64()).unwrap_or(0) as u32;
                p.abitrate = s.get("bit_rate").and_then(parse_u64_json).unwrap_or(0);
            }
        }
    }
    if let Some(fmt) = v.get("format") {
        p.duration = fmt
            .get("duration")
            .and_then(|d| {
                d.as_str()
                    .and_then(|s| s.parse::<f64>().ok())
                    .or_else(|| d.as_f64())
            })
            .filter(|d| d.is_finite() && *d > 0.0)
            .unwrap_or(0.0);
        p.format_bitrate = fmt.get("bit_rate").and_then(parse_u64_json).unwrap_or(0);
    }
    p.ok = !p.vcodec.is_empty();
    p
}

pub(crate) fn query_bool(query: &str, names: &[&str]) -> bool {
    query_str(query, names)
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false)
}

pub(crate) fn query_u32(query: &str, names: &[&str]) -> Option<u32> {
    query_str(query, names).and_then(|v| v.parse::<u32>().ok())
}

pub(crate) fn strip_dovi_requested(query: &str) -> bool {
    query_bool(query, &["stripDoVi", "hdr10"])
        || query_str(query, &["doviMode", "dovi"])
            .map(|v| matches!(v.to_ascii_lowercase().as_str(), "hdr10" | "strip"))
            .unwrap_or(false)
}

pub(crate) fn force_video_transcode(query: &str) -> bool {
    query_bool(query, &["forceVideoTranscode", "forceTranscode"])
}

pub(crate) fn dovi_strip_plan(p: &Probe, query: &str) -> DoviStripPlan {
    if !strip_dovi_requested(query) || !p.is_dovi {
        return DoviStripPlan::None;
    }
    match p.dv_profile {
        Some(5) => DoviStripPlan::UnsupportedProfile5,
        Some(7) => DoviStripPlan::SplitAndStripP7,
        Some(8) => match p.dv_bl_compat_id {
            Some(0) => DoviStripPlan::UnsupportedProfile5,
            Some(4) => DoviStripPlan::StripRpuHlg,
            Some(2) => DoviStripPlan::StripRpuSdr,
            _ => DoviStripPlan::StripRpuHdr10,
        },
        Some(10) => match p.dv_bl_compat_id {
            Some(0) => DoviStripPlan::UnsupportedProfile5,
            Some(4) => DoviStripPlan::StripRpuHlg,
            Some(2) => DoviStripPlan::StripRpuSdr,
            _ => DoviStripPlan::StripRpuHdr10,
        },
        Some(4) => {
            if p.dv_el_present {
                DoviStripPlan::SplitAndStripP7
            } else {
                DoviStripPlan::StripRpuSdr
            }
        }
        _ => {
            if p.dv_bl_compat_id == Some(0) {
                DoviStripPlan::UnsupportedProfile5
            } else if p.dv_el_present {
                DoviStripPlan::SplitAndStripP7
            } else {
                DoviStripPlan::StripRpuHdr10
            }
        }
    }
}

fn is_high_bit_depth(pix_fmt: &str) -> bool {
    pix_fmt.contains("10") || pix_fmt.contains("12")
}

fn normalize_vcodec(c: &str) -> &str {
    match c {
        "h265" | "hevc10" | "h265-10" | "main10" => "hevc",
        "avc" | "avc1" => "h264",
        other => other,
    }
}

/// Codecs that FFmpeg's MPEG-TS HLS muxer can stream-copy cleanly.
fn mpegts_video_copy_supported(vcodec: &str) -> bool {
    matches!(vcodec, "h264" | "hevc" | "mpeg2video" | "av1")
}

pub(crate) fn effective_max_width(cfg: &Config, query: &str) -> u32 {
    query_u32(query, &["maxWidth"])
        .unwrap_or(cfg.max_width)
        .clamp(320, 3840)
}

pub(crate) fn video_copy_ok(p: &Probe, cfg: &Config, query: &str) -> bool {
    if !p.ok || force_video_transcode(query) {
        return false;
    }
    if strip_dovi_requested(query) {
        if dovi_strip_plan(p, query) == DoviStripPlan::UnsupportedProfile5 {
            return false;
        }
        return matches!(p.vcodec.as_str(), "hevc" | "h264" | "av1");
    }
    let allowed_v = query_all(query, "videoCodecs");
    let req_max_w = query_u32(query, &["maxWidth"]);
    // Legacy default for clients that send neither videoCodecs nor maxWidth.
    if allowed_v.is_empty() && req_max_w.is_none() {
        return p.vcodec == "h264"
            && !is_high_bit_depth(&p.pix_fmt)
            && (p.width <= cfg.max_width || p.width <= 1920);
    }
    if !mpegts_video_copy_supported(&p.vcodec) {
        return false;
    }
    let codec_allowed = if allowed_v.is_empty() {
        p.vcodec == "h264"
    } else {
        allowed_v.iter().any(|c| {
            let lc = c.to_ascii_lowercase();
            normalize_vcodec(&lc) == p.vcodec
        })
    };
    if !codec_allowed {
        return false;
    }
    let width_ok = match req_max_w {
        Some(mw) => p.width <= mw.clamp(320, 3840),
        None => p.width <= cfg.max_width || p.width <= 1920,
    };
    if !width_ok {
        return false;
    }
    let hi_bit = is_high_bit_depth(&p.pix_fmt);
    if p.vcodec == "h264" && hi_bit {
        return false;
    }
    if p.is_dovi && !query_bool(query, &["allowDoVi"]) {
        return false;
    }
    if p.is_hdr && !query_bool(query, &["allowHdr"]) {
        return false;
    }
    if hi_bit {
        let allows_10bit = query_bool(query, &["allow10bit", "allowHdr"])
            || query_u32(query, &["maxBitDepth"]).unwrap_or(8) >= 10
            || allowed_v.iter().any(|c| {
                let lc = c.to_ascii_lowercase();
                matches!(lc.as_str(), "hevc10" | "h265-10" | "main10")
            });
        if !allows_10bit {
            return false;
        }
    }
    true
}

/// Requested audio track (`audioTrack=N`, 0-based among audio streams). Out-of-range
/// or missing values fall back to the first audio track.
pub(crate) fn selected_audio_track(p: &Probe, query: &str) -> usize {
    let n = query_u32(query, &["audioTrack", "audioStreamIndex"]).unwrap_or(0) as usize;
    if n < p.audio_tracks.len() {
        n
    } else {
        0
    }
}

/// Probe summary adjusted to the selected audio track, so copy/transcode decisions
/// and codec strings describe the track that is actually mapped.
pub(crate) fn probe_for_audio(p: &Probe, query: &str) -> Probe {
    let n = selected_audio_track(p, query);
    let mut q = p.clone();
    if n > 0 {
        if let Some((codec, ch)) = p.audio_tracks.get(n) {
            q.acodec = codec.clone();
            q.channels = *ch;
        }
    }
    q
}

pub(crate) fn audio_copy_ok(p: &Probe, query: &str) -> bool {
    if !p.ok || p.acodec.is_empty() {
        return false;
    }
    let max_ch: u32 = query_u32(query, &["maxAudioChannels"])
        .unwrap_or(6)
        .clamp(1, 8);
    let allowed = query_all(query, "audioCodecs");
    let codec_ok = if !allowed.is_empty() {
        allowed.iter().any(|c| {
            c == "*" || c.eq_ignore_ascii_case("copy") || c.eq_ignore_ascii_case(&p.acodec)
        })
    } else {
        matches!(p.acodec.as_str(), "aac" | "ac3" | "eac3")
    };
    codec_ok && p.channels > 0 && p.channels <= max_ch
}

/// Canonical job ID for /roku.m3u8 that includes both the source URL and all
/// relevant playback/capability query parameters so mismatched requests never
/// collide on the same active job.
pub(crate) fn roku_job_id(url: &str, query: &str) -> String {
    let mut vcodecs: Vec<String> = query_all(query, "videoCodecs")
        .into_iter()
        .map(|s| s.to_ascii_lowercase())
        .collect();
    vcodecs.sort();
    vcodecs.dedup();
    let mut acodecs: Vec<String> = query_all(query, "audioCodecs")
        .into_iter()
        .map(|s| s.to_ascii_lowercase())
        .collect();
    acodecs.sort();
    acodecs.dedup();
    let max_w = query_u32(query, &["maxWidth"])
        .map(|v| v.to_string())
        .unwrap_or_default();
    let max_ch = query_u32(query, &["maxAudioChannels"])
        .map(|v| v.to_string())
        .unwrap_or_default();
    let max_bd = query_u32(query, &["maxBitDepth"])
        .map(|v| v.to_string())
        .unwrap_or_default();
    let strip = strip_dovi_requested(query);
    let force_v = force_video_transcode(query);
    let allow_hdr = query_bool(query, &["allowHdr"]);
    let allow_dovi = query_bool(query, &["allowDoVi"]);
    let allow_10 = query_bool(query, &["allow10bit"]);
    let audio_track = query_u32(query, &["audioTrack", "audioStreamIndex"]).unwrap_or(0);
    let key = format!(
        "{}|vc={}|mw={}|ac={}|mc={}|bd={}|sdv={}|fv={}|hdr={}|dv={}|b10={}|at={}",
        url,
        vcodecs.join(","),
        max_w,
        acodecs.join(","),
        max_ch,
        max_bd,
        strip as u8,
        force_v as u8,
        allow_hdr as u8,
        allow_dovi as u8,
        allow_10 as u8,
        audio_track,
    );
    crate::util::hash_id(&key)
}

/// Build accurate HLS EXT-X-STREAM-INF attributes (BANDWIDTH, CODECS, VIDEO-RANGE,
/// optional RESOLUTION) for the actual output of a job.
pub(crate) fn master_stream_inf(cfg: &Config, p: &Probe, query: &str) -> String {
    let copy_v = video_copy_ok(p, cfg, query);
    let sel = probe_for_audio(p, query);
    let p = &sel;
    let copy_a = audio_copy_ok(p, query);
    let dovi_plan = dovi_strip_plan(p, query);
    let eff_max_w = effective_max_width(cfg, query);

    let vcodec_str = if copy_v {
        match p.vcodec.as_str() {
            "h264" => {
                let prof = match p.vprofile.to_ascii_lowercase().as_str() {
                    "constrained baseline" | "baseline" => "42e0",
                    "main" => "4d40",
                    "high 10" => "6e00",
                    _ => "6400",
                };
                let lvl = if p.vlevel > 0 && p.vlevel <= 255 {
                    p.vlevel as u8
                } else if p.width > 1280 {
                    40
                } else {
                    31
                };
                format!("avc1.{}{:02x}", prof, lvl)
            }
            "hevc" => {
                let is_main10 =
                    p.vprofile.to_ascii_lowercase().contains("10") || is_high_bit_depth(&p.pix_fmt);
                let (prof_id, compat) = if is_main10 { (2, 4) } else { (1, 6) };
                let lvl = if p.vlevel > 0 {
                    p.vlevel
                } else if p.width > 1920 {
                    150
                } else {
                    120
                };
                format!("hvc1.{}.{}.L{}.B0", prof_id, compat, lvl)
            }
            "av1" => {
                let bits = if is_high_bit_depth(&p.pix_fmt) {
                    "10"
                } else {
                    "08"
                };
                format!("av01.0.08M.{}", bits)
            }
            _ => "avc1.64001f".to_string(),
        }
    } else if eff_max_w > 1280 {
        "avc1.640028".to_string()
    } else {
        "avc1.64001f".to_string()
    };

    let acodec_str = if p.ok && p.acodec.is_empty() {
        None
    } else if copy_a {
        Some(match p.acodec.as_str() {
            "ac3" => "ac-3",
            "eac3" => "ec-3",
            "mp3" => "mp4a.40.34",
            _ => "mp4a.40.2",
        })
    } else {
        Some("mp4a.40.2")
    };

    let codecs = match acodec_str {
        Some(a) => format!("{},{}", vcodec_str, a),
        None => vcodec_str,
    };

    let video_range = if !copy_v {
        "SDR"
    } else {
        match dovi_plan {
            DoviStripPlan::StripRpuHdr10 | DoviStripPlan::SplitAndStripP7 => "PQ",
            DoviStripPlan::StripRpuHlg => "HLG",
            DoviStripPlan::StripRpuSdr => "SDR",
            DoviStripPlan::None | DoviStripPlan::UnsupportedProfile5 => {
                match p.color_transfer.as_str() {
                    "smpte2084" => "PQ",
                    "arib-std-b67" => "HLG",
                    _ => "SDR",
                }
            }
        }
    };

    let audio_bw: u64 = if copy_a && p.abitrate > 0 {
        p.abitrate
    } else if p.channels > 2 {
        384_000
    } else {
        192_000
    };

    let bandwidth: u64 = if copy_v {
        if p.vbitrate > 0 {
            p.vbitrate.saturating_add(audio_bw)
        } else if p.format_bitrate > 0 {
            p.format_bitrate
        } else if p.width > 1920 {
            20_000_000
        } else if p.width > 1280 {
            8_000_000
        } else {
            4_000_000
        }
    } else {
        let v_est = if eff_max_w > 1920 {
            12_000_000
        } else if eff_max_w > 1280 {
            6_000_000
        } else {
            3_500_000
        };
        v_est + audio_bw
    };

    let res_attr = if p.width > 0 && p.height > 0 {
        let (rw, rh) = if copy_v || p.width <= eff_max_w {
            (p.width, p.height)
        } else {
            let scaled_h =
                (((p.height as u64 * eff_max_w as u64) / p.width as u64) & !1).max(2) as u32;
            (eff_max_w, scaled_h)
        };
        format!(",RESOLUTION={}x{}", rw, rh)
    } else {
        String::new()
    };

    format!(
        "#EXT-X-STREAM-INF:BANDWIDTH={},CODECS=\"{}\",VIDEO-RANGE={}{}",
        bandwidth, codecs, video_range, res_attr
    )
}

/// Seconds without a first segment before a hardware encoder is treated as failed.
pub const HW_FALLBACK_SECS: u64 = 10;

pub(crate) fn is_hw_encoder(enc: &str) -> bool {
    enc == "h264_vaapi" || enc == "h264_amf"
}

/// Resolve the configured encoder ("auto" picks VAAPI on Linux when the render node
/// exists, AMF on Windows, otherwise libx264). After a hardware failure, libx264 is
/// used for the rest of the process lifetime.
pub(crate) fn pick_encoder(app: &Shared) -> String {
    if app.hw_disabled.load(Ordering::Relaxed) {
        return "libx264".into();
    }
    match app.cfg.encoder.as_str() {
        "auto" => {
            if cfg!(target_os = "linux") && Path::new(&app.cfg.vaapi_device).exists() {
                "h264_vaapi".into()
            } else if cfg!(windows) {
                "h264_amf".into()
            } else {
                "libx264".into()
            }
        }
        "h264_vaapi" | "h264_amf" => app.cfg.encoder.clone(),
        _ => "libx264".into(),
    }
}

fn ffmpeg_args(
    cfg: &Config,
    p: &Probe,
    encoder: &str,
    src: &str,
    dir: &Path,
    query: &str,
    start_seg: usize,
) -> Vec<String> {
    let s = |x: &str| x.to_string();
    let mut a = vec![s("-nostdin"), s("-hide_banner"), s("-v"), s("error")];
    let copy_v = video_copy_ok(p, cfg, query);
    let sel = probe_for_audio(p, query);
    let p = &sel;
    let dovi_plan = dovi_strip_plan(p, query);
    let hwdec = match cfg.hwdecode.as_str() {
        "none" => s("none"),
        "auto" => {
            if encoder == "h264_vaapi" {
                s("vaapi")
            } else if encoder == "h264_amf" && cfg!(windows) {
                s("d3d11va")
            } else {
                s("none")
            }
        }
        other => other.to_string(),
    };
    let use_hwdec = !copy_v && p.ok && hwdec != "none" && is_hw_encoder(encoder);
    let vaapi_frames = use_hwdec && hwdec == "vaapi";
    if vaapi_frames {
        a.extend([
            s("-hwaccel"),
            s("vaapi"),
            s("-hwaccel_device"),
            cfg.vaapi_device.clone(),
            s("-hwaccel_output_format"),
            s("vaapi"),
        ]);
    } else if use_hwdec {
        a.extend([s("-hwaccel"), hwdec.clone()]);
    } else if encoder == "h264_vaapi" && !copy_v {
        a.extend([s("-vaapi_device"), cfg.vaapi_device.clone()]);
    }
    let nominal_start = start_seg as u64 * SEG_DUR;
    // Copied video is split on source keyframes, and the muxer cuts a new
    // segment at the first keyframe at or after k * SEG_DUR. Segment N of a
    // run from 0 therefore does not always start at N * SEG_DUR. Seeking to
    // N * SEG_DUR then lands on an earlier keyframe and every later segment
    // is shifted. Start at the keyframe where segment N really begins.
    let start_sec_f = if copy_v && start_seg > 0 {
        p.copy_seg_starts
            .get(start_seg)
            .copied()
            .unwrap_or(nominal_start as f64)
    } else {
        nominal_start as f64
    };
    let start_sec = nominal_start;
    // Stream copy with input seeking lands on the keyframe *before* an exact
    // keyframe timestamp, so a seek restart began one segment early and the
    // segment numbers no longer matched their content. With B-frames the
    // demuxer needs to land past the keyframe by roughly the reorder delay
    // (about 0.16 s observed for 2 B-frames), so aim 0.25 s past the segment
    // start and shift output timestamps by the same amount. Copied segments
    // then hold the same content as a run started from segment 0.
    let seek_eps = if copy_v && start_sec > 0 {
        COPY_SEEK_EPS
    } else {
        0.0
    };
    if start_sec > 0 {
        a.extend([s("-ss"), format!("{:.3}", start_sec_f + seek_eps)]);
    }
    a.extend([
        s("-i"),
        s(src),
        s("-map"),
        s("0:v:0"),
        s("-map"),
        format!("0:a:{}?", selected_audio_track(p, query)),
        s("-sn"),
        s("-dn"),
    ]);
    if copy_v {
        a.extend([s("-c:v"), s("copy")]);
        match dovi_plan {
            DoviStripPlan::StripRpuHdr10
            | DoviStripPlan::StripRpuHlg
            | DoviStripPlan::StripRpuSdr => {
                a.extend([s("-bsf:v"), s("dovi_rpu=strip=1")]);
            }
            DoviStripPlan::SplitAndStripP7 => {
                a.extend([s("-bsf:v"), s("dovi_split=mode=bl,dovi_rpu=strip=1")]);
            }
            DoviStripPlan::None | DoviStripPlan::UnsupportedProfile5 => {}
        }
    } else {
        let w = effective_max_width(cfg, query);
        match encoder {
            "h264_vaapi" => {
                if vaapi_frames {
                    a.extend([
                        s("-vf"),
                        format!("scale_vaapi=w='min({},iw)':h=-2:format=nv12", w),
                    ]);
                } else if use_hwdec {
                    a.extend([
                        s("-vf"),
                        format!(
                            "hwdownload,format=nv12,scale=w='min({},iw)':h=-2,format=nv12,hwupload",
                            w
                        ),
                    ]);
                } else {
                    a.extend([
                        s("-vf"),
                        format!("format=nv12,hwupload,scale_vaapi=w='min({},iw)':h=-2", w),
                    ]);
                }
                a.extend([
                    s("-c:v"),
                    s("h264_vaapi"),
                    s("-profile:v"),
                    s("high"),
                    s("-qp"),
                    s("23"),
                ]);
            }
            "h264_amf" => {
                a.extend([
                    s("-vf"),
                    format!("scale=w='min({},iw)':h=-2,format=nv12", w),
                ]);
                a.extend([
                    s("-c:v"),
                    s("h264_amf"),
                    s("-quality"),
                    s("speed"),
                    s("-profile:v"),
                    s("high"),
                ]);
            }
            _ => {
                a.extend([
                    s("-vf"),
                    format!("scale=w='min({},iw)':h=-2,format=yuv420p", w),
                ]);
                a.extend([
                    s("-c:v"),
                    s("libx264"),
                    s("-preset"),
                    cfg.preset.clone(),
                    s("-crf"),
                    cfg.crf.clone(),
                    s("-profile:v"),
                    s("high"),
                ]);
            }
        }
        a.extend([
            s("-force_key_frames"),
            format!("expr:gte(t,n_forced*{})", SEG_DUR),
        ]);
    }
    if !p.ok || !p.acodec.is_empty() {
        let max_ch: u32 = query_u32(query, &["maxAudioChannels"])
            .unwrap_or(6)
            .clamp(1, 6);
        if audio_copy_ok(p, query) {
            a.extend([s("-c:a"), s("copy")]);
        } else {
            let out_ch = if p.channels > 0 {
                p.channels.min(max_ch)
            } else {
                max_ch
            };
            let br = if out_ch <= 2 { "192k" } else { "384k" };
            a.extend([
                s("-c:a"),
                s("aac"),
                s("-ac"),
                out_ch.to_string(),
                s("-b:a"),
                s(br),
            ]);
        }
    }
    let vod = p.duration > 0.0;
    if start_sec > 0 {
        a.extend([
            s("-output_ts_offset"),
            format!("{:.3}", start_sec_f + seek_eps),
        ]);
    }
    a.extend([s("-f"), s("hls"), s("-hls_time"), SEG_DUR.to_string()]);
    if !vod {
        a.extend([s("-hls_init_time"), s("1")]);
    }
    let m3u8_name = if vod {
        format!("p_{}.m3u8", start_seg)
    } else {
        s("index.m3u8")
    };
    a.extend([
        s("-hls_list_size"),
        s("0"),
        s("-hls_segment_type"),
        s("mpegts"),
        s("-hls_flags"),
        s("temp_file+independent_segments"),
        s("-hls_playlist_type"),
        s("event"),
        s("-start_number"),
        start_seg.to_string(),
        s("-hls_segment_filename"),
        dir.join("seg%d.ts").to_string_lossy().into_owned(),
        dir.join(m3u8_name).to_string_lossy().into_owned(),
    ]);
    a
}

fn spawn_ffmpeg(app: &Shared, args: &[String]) -> Option<tokio::process::Child> {
    Command::new(&app.cfg.ffmpeg)
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| app.monitor.conversion_error())
        .ok()
}

/// Watch a hardware-encoded job: if ffmpeg exits or no segment of the current encode
/// run appears within HW_FALLBACK_SECS, restart the job with libx264 and make later
/// jobs use libx264 too.
fn watch_hw_encoder(app: &Shared, id: &str) {
    let app = app.clone();
    let id = id.to_string();
    tokio::spawn(async move {
        let t0 = Instant::now();
        let limit = Duration::from_secs(HW_FALLBACK_SECS);
        loop {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let mut jobs = app.jobs.lock().await;
            let Some(j) = jobs.get_mut(&id) else { return };
            if j.fell_back || !is_hw_encoder(&j.encoder_used) {
                return;
            }
            let produced = j.dir.join(format!("seg{}.ts", j.encode_start_seg)).exists()
                || (j.encode_start_seg == 0 && segments(&j.dir) > 0);
            if produced {
                // Hardware works for this run; stop watching until the next restart.
                return;
            }
            let exited = match j.child.as_mut() {
                Some(c) => matches!(c.try_wait(), Ok(Some(_))),
                None => true,
            };
            if !exited && t0.elapsed() < limit {
                continue;
            }
            if let Some(c) = j.child.as_mut() {
                let _ = c.kill().await;
            }
            let start = j.encode_start_seg;
            // Drop partial output of the failed run but keep finished segments.
            if let Ok(mut rd) = tokio::fs::read_dir(&j.dir).await {
                while let Ok(Some(e)) = rd.next_entry().await {
                    let n = e.file_name().to_string_lossy().to_string();
                    if n.ends_with(".tmp") || n.starts_with("p_") || n == "index.m3u8" {
                        let _ = tokio::fs::remove_file(e.path()).await;
                    }
                }
            }
            let src = local_src(&app, &j.token);
            let args = ffmpeg_args(&app.cfg, &j.probe, "libx264", &src, &j.dir, &j.query, start);
            j.child = spawn_ffmpeg(&app, &args);
            j.encoder_used = "libx264".into();
            j.fell_back = true;
            j.last_restart = Instant::now();
            if j.cache_key.is_some() {
                if let (Ok(mut t), Ok(rd)) = (j.cache_tracking.lock(), std::fs::read_dir(&j.dir)) {
                    for e in rd.flatten() {
                        if let Some(n) = parse_seg_num(&e.file_name().to_string_lossy()) {
                            t.seen.insert(n);
                        }
                    }
                }
            }
            let fallback_info = (
                j.source_url.clone(),
                j.query.clone(),
                j.probe.clone(),
                j.cache_key.is_some(),
                j.route,
            );
            drop(jobs);
            let (src_url, q, pr, had_key, route) = fallback_info;
            if had_key {
                let k = compute_cache_key(&app, &src_url, &pr, "libx264", &q, route).await;
                if let Some(j) = app.jobs.lock().await.get_mut(&id) {
                    j.cache_key = k;
                }
            }
            app.hw_disabled.store(true, Ordering::Relaxed);
            log_warn(&format!(
                "job {} hardware encoder {} ({}), fell back to libx264; later jobs use libx264",
                id,
                app.cfg.encoder,
                if exited {
                    "failed to start or exited"
                } else {
                    "no segment in time"
                }
            ));
            return;
        }
    });
}

pub(super) fn segments(dir: &Path) -> usize {
    if dir.join("seg0.ts").exists() {
        return 1;
    }
    std::fs::read_to_string(dir.join("index.m3u8"))
        .map(|t| t.matches("#EXTINF").count())
        .unwrap_or(0)
}

fn parse_seg_num(name: &str) -> Option<usize> {
    name.strip_prefix("seg")?.strip_suffix(".ts")?.parse().ok()
}

fn encode_head(dir: &Path, start_seg: usize) -> usize {
    let mut m = start_seg;
    while dir.join(format!("seg{}.ts", m)).exists() {
        m += 1;
    }
    m.saturating_sub(1).max(start_seg)
}

/// True when `seg` is numbered past the last segment a stream-copy run
/// produces. Unknown boundaries (fewer than 2 starts) never count as past.
pub(crate) fn copy_segment_past_end(starts: &[f64], seg: usize) -> bool {
    starts.len() >= 2 && seg >= starts.len()
}

/// Playlist for stream-copy VOD whose segment boundaries follow source
/// keyframes. Uses the simulated boundaries when known, otherwise the fixed
/// 2 s grid.
pub(super) fn build_copy_vod_playlist(duration: f64, starts: &[f64], prefix: &str) -> String {
    if starts.len() < 2 {
        return build_vod_playlist(duration, prefix);
    }
    let base = starts[0];
    let end = base + duration;
    let mut durs: Vec<f64> = Vec::with_capacity(starts.len());
    for (i, st) in starts.iter().enumerate() {
        let next = starts.get(i + 1).copied().unwrap_or(end);
        durs.push((next - st).max(0.001));
    }
    let target = durs.iter().cloned().fold(0.0, f64::max).ceil().max(1.0) as u64;
    let mut out = String::with_capacity(starts.len() * 32 + 160);
    out.push_str("#EXTM3U\n#EXT-X-VERSION:3\n");
    out.push_str(&format!("#EXT-X-TARGETDURATION:{}\n", target));
    out.push_str(
        "#EXT-X-MEDIA-SEQUENCE:0\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXT-X-INDEPENDENT-SEGMENTS\n",
    );
    for (i, d) in durs.iter().enumerate() {
        out.push_str(&format!("#EXTINF:{:.3},\n{}seg{}.ts\n", d, prefix, i));
    }
    out.push_str("#EXT-X-ENDLIST\n");
    out
}

pub(super) fn build_vod_playlist(duration: f64, prefix: &str) -> String {
    let seg_f = SEG_DUR as f64;
    let total = (duration / seg_f).ceil().max(1.0) as usize;
    let mut out = String::with_capacity(total * 32 + 160);
    out.push_str("#EXTM3U\n#EXT-X-VERSION:3\n");
    out.push_str(&format!("#EXT-X-TARGETDURATION:{}\n", SEG_DUR));
    out.push_str(
        "#EXT-X-MEDIA-SEQUENCE:0\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXT-X-INDEPENDENT-SEGMENTS\n",
    );
    for i in 0..total {
        let d = if i + 1 == total {
            let rem = duration - (i as f64) * seg_f;
            if rem > 0.05 && rem <= seg_f {
                rem
            } else {
                seg_f
            }
        } else {
            seg_f
        };
        out.push_str(&format!("#EXTINF:{:.3},\n{}seg{}.ts\n", d, prefix, i));
    }
    out.push_str("#EXT-X-ENDLIST\n");
    out
}

pub async fn kill_job(app: &Shared, id: &str, why: &str) {
    if app
        .jobs
        .lock()
        .await
        .get(id)
        .map(|j| j.cache_key.is_some())
        .unwrap_or(false)
    {
        harvest_job(app, id).await;
    }
    let job = app.jobs.lock().await.remove(id);
    if let Some(mut j) = job {
        if let Some(c) = j.child.as_mut() {
            let _ = c.kill().await;
        }
        if j.cache_key.is_some() {
            log(&format!(
                "job {} segment cache: {} hits, {} misses",
                id, j.cache_hits, j.cache_misses
            ));
        }
        app.tokens.lock().await.remove(&j.token);
        let _ = tokio::fs::remove_dir_all(&j.dir).await;
        log(&format!("job {} {}", id, why));
    }
}

/// Start (or reuse) a conversion of `url`, stored under `id`.
pub(super) async fn start_job_for(
    app: &Shared,
    id: &str,
    url: &str,
    query: &str,
    route: &'static str,
) -> Result<PathBuf, Response> {
    {
        let mut jobs = app.jobs.lock().await;
        if let Some(j) = jobs.get_mut(id) {
            j.touched = Instant::now();
            return Ok(j.dir.clone());
        }
    }
    let disc_resolved = match app.disc.resolve_if_disc(app, url).await {
        Ok(r) => r,
        Err(e) => return Err(e.into_response()),
    };
    let effective_url = disc_resolved
        .as_ref()
        .map(|d| d.virtual_url.clone())
        .unwrap_or_else(|| url.to_string());
    let token = register_token(app, effective_url).await;
    let t0 = Instant::now();
    let probe_key = ProbeCache::key_for_url(url);
    let (mut p, probe_cached) = if let Some(raw) = app.probe_cache.get_raw(&probe_key).await {
        (summarize(&raw), true)
    } else {
        match ffprobe_json(app, &token).await {
            Some(raw) => {
                app.probe_cache.put_raw(probe_key, raw.clone()).await;
                (summarize(&raw), false)
            }
            None => (Probe::default(), false),
        }
    };
    if let Some(ref d) = disc_resolved {
        if d.duration_secs > 0.0 {
            p.duration = d.duration_secs;
        }
    }
    let dovi_plan = dovi_strip_plan(&p, query);
    if dovi_plan == DoviStripPlan::UnsupportedProfile5 {
        app.tokens.lock().await.remove(&token);
        log_warn(&format!(
            "job {} refused: Dolby Vision profile {:?} (bl_compat={:?}) has no HDR10/SDR base layer",
            id, p.dv_profile, p.dv_bl_compat_id
        ));
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            axum::Json(serde_json::json!({
                "error": "Dolby Vision Profile 5 has no HDR10 base layer and cannot be remuxed to HDR10 without re-encoding",
                "dvProfile": p.dv_profile,
                "dvBlCompatId": p.dv_bl_compat_id,
            })),
        )
            .into_response());
    }
    let copy_v = video_copy_ok(&p, &app.cfg, query);
    let copy_a = audio_copy_ok(&p, query);
    log(&format!(
        "job {} probe {:.2}s (cached={}) ok={} video={} {}w audio={} {}ch dovi={:?} -> video {}, audio {}",
        id,
        t0.elapsed().as_secs_f32(),
        probe_cached,
        p.ok,
        if p.vcodec.is_empty() { "?" } else { &p.vcodec },
        p.width,
        if p.acodec.is_empty() {
            "none"
        } else {
            &p.acodec
        },
        p.channels,
        dovi_plan,
        if copy_v { "copy" } else { "transcode" },
        if copy_a { "copy" } else { "aac" }
    ));
    let dir = app.cfg.cache.join(id);
    let _ = tokio::fs::remove_dir_all(&dir).await;
    let _ = tokio::fs::create_dir_all(&dir).await;
    let src = local_src(app, &token);
    let encoder = pick_encoder(app);
    let cache_key = compute_cache_key(app, url, &p, &encoder, query, route).await;
    // Start encoding at segment 0 unless it is cached; the cache worker then keeps
    // ffmpeg ahead of playback, starting at the first uncached segment.
    let seg0_cached = match &cache_key {
        Some(k) => match app.seg_cache.get(k, 0).await {
            Some(d) => {
                materialize(&dir, 0, &d).await;
                true
            }
            None => false,
        },
        None => false,
    };
    let child = if seg0_cached {
        None
    } else {
        let args = ffmpeg_args(&app.cfg, &p, &encoder, &src, &dir, query, 0);
        spawn_ffmpeg(app, &args)
    };
    let watch = !seg0_cached && is_hw_encoder(&encoder) && !copy_v;
    app.jobs.lock().await.insert(
        id.to_string(),
        Job {
            token,
            dir: dir.clone(),
            child,
            touched: Instant::now(),
            query: query.to_string(),
            encoder_used: encoder,
            fell_back: !watch,
            probe: p,
            encode_start_seg: 0,
            last_restart: Instant::now(),
            seek_lock: Arc::new(Mutex::new(())),
            pending_seek: Arc::new(AtomicUsize::new(usize::MAX)),
            cache_key,
            source_url: url.to_string(),
            cache_hits: if seg0_cached { 1 } else { 0 },
            cache_misses: 0,
            last_req_seg: 0,
            cache_tracking: std::sync::Mutex::new(CacheTracking::default()),
            route,
            copy_segments_done: false,
        },
    );
    if watch {
        watch_hw_encoder(app, id);
    }
    Ok(dir)
}

pub(super) async fn wait_playlist(dir: &Path, max: Duration) -> String {
    let t0 = Instant::now();
    loop {
        if segments(dir) >= 1 || t0.elapsed() > max {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::fs::read_to_string(dir.join("index.m3u8"))
        .await
        .unwrap_or_default()
}

pub(super) fn m3u8(body: String) -> Response {
    (
        [
            (header::CONTENT_TYPE, "application/vnd.apple.mpegurl"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        body,
    )
        .into_response()
}

// ---------- Roku route ----------

pub async fn kill_all_jobs(app: &Shared, why: &str) {
    let ids: Vec<String> = app.jobs.lock().await.keys().cloned().collect();
    for id in ids {
        kill_job(app, &id, why).await;
    }
}

pub(super) async fn serve_file(app: &Shared, id: &str, name: &str) -> Response {
    if name.contains("..")
        || name.contains('/')
        || !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    let (dir, seek_lock, pending_seek, vod) = {
        let mut jobs = app.jobs.lock().await;
        match jobs.get_mut(id) {
            Some(j) => {
                j.touched = Instant::now();
                (
                    j.dir.clone(),
                    j.seek_lock.clone(),
                    j.pending_seek.clone(),
                    j.probe.duration > 0.0,
                )
            }
            None => return StatusCode::NOT_FOUND.into_response(),
        }
    };
    let path = dir.join(name);
    // Stream-copy VOD playlists list only the segments the muxer really
    // produces. A request past that list (a stale synthetic playlist, or a
    // client counting on the 2 s grid) used to restart ffmpeg near the end,
    // which wrote an earlier segment's content under the requested number.
    // Answer 404 instead, and never serve a leftover file with that number.
    if vod {
        if let Some(req_seg) = parse_seg_num(name) {
            ensure_copy_segments(app, id).await;
            let past_end = app
                .jobs
                .lock()
                .await
                .get(id)
                .map(|j| copy_segment_past_end(&j.probe.copy_seg_starts, req_seg))
                .unwrap_or(false);
            if past_end {
                return StatusCode::NOT_FOUND.into_response();
            }
        }
    }
    // Segment cache: prefer the cached copy (it is never the audio-early first segment
    // of a seek run), and remember where the client is so the worker keeps ffmpeg ahead.
    let cache_key = app
        .jobs
        .lock()
        .await
        .get(id)
        .and_then(|j| j.cache_key.clone());
    if let (Some(k), Some(req_seg)) = (&cache_key, parse_seg_num(name)) {
        {
            let mut jobs = app.jobs.lock().await;
            if let Some(j) = jobs.get_mut(id) {
                j.last_req_seg = req_seg;
            }
        }
        harvest_job(app, id).await;
        if let Some(d) = app.seg_cache.get(k, req_seg).await {
            let mut jobs = app.jobs.lock().await;
            if let Some(j) = jobs.get_mut(id) {
                j.cache_hits += 1;
            }
            drop(jobs);
            return ([(header::CONTENT_TYPE, "video/mp2t")], d).into_response();
        }
        let mut jobs = app.jobs.lock().await;
        if let Some(j) = jobs.get_mut(id) {
            j.cache_misses += 1;
        }
    }
    if cache_key.is_some() && vod {
        if let Some(req_seg) = parse_seg_num(name) {
            let bad = app
                .jobs
                .lock()
                .await
                .get(id)
                .map(|j| is_bad_segment(j, req_seg))
                .unwrap_or(false);
            if bad {
                let _guard = seek_lock.lock().await;
                let still_bad = {
                    let jobs = app.jobs.lock().await;
                    match jobs.get(id) {
                        Some(j) if is_bad_segment(j, req_seg) => {
                            let _ = tokio::fs::remove_file(&path).await;
                            {
                                let mut t =
                                    j.cache_tracking.lock().unwrap_or_else(|e| e.into_inner());
                                t.bad.remove(&req_seg);
                                t.seen.remove(&req_seg);
                            }
                            true
                        }
                        _ => false,
                    }
                };
                if still_bad {
                    restart_at(app, id, req_seg, "redo seek-first segment").await;
                }
            }
        }
    }
    if !path.exists() && vod {
        if let Some(req_seg) = parse_seg_num(name) {
            let need_seek = {
                let mut jobs = app.jobs.lock().await;
                if let Some(j) = jobs.get_mut(id) {
                    let head = encode_head(&j.dir, j.encode_start_seg);
                    let exited = j
                        .child
                        .as_mut()
                        .map(|c| matches!(c.try_wait(), Ok(Some(_))))
                        .unwrap_or(true);
                    req_seg < j.encode_start_seg || req_seg > head + SEEK_AHEAD_SEGS || exited
                } else {
                    false
                }
            };
            if need_seek {
                ensure_copy_segments(app, id).await;
                pending_seek.store(req_seg, Ordering::SeqCst);
                let _guard = seek_lock.lock().await;
                if !path.exists() {
                    let last = app.jobs.lock().await.get(id).map(|j| j.last_restart);
                    if let Some(lr) = last {
                        let min_gap = Duration::from_millis(SEEK_DEBOUNCE_MS);
                        if lr.elapsed() < min_gap {
                            tokio::time::sleep(min_gap - lr.elapsed()).await;
                        }
                    }
                    if pending_seek.load(Ordering::SeqCst) == req_seg && !path.exists() {
                        let mut jobs = app.jobs.lock().await;
                        if let Some(j) = jobs.get_mut(id) {
                            let head = encode_head(&j.dir, j.encode_start_seg);
                            let exited = j
                                .child
                                .as_mut()
                                .map(|c| matches!(c.try_wait(), Ok(Some(_))))
                                .unwrap_or(true);
                            if req_seg < j.encode_start_seg
                                || req_seg > head + SEEK_AHEAD_SEGS
                                || exited
                            {
                                if let Some(c) = j.child.as_mut() {
                                    let _ = c.kill().await;
                                }
                                let src = local_src(app, &j.token);
                                let mut enc = j.encoder_used.clone();
                                if is_hw_encoder(&enc) && app.hw_disabled.load(Ordering::Relaxed) {
                                    enc = "libx264".into();
                                    j.fell_back = true;
                                }
                                // With the segment cache, begin one segment early so the
                                // requested segment is a clean continuation (the first
                                // segment of a seek run can carry early audio).
                                let start_seg = if j.cache_key.is_some() {
                                    req_seg.saturating_sub(1)
                                } else {
                                    req_seg
                                };
                                if start_seg != req_seg && start_seg > 0 {
                                    preserve_before_overwrite(app, j, start_seg).await;
                                    let _ = tokio::fs::remove_file(
                                        j.dir.join(format!("seg{}.ts", start_seg)),
                                    )
                                    .await;
                                }
                                let args = ffmpeg_args(
                                    &app.cfg, &j.probe, &enc, &src, &j.dir, &j.query, start_seg,
                                );
                                j.child = spawn_ffmpeg(app, &args);
                                j.encoder_used = enc.clone();
                                if is_hw_encoder(&enc)
                                    && !video_copy_ok(&j.probe, &app.cfg, &j.query)
                                {
                                    j.fell_back = false;
                                    watch_hw_encoder(app, id);
                                }
                                mark_encode_start(j, start_seg);
                                j.encode_start_seg = start_seg;
                                j.last_restart = Instant::now();
                                j.touched = Instant::now();
                                log(&format!(
                                    "job {} seek -> seg{} ({}s)",
                                    id,
                                    req_seg,
                                    req_seg as u64 * SEG_DUR
                                ));
                            }
                        }
                    }
                }
            }
        }
    }
    let t0 = Instant::now();
    while !path.exists() && t0.elapsed() < Duration::from_secs(25) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    match tokio::fs::read(&path).await {
        Ok(d) => {
            let ct = if name.ends_with(".m3u8") {
                "application/vnd.apple.mpegurl"
            } else {
                "video/mp2t"
            };
            ([(header::CONTENT_TYPE, ct)], d).into_response()
        }
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

pub async fn reaper(app: Shared) {
    let mut tick = tokio::time::interval(Duration::from_secs(15));
    let mut cycle: u64 = 0;
    loop {
        tick.tick().await;
        cycle = cycle.wrapping_add(1);
        let idle = Duration::from_secs(app.cfg.idle_sec);
        let stale: Vec<String> = {
            let jobs = app.jobs.lock().await;
            jobs.iter()
                .filter(|(_, j)| j.touched.elapsed() > idle)
                .map(|(k, _)| k.clone())
                .collect()
        };
        for id in stale {
            kill_job(&app, &id, "idle timeout").await;
        }
        // Every ~5 minutes, evict idle archive/nzb/ftp entries & stale tokens
        if cycle % 2 == 0 {
            app.nzb.pool.evict_idle().await;
        }
        if cycle % 4 == 0 {
            app.seg_cache.sweep().await;
            if let Some(ref t) = app.torrents {
                let _ = t.pause_idle_torrents().await;
            }
        }
        if cycle % 20 == 0 {
            app.archives.evict_idle(&app.cfg.cache).await;
            app.nzb.evict_idle().await;
            app.ftp.evict_idle().await;
            let active: std::collections::HashSet<String> = {
                let jobs = app.jobs.lock().await;
                jobs.values().map(|j| j.token.clone()).collect()
            };
            let mut toks = app.tokens.lock().await;
            if toks.len() > active.len() + 64 {
                toks.retain(|k, _| active.contains(k));
            }
            if let Some(ref t) = app.torrents {
                t.enforce_cache_limit(None).await;
            }
        }
        if app.jobs.lock().await.len() > app.cfg.max_transcodes {
            log_warn("active transcode jobs exceed max_transcodes");
        }
    }
}

// ---------- converted-segment cache ----------

/// How many segments past the client's latest request the encoder may run before it
/// is paused (only when the segment cache is active for the job).
pub const CACHE_READAHEAD_SEGS: usize = 15;

fn profile_string(app: &Shared, p: &Probe, encoder: &str, query: &str, route: &str) -> String {
    let copy_v = video_copy_ok(p, &app.cfg, query);
    let eff_max_w = effective_max_width(&app.cfg, query);
    let max_ch: u32 = query_u32(query, &["maxAudioChannels"])
        .unwrap_or(6)
        .clamp(1, 6);
    let mut allowed = query_all(query, "audioCodecs");
    allowed.sort();
    let mut vallowed = query_all(query, "videoCodecs");
    vallowed.sort();
    format!(
        "v3|enc={}|copyv={}|maxw={}|preset={}|crf={}|hwdec={}|vc={}|sdv={}|fv={}|acodec={}|ach={}|maxch={}|allowed={}|seg={}|route={route}|mpegts",
        if copy_v { "copy" } else { encoder },
        copy_v,
        eff_max_w,
        app.cfg.preset,
        app.cfg.crf,
        app.cfg.hwdecode,
        vallowed.join(",").to_ascii_lowercase(),
        strip_dovi_requested(query) as u8,
        force_video_transcode(query) as u8,
        p.acodec,
        p.channels,
        max_ch,
        allowed.join(",").to_ascii_lowercase(),
        SEG_DUR
    ) + &format!("|at={}", selected_audio_track(p, query))
}

async fn source_validators(app: &Shared, url: &str) -> String {
    // The relay client follows redirects, which debrid links commonly use.
    let mut resp = app
        .relay_client
        .head(url)
        .timeout(Duration::from_secs(3))
        .send()
        .await;
    if let Ok(r) = &resp {
        let unsupported = matches!(
            r.status(),
            StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED | StatusCode::FORBIDDEN
        );
        let no_metadata = r.status().is_success()
            && !r.headers().contains_key(header::CONTENT_LENGTH)
            && !r.headers().contains_key(header::ETAG)
            && !r.headers().contains_key(header::LAST_MODIFIED);
        if unsupported || no_metadata {
            resp = app
                .relay_client
                .get(url)
                .header(header::RANGE, "bytes=0-0")
                .timeout(Duration::from_secs(3))
                .send()
                .await;
        }
    }
    let Ok(r) = resp else {
        return String::new();
    };
    if !r.status().is_success() {
        return String::new();
    }
    let h = |n: header::HeaderName| {
        r.headers()
            .get(n)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string()
    };
    let len = if r.status() == StatusCode::PARTIAL_CONTENT {
        h(header::CONTENT_RANGE)
            .rsplit('/')
            .next()
            .unwrap_or("")
            .to_string()
    } else {
        h(header::CONTENT_LENGTH)
    };
    format!(
        "len={};etag={};lm={}",
        len,
        h(header::ETAG),
        h(header::LAST_MODIFIED)
    )
}

/// Cache key for this source and output profile. Only VOD sources whose video is
/// re-encoded (fixed 2 s keyframes) are cached, because copied video is split on the
/// source keyframes and segment boundaries are not reproducible across seeks.
async fn compute_cache_key(
    app: &Shared,
    url: &str,
    p: &Probe,
    encoder: &str,
    query: &str,
    route: &str,
) -> Option<String> {
    if !app.seg_cache.enabled() || !p.ok || p.duration <= 0.0 || video_copy_ok(p, &app.cfg, query) {
        return None;
    }
    let identity = segcache::source_identity(url);
    let validators = if identity.starts_with("torrent:") {
        String::new()
    } else {
        source_validators(app, url).await
    };
    Some(segcache::cache_key(
        &identity,
        &validators,
        &profile_string(app, p, encoder, query, route),
    ))
}

pub(crate) fn monitor_job_running(j: &mut Job) -> bool {
    child_running(j)
}

pub(crate) fn monitor_video_copy(app: &crate::App, j: &Job) -> bool {
    video_copy_ok(&j.probe, &app.cfg, &j.query)
}

fn child_running(j: &mut Job) -> bool {
    match j.child.as_mut() {
        Some(c) => matches!(c.try_wait(), Ok(None)),
        None => false,
    }
}

fn seg_exists(dir: &Path, n: usize) -> bool {
    dir.join(format!("seg{}.ts", n)).exists()
}

/// Copy finished segments of a job into the cache. The first segment of a run that
/// started from a seek is skipped: its audio can begin several seconds early.
async fn harvest_job(app: &Shared, id: &str) {
    let Some((dir, key)) = app
        .jobs
        .lock()
        .await
        .get(id)
        .and_then(|j| j.cache_key.clone().map(|k| (j.dir.clone(), k)))
    else {
        return;
    };
    let Ok(mut rd) = tokio::fs::read_dir(&dir).await else {
        return;
    };
    while let Ok(Some(e)) = rd.next_entry().await {
        let name = e.file_name().to_string_lossy().to_string();
        let Some(n) = parse_seg_num(&name) else {
            continue;
        };
        let skip = {
            let jobs = app.jobs.lock().await;
            match jobs.get(id) {
                Some(j) if j.dir == dir => {
                    let t = j.cache_tracking.lock().unwrap_or_else(|e| e.into_inner());
                    t.bad.contains(&n) || t.seen.contains(&n)
                }
                _ => return,
            }
        };
        if skip {
            continue;
        }
        let d = match tokio::fs::read(e.path()).await {
            Ok(d) if !d.is_empty() => d,
            _ => continue,
        };
        {
            let jobs = app.jobs.lock().await;
            let Some(j) = jobs.get(id) else { return };
            if j.dir != dir || j.cache_key.as_deref() != Some(key.as_str()) {
                continue;
            }
            let mut t = j.cache_tracking.lock().unwrap_or_else(|e| e.into_inner());
            if t.bad.contains(&n) || !t.seen.insert(n) {
                continue;
            }
        }
        app.seg_cache.put(key.as_str(), n, &d).await;
    }
}

fn is_bad_segment(j: &Job, n: usize) -> bool {
    j.cache_tracking
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .bad
        .contains(&n)
}

/// Prepare tracking for a new encode starting at the given segment.
fn mark_encode_start(j: &Job, segment: usize) {
    if j.cache_key.is_none() || segment == 0 {
        return;
    }
    let mut t = j.cache_tracking.lock().unwrap_or_else(|e| e.into_inner());
    t.bad.insert(segment);
    t.seen.remove(&segment);
}

async fn materialize(dir: &Path, n: usize, data: &[u8]) {
    let tmp = dir.join(format!("seg{}.cache.tmp", n));
    if tokio::fs::write(&tmp, data).await.is_ok() {
        let _ = tokio::fs::rename(&tmp, dir.join(format!("seg{}.ts", n))).await;
    }
}

/// First segment >= from that is neither in the job dir nor in the cache.
async fn first_gap(
    app: &Shared,
    dir: &Path,
    key: &str,
    from: usize,
    limit: usize,
) -> Option<usize> {
    for n in from..=limit {
        if seg_exists(dir, n) {
            continue;
        }
        if app.seg_cache.contains(key, n).await {
            continue;
        }
        return Some(n);
    }
    None
}

/// Start ffmpeg at segment `start` for job `id`.
async fn restart_at(app: &Shared, id: &str, start: usize, why: &str) {
    ensure_copy_segments(app, id).await;
    let start = start.saturating_sub(1);
    let mut jobs = app.jobs.lock().await;
    let Some(j) = jobs.get_mut(id) else { return };
    if let Some(c) = j.child.as_mut() {
        let _ = c.kill().await;
    }
    // The first segment of the new run will carry early audio; drop a stale copy.
    if start > 0 {
        preserve_before_overwrite(app, j, start).await;
        let _ = tokio::fs::remove_file(j.dir.join(format!("seg{}.ts", start))).await;
    }
    let src = local_src(app, &j.token);
    let mut enc = j.encoder_used.clone();
    if is_hw_encoder(&enc) && app.hw_disabled.load(Ordering::Relaxed) {
        enc = "libx264".into();
        j.fell_back = true;
    }
    let args = ffmpeg_args(&app.cfg, &j.probe, &enc, &src, &j.dir, &j.query, start);
    j.child = spawn_ffmpeg(app, &args);
    j.encoder_used = enc.clone();
    let watch = is_hw_encoder(&enc) && !video_copy_ok(&j.probe, &app.cfg, &j.query);
    if watch {
        j.fell_back = false;
    }
    mark_encode_start(j, start);
    j.encode_start_seg = start;
    j.last_restart = Instant::now();
    drop(jobs);
    if watch {
        watch_hw_encoder(app, id);
    }
    log(&format!(
        "job {} {} -> seg{} ({}s)",
        id,
        why,
        start,
        start as u64 * SEG_DUR
    ));
}

/// Periodic cache maintenance: harvest finished segments, pause encoders that ran far
/// ahead of the client or reached cached segments, and fill the next gap ahead of playback.
pub async fn cache_worker(app: Shared) {
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    loop {
        tick.tick().await;
        if !app.seg_cache.enabled() {
            continue;
        }
        let ids: Vec<String> = app.jobs.lock().await.keys().cloned().collect();
        for id in ids {
            harvest_job(&app, &id).await;
            maintain_job(&app, &id).await;
        }
    }
}

async fn maintain_job(app: &Shared, id: &str) {
    let lock = app.jobs.lock().await.get(id).map(|j| j.seek_lock.clone());
    let Some(lock) = lock else { return };
    let Ok(_guard) = lock.try_lock() else { return };
    let Some((dir, key, last_req, total, start)) = app.jobs.lock().await.get(id).and_then(|j| {
        j.cache_key.clone().map(|k| {
            (
                j.dir.clone(),
                k,
                j.last_req_seg,
                (j.probe.duration / SEG_DUR as f64).ceil().max(1.0) as usize,
                j.encode_start_seg,
            )
        })
    }) else {
        return;
    };
    let last = total.saturating_sub(1);
    let (running, head) = {
        let mut jobs = app.jobs.lock().await;
        let Some(j) = jobs.get_mut(id) else { return };
        let r = child_running(j);
        (r, encode_head(&j.dir, j.encode_start_seg))
    };
    if running {
        let produced_any = seg_exists(&dir, start);
        let next = if produced_any { head + 1 } else { start };
        let far_ahead = produced_any && head > last_req + CACHE_READAHEAD_SEGS;
        let next_cached = produced_any && next <= last && app.seg_cache.contains(&key, next).await;
        if far_ahead || next_cached {
            harvest_job(app, id).await;
            let mut jobs = app.jobs.lock().await;
            if let Some(j) = jobs.get_mut(id) {
                if let Some(c) = j.child.as_mut() {
                    let _ = c.kill().await;
                }
                j.child = None;
            }
        }
        return;
    }
    if last_req > last {
        return;
    }
    let hi = (last_req + CACHE_READAHEAD_SEGS).min(last);
    if let Some(gap) = first_gap(app, &dir, &key, last_req, hi).await {
        {
            if !seg_exists(&dir, gap) && !app.seg_cache.contains(&key, gap).await {
                let still_idle = {
                    let mut jobs = app.jobs.lock().await;
                    jobs.get_mut(id)
                        .map(|j| {
                            !child_running(j)
                                && (j.last_restart.elapsed() >= Duration::from_millis(600))
                        })
                        .unwrap_or(false)
                };
                if still_idle {
                    restart_at(app, id, gap, "cache fill").await;
                }
            }
        }
    }
}

async fn preserve_before_overwrite(app: &Shared, j: &Job, n: usize) {
    let Some(key) = &j.cache_key else { return };
    let eligible = {
        let mut t = j.cache_tracking.lock().unwrap_or_else(|e| e.into_inner());
        if t.bad.contains(&n) {
            false
        } else {
            t.seen.insert(n)
        }
    };
    if eligible {
        if let Ok(d) = tokio::fs::read(j.dir.join(format!("seg{}.ts", n))).await {
            if !d.is_empty() {
                app.seg_cache.put(key, n, &d).await;
            }
        }
    }
}

#[cfg(test)]
mod rs51_tests {
    use super::*;

    #[test]
    fn audio_track_selection() {
        let p = Probe {
            audio_tracks: vec![("aac".into(), 2), ("ac3".into(), 6), ("aac".into(), 2)],
            ..Default::default()
        };
        assert_eq!(selected_audio_track(&p, ""), 0);
        assert_eq!(selected_audio_track(&p, "audioTrack=1"), 1);
        assert_eq!(selected_audio_track(&p, "audioTrack=7"), 0);
        let q = probe_for_audio(&p, "audioTrack=1");
        assert_eq!(q.acodec, "ac3");
        assert_eq!(q.channels, 6);
    }
}

#[cfg(test)]
mod rs51_copy_tests {
    use super::*;

    #[test]
    fn copy_segments_follow_muxer_grid() {
        // DV P8.1 loop sample: first GOP 1.872 s is not split, later GOPs are.
        let kf = [
            0.0, 1.872, 3.872, 5.872, 8.075, 9.947, 11.947, 13.947, 16.150, 18.022,
        ];
        let starts = simulate_copy_segments(0.0, &kf);
        assert_eq!(
            starts,
            vec![0.0, 3.872, 5.872, 8.075, 9.947, 11.947, 13.947, 16.150, 18.022]
        );
    }

    #[test]
    fn copy_segments_regular_two_second_gop() {
        let kf: Vec<f64> = (0..10).map(|i| i as f64 * 2.0).collect();
        let starts = simulate_copy_segments(0.0, &kf);
        assert_eq!(starts, kf);
    }

    #[test]
    fn copy_segment_past_real_end_is_out_of_range() {
        // HDR10 stripDoVi sample: 323 s, muxer writes 159 segments while the
        // fixed 2 s grid would advertise 162. Indices 159..161 are past the end.
        let starts: Vec<f64> = (0..159).map(|i| i as f64 * 2.03).collect();
        assert!(!copy_segment_past_end(&starts, 158));
        assert!(copy_segment_past_end(&starts, 159));
        assert!(copy_segment_past_end(&starts, 161));
        assert!(!copy_segment_past_end(&[], 500));
        let pl = build_copy_vod_playlist(323.0, &starts, "");
        assert!(pl.contains("seg158.ts"));
        assert!(!pl.contains("seg159.ts"));
    }

    #[test]
    fn copy_playlist_lists_real_segments_only() {
        let pl = build_copy_vod_playlist(10.0, &[0.0, 3.872, 5.872, 8.075], "s/x/");
        assert_eq!(pl.matches("#EXTINF").count(), 4);
        assert!(pl.contains("#EXTINF:3.872,\ns/x/seg0.ts"));
        assert!(pl.contains("#EXTINF:1.925,\ns/x/seg3.ts"));
        assert!(pl.contains("#EXT-X-TARGETDURATION:4"));
    }
}
