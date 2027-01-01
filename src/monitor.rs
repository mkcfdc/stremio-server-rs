//! Lightweight, aggregate-only monitoring: GET /status and GET /metrics.
//!
//! Responses contain aggregate numbers, booleans and fixed labels only, plus the
//! server's own HTTPS address so users can find it. Collection never
//! waits for a lock: if a component is busy, its previous snapshot is reused.

use crate::{settings::SERVER_VERSION, App, Config, Shared};
use axum::{
    body::Body,
    extract::{Request, State},
    http::{header, Method, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use bytes::Bytes;
use http_body::{Frame, SizeHint};
use serde_json::{json, Value};
use std::{
    fmt::Write as _,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, OnceLock,
    },
    task::{Context, Poll},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const R: Ordering = Ordering::Relaxed;

#[derive(Default)]
pub(crate) struct Counters {
    active_streams: AtomicU64,
    streams_total: AtomicU64,
    stream_bytes: AtomicU64,
    http_4xx: AtomicU64,
    http_5xx: AtomicU64,
    stream_errors: AtomicU64,
    pub(crate) conversion_errors: AtomicU64,
    nzb: NzbCounters,
}

#[derive(Default)]
struct NzbCounters {
    active: AtomicU64,
    total: AtomicU64,
    bytes: AtomicU64,
    errors: AtomicU64,
    active_sessions: AtomicU64,
    // Hashed session identifiers, retained only while a response is active.
    sessions: Mutex<std::collections::HashMap<[u8; 20], u64>>,
}

#[derive(Clone, Copy)]
pub(crate) struct NzbSession([u8; 20]);

pub(crate) fn nzb_session(key: &str) -> NzbSession {
    use sha1::{Digest, Sha1};
    let mut h = Sha1::new();
    h.update(key.as_bytes());
    NzbSession(h.finalize().into())
}

#[derive(Default, Clone)]
struct NzbSnapshot {
    active: u64,
    sessions: u64,
    stored: u64,
    total: u64,
    bytes: u64,
    speed: f64,
    errors: u64,
    nntp: crate::nzb::NntpSummary,
    providers: Vec<crate::nzb::ProviderSummary>,
}

#[derive(Default, Clone, Copy)]
struct Conversions {
    hlsv2: u64,
    roku: u64,
    running: u64,
    encoder: Option<&'static str>,
}

struct Sample {
    at: Instant,
    cpu_ticks: u64,
    cpu_percent: f64,
    stream_bytes: u64,
    stream_speed: f64,
    nzb_bytes: u64,
    nzb_speed: f64,
}

pub struct Monitor {
    started: Instant,
    base_encoder: &'static str,
    counters: Arc<Counters>,
    // Held only for short, non-blocking in-memory updates.
    previous: Mutex<Previous>,
}

struct Previous {
    sample: Sample,
    conversions: Conversions,
    cache: (u64, u64),
    nzb_stored: u64,
}

/// Whether any media stream or conversion is currently active.
pub(crate) fn is_busy(app: &App) -> bool {
    let c = &app.monitor.counters;
    if c.active_streams.load(R) > 0 || c.nzb.active.load(R) > 0 {
        return true;
    }
    if app
        .torrents
        .as_ref()
        .is_some_and(|t| t.monitor_summary().active > 0)
    {
        return true;
    }
    match app.jobs.try_lock() {
        Ok(mut jobs) => jobs.values_mut().any(crate::hls::monitor_job_running),
        // A busy jobs lock is treated as activity; prewarming can wait.
        Err(_) => true,
    }
}

pub(crate) fn parse_enabled(v: &str) -> bool {
    !matches!(
        v.trim().to_ascii_lowercase().as_str(),
        "0" | "false" | "off" | "no"
    )
}

fn encoder_name(s: &str) -> &'static str {
    match s {
        "h264_vaapi" => "h264_vaapi",
        "h264_amf" => "h264_amf",
        _ => "libx264",
    }
}

fn clock_ticks() -> f64 {
    static TICKS: OnceLock<f64> = OnceLock::new();
    *TICKS.get_or_init(|| {
        // AT_CLKTCK from the ELF auxiliary vector; Linux normally uses 100.
        let w = std::mem::size_of::<usize>();
        if let Ok(data) = std::fs::read("/proc/self/auxv") {
            for pair in data.chunks_exact(w * 2) {
                let word = |b: &[u8]| {
                    let mut a = [0u8; std::mem::size_of::<usize>()];
                    a.copy_from_slice(b);
                    usize::from_ne_bytes(a)
                };
                let key = word(&pair[..w]);
                let val = word(&pair[w..]);
                if key == 0 {
                    break;
                }
                if key == 17 && val > 0 {
                    return val as f64;
                }
            }
        }
        100.0
    })
}

fn parse_cpu_ticks(stat: &str) -> Option<u64> {
    // The process name is enclosed in parentheses and may itself contain them.
    let rest = &stat[stat.rfind(')')? + 1..];
    let mut fields = rest.split_ascii_whitespace();
    let utime: u64 = fields.nth(11)?.parse().ok()?;
    let stime: u64 = fields.next()?.parse().ok()?;
    Some(utime + stime)
}

fn read_cpu_ticks() -> Option<u64> {
    std::fs::read_to_string("/proc/self/stat")
        .ok()
        .as_deref()
        .and_then(parse_cpu_ticks)
}

fn parse_rss(status: &str) -> u64 {
    status
        .lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))
        .and_then(|v| v.split_ascii_whitespace().next())
        .and_then(|v| v.parse::<u64>().ok())
        .map(|kb| kb * 1024)
        .unwrap_or(0)
}

fn cpu_percent(delta_ticks: u64, elapsed: Duration, ticks_per_sec: f64) -> f64 {
    if elapsed.is_zero() || ticks_per_sec <= 0.0 {
        return 0.0;
    }
    delta_ticks as f64 / ticks_per_sec / elapsed.as_secs_f64() * 100.0
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

impl Monitor {
    pub fn new(cfg: &Config) -> Self {
        let base_encoder = match cfg.encoder.as_str() {
            "auto" => {
                if cfg!(target_os = "linux") && std::path::Path::new(&cfg.vaapi_device).exists() {
                    "h264_vaapi"
                } else if cfg!(windows) {
                    "h264_amf"
                } else {
                    "libx264"
                }
            }
            e => encoder_name(e),
        };
        let linux = cfg!(target_os = "linux");
        if linux {
            let _ = clock_ticks();
        }
        Self {
            started: Instant::now(),
            base_encoder,
            counters: Arc::new(Counters::default()),
            previous: Mutex::new(Previous {
                sample: Sample {
                    at: Instant::now(),
                    cpu_ticks: if linux {
                        read_cpu_ticks().unwrap_or(0)
                    } else {
                        0
                    },
                    cpu_percent: 0.0,
                    stream_bytes: 0,
                    stream_speed: 0.0,
                    nzb_bytes: 0,
                    nzb_speed: 0.0,
                },
                conversions: Conversions::default(),
                cache: (0, 0),
                nzb_stored: 0,
            }),
        }
    }

    #[cfg(test)]
    pub(crate) fn rewind_sample_for_test(&self) {
        let mut p = lock(&self.previous);
        p.sample.at = Instant::now() - Duration::from_secs(1);
        p.sample.stream_bytes = 0;
        p.sample.nzb_bytes = 0;
    }

    pub(crate) fn conversion_error(&self) {
        self.counters.conversion_errors.fetch_add(1, R);
    }
}

// Torrent and TLS components are independent of the App at construction.
static TORRENT_ERRORS: AtomicU64 = AtomicU64::new(0);
static HTTPS_ERRORS: AtomicU64 = AtomicU64::new(0);

pub(crate) fn torrent_error() {
    TORRENT_ERRORS.fetch_add(1, R);
}

pub(crate) fn https_error() {
    HTTPS_ERRORS.fetch_add(1, R);
}

#[derive(Default, Clone, Copy, Debug)]
pub(crate) struct TorrentSummary {
    pub total: u64,
    pub active: u64,
    pub download_speed: u64,
    pub upload_speed: u64,
    pub peers: u64,
    pub errors: u64,
}

#[derive(Default, Clone)]
pub(crate) struct HttpsSummary {
    pub state: &'static str,
    pub enabled: bool,
    pub listening: bool,
    pub expires_at: u64,
    pub url: Option<String>,
}

struct Snapshot {
    healthy: bool,
    uptime: u64,
    direct: u64,
    streams_total: u64,
    stream_bytes: u64,
    stream_speed: f64,
    nzb: NzbSnapshot,
    torrents_enabled: bool,
    torrents: TorrentSummary,
    conv: Conversions,
    encoder: &'static str,
    hw_fallback: bool,
    cpu: f64,
    cpu_seconds: f64,
    rss: u64,
    cache: Value,
    https: HttpsSummary,
    cert_remaining: u64,
    errors: [u64; 6],
    errors_total: u64,
}

const ERROR_NAMES: [&str; 6] = [
    "http4xx",
    "http5xx",
    "stream",
    "conversion",
    "torrent",
    "https",
];

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn collect(app: &App) -> Snapshot {
    let mon = &app.monitor;
    let c = &mon.counters;
    let cpu_ticks = if cfg!(target_os = "linux") {
        read_cpu_ticks()
    } else {
        None
    };
    let rss = if cfg!(target_os = "linux") {
        std::fs::read_to_string("/proc/self/status")
            .map(|s| parse_rss(&s))
            .unwrap_or(0)
    } else {
        0
    };

    let fresh_conv = app.jobs.try_lock().ok().map(|mut jobs| {
        let mut conv = Conversions::default();
        let mut latest: Option<Instant> = None;
        for j in jobs.values_mut() {
            match j.route {
                "hlsv2" => conv.hlsv2 += 1,
                "roku" => conv.roku += 1,
                _ => {}
            }
            if crate::hls::monitor_job_running(j) {
                conv.running += 1;
            }
            if latest.map(|t| j.touched >= t).unwrap_or(true) {
                latest = Some(j.touched);
                conv.encoder = Some(if crate::hls::monitor_video_copy(app, j) {
                    "copy"
                } else {
                    encoder_name(&j.encoder_used)
                });
            }
        }
        conv
    });
    let fresh_cache = app.seg_cache.try_size();
    let torrents = app
        .torrents
        .as_ref()
        .map(|t| t.monitor_summary())
        .unwrap_or_default();

    let stream_bytes = c.stream_bytes.load(R);
    let nzb_bytes = c.nzb.bytes.load(R);
    let fresh_nzb = app
        .nzb
        .entries
        .try_lock()
        .ok()
        .map(|entries| entries.len() as u64);
    let (conv, cache_size, cpu, stream_speed, nzb_speed, nzb_stored) = {
        let mut p = lock(&mon.previous);
        if let Some(v) = fresh_conv {
            p.conversions = v;
        }
        if let Some(v) = fresh_cache {
            p.cache = v;
        }
        if let Some(v) = fresh_nzb {
            p.nzb_stored = v;
        }
        let now = Instant::now();
        let elapsed = now.duration_since(p.sample.at);
        if elapsed >= Duration::from_secs(1) {
            if let Some(t) = cpu_ticks {
                p.sample.cpu_percent =
                    cpu_percent(t.saturating_sub(p.sample.cpu_ticks), elapsed, clock_ticks());
                p.sample.cpu_ticks = t;
            }
            p.sample.stream_speed =
                stream_bytes.saturating_sub(p.sample.stream_bytes) as f64 / elapsed.as_secs_f64();
            p.sample.stream_bytes = stream_bytes;
            p.sample.nzb_speed =
                nzb_bytes.saturating_sub(p.sample.nzb_bytes) as f64 / elapsed.as_secs_f64();
            p.sample.nzb_bytes = nzb_bytes;
            p.sample.at = now;
        }
        (
            p.conversions,
            p.cache,
            p.sample.cpu_percent,
            p.sample.stream_speed,
            p.sample.nzb_speed,
            p.nzb_stored,
        )
    };

    let hw_fallback = app.hw_disabled.load(R);
    let encoder = conv.encoder.unwrap_or(if hw_fallback {
        "libx264"
    } else {
        mon.base_encoder
    });
    let https = app.tls.monitor_summary();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let cert_remaining = https.expires_at.saturating_sub(now);

    // 0 = client HTTP errors; excluded from total because clients commonly probe
    // missing resources. The remaining entries are server-side failures.
    let errors = [
        c.http_4xx.load(R),
        c.http_5xx.load(R),
        c.stream_errors.load(R),
        c.conversion_errors.load(R),
        TORRENT_ERRORS.load(R),
        HTTPS_ERRORS.load(R),
    ];
    let errors_total = errors[1..].iter().sum();
    let process_ok = !cfg!(target_os = "linux") || cpu_ticks.is_some();
    let healthy = process_ok && !matches!(https.state, "error" | "expired");

    Snapshot {
        healthy,
        uptime: mon.started.elapsed().as_secs(),
        direct: c.active_streams.load(R),
        streams_total: c.streams_total.load(R),
        stream_bytes,
        stream_speed: round2(stream_speed),
        nzb: NzbSnapshot {
            active: c.nzb.active.load(R),
            sessions: c.nzb.active_sessions.load(R),
            stored: nzb_stored,
            total: c.nzb.total.load(R),
            bytes: nzb_bytes,
            speed: round2(nzb_speed),
            errors: c.nzb.errors.load(R),
            nntp: app.nzb.pool.monitor_summary(),
            providers: app.nzb.pool.provider_summaries(),
        },
        torrents_enabled: app.torrents.is_some(),
        torrents,
        conv,
        encoder,
        hw_fallback,
        cpu: round2(cpu),
        cpu_seconds: cpu_ticks.unwrap_or(0) as f64
            / if cfg!(target_os = "linux") {
                clock_ticks()
            } else {
                100.0
            },
        rss,
        cache: app.seg_cache.stats_values(cache_size.0, cache_size.1),
        https,
        cert_remaining,
        errors,
        errors_total,
    }
}

impl Snapshot {
    fn cache_u64(&self, k: &str) -> u64 {
        self.cache[k].as_u64().unwrap_or(0)
    }

    fn conversions(&self) -> u64 {
        self.conv.hlsv2 + self.conv.roku
    }

    fn json(&self) -> Value {
        let mut errors = serde_json::Map::new();
        errors.insert("total".into(), json!(self.errors_total));
        for (name, v) in ERROR_NAMES.iter().zip(self.errors) {
            errors.insert((*name).into(), json!(v));
        }
        json!({
            "healthy": self.healthy,
            "version": SERVER_VERSION,
            "uptimeSeconds": self.uptime,
            "streams": {
                "active": self.direct + self.conversions(),
                "direct": self.direct,
                "nzb": self.nzb.active,
                "total": self.streams_total,
                "bytesSent": self.stream_bytes,
                "sendSpeed": self.stream_speed,
            },
            "nzb": {
                "active": self.nzb.active,
                "activeSessions": self.nzb.sessions,
                "storedSessions": self.nzb.stored,
                "total": self.nzb.total,
                "bytesSent": self.nzb.bytes,
                "sendSpeed": self.nzb.speed,
                "streamErrors": self.nzb.errors,
                "connectionsInUse": self.nzb.nntp.in_use,
                "connectionsPooled": self.nzb.nntp.pooled,
                "connectionsOpened": self.nzb.nntp.opened,
                "connectionErrors": self.nzb.nntp.connection_errors,
                "bytesFetched": self.nzb.nntp.bytes_fetched,
                "articlesFetched": self.nzb.nntp.articles_fetched,
                "articleErrors": self.nzb.nntp.article_errors(),
                "missingArticles": self.nzb.nntp.missing_articles,
                "providers": self.nzb.providers.iter().map(|p| json!({
                    "host": p.host,
                    "port": p.port,
                    "connectionsInUse": p.summary.in_use,
                    "connectionsPooled": p.summary.pooled,
                    "connectionsOpened": p.summary.opened,
                    "connectionErrors": p.summary.connection_errors,
                    "bytesFetched": p.summary.bytes_fetched,
                    "articlesFetched": p.summary.articles_fetched,
                    "articleErrors": p.summary.article_errors(),
                    "missingArticles": p.summary.missing_articles,
                })).collect::<Vec<_>>(),
            },
            "torrents": {
                "enabled": self.torrents_enabled,
                "active": self.torrents.active,
                "total": self.torrents.total,
                "downloadSpeed": self.torrents.download_speed,
                "uploadSpeed": self.torrents.upload_speed,
                "peers": self.torrents.peers,
                "errors": self.torrents.errors,
            },
            "conversions": {
                "active": self.conversions(),
                "hlsv2": self.conv.hlsv2,
                "roku": self.conv.roku,
                "running": self.conv.running,
            },
            "encoder": {
                "current": self.encoder,
                "hardware": crate::hls::is_hw_encoder(self.encoder),
                "hardwareFallback": self.hw_fallback,
            },
            "process": {
                "cpuPercent": self.cpu,
                "cpuSeconds": self.cpu_seconds,
                "rssBytes": self.rss,
            },
            "segmentCache": {
                "enabled": self.cache["enabled"],
                "entries": self.cache["entries"],
                "bytes": self.cache["bytes"],
                "maxBytes": self.cache["maxBytes"],
                "hits": self.cache["hits"],
                "misses": self.cache["misses"],
                "hitRate": self.cache["hitRate"],
            },
            "https": {
                "enabled": self.https.enabled,
                "state": self.https.state,
                "url": self.https.url,
                "listening": self.https.listening,
                "certExpiresAt": self.https.expires_at,
                "certExpiresInSeconds": self.cert_remaining,
            },
            "errors": errors,
        })
    }

    fn prometheus(&self) -> String {
        let mut p = Prom(String::with_capacity(6144));
        p.one(
            "up",
            "gauge",
            "1 if the server is healthy.",
            b(self.healthy),
        );
        p.labeled(
            "info",
            "gauge",
            "Server version.",
            &[(format!("version=\"{}\"", SERVER_VERSION), 1)],
        );
        p.one(
            "uptime_seconds",
            "gauge",
            "Seconds since the server started.",
            self.uptime,
        );
        p.labeled(
            "streams_active",
            "gauge",
            "Active client streams by kind.",
            &[
                ("kind=\"direct\"".into(), self.direct),
                ("kind=\"hls\"".into(), self.conversions()),
            ],
        );
        p.one(
            "streams_started_total",
            "counter",
            "Direct streams started since the server started.",
            self.streams_total,
        );
        p.one(
            "stream_bytes_sent_total",
            "counter",
            "Bytes sent by direct streams.",
            self.stream_bytes,
        );
        p.one(
            "stream_send_bytes_per_second",
            "gauge",
            "Recent direct stream send rate.",
            self.stream_speed,
        );
        p.one(
            "nzb_streams_active",
            "gauge",
            "Active NZB/Usenet streams.",
            self.nzb.active,
        );
        p.one(
            "nzb_sessions_active",
            "gauge",
            "Distinct NZB sessions with an active stream.",
            self.nzb.sessions,
        );
        p.one(
            "nzb_sessions_stored",
            "gauge",
            "NZB sessions retained in memory.",
            self.nzb.stored,
        );
        p.one(
            "nzb_streams_started_total",
            "counter",
            "NZB/Usenet streams started since the server started.",
            self.nzb.total,
        );
        p.one(
            "nzb_stream_bytes_sent_total",
            "counter",
            "Bytes sent to clients by NZB/Usenet streams.",
            self.nzb.bytes,
        );
        p.one(
            "nzb_stream_send_bytes_per_second",
            "gauge",
            "Recent NZB/Usenet stream send rate.",
            self.nzb.speed,
        );
        p.one(
            "nzb_stream_errors_total",
            "counter",
            "NZB/Usenet streams interrupted by a read error.",
            self.nzb.errors,
        );
        p.one(
            "nntp_connections_in_use",
            "gauge",
            "NNTP connections currently fetching articles.",
            self.nzb.nntp.in_use,
        );
        p.one(
            "nntp_connections_pooled",
            "gauge",
            "Idle NNTP connections held in the connection pool.",
            self.nzb.nntp.pooled,
        );
        p.one(
            "nntp_connections_opened_total",
            "counter",
            "NNTP connections successfully opened since the server started.",
            self.nzb.nntp.opened,
        );
        p.one(
            "nntp_connection_errors_total",
            "counter",
            "Failed NNTP connection, TLS or authentication attempts.",
            self.nzb.nntp.connection_errors,
        );
        p.one(
            "nntp_bytes_fetched_total",
            "counter",
            "Encoded article body bytes received from NNTP providers.",
            self.nzb.nntp.bytes_fetched,
        );
        p.one(
            "nntp_articles_fetched_total",
            "counter",
            "Article bodies successfully received from NNTP providers.",
            self.nzb.nntp.articles_fetched,
        );
        p.one(
            "nntp_article_errors_total",
            "counter",
            "Failed NNTP article requests, including missing articles and decoding errors.",
            self.nzb.nntp.article_errors(),
        );
        p.one(
            "nntp_missing_articles_total",
            "counter",
            "NNTP 430 responses indicating a missing article.",
            self.nzb.nntp.missing_articles,
        );
        let t = &self.torrents;
        p.one(
            "torrents_enabled",
            "gauge",
            "1 if the torrent engine is running.",
            b(self.torrents_enabled),
        );
        p.one(
            "torrents",
            "gauge",
            "Torrents loaded in the engine.",
            t.total,
        );
        p.one("torrents_active", "gauge", "Live torrents.", t.active);
        p.one(
            "torrents_failed",
            "gauge",
            "Loaded torrents currently in an error state.",
            t.errors,
        );
        p.one(
            "torrent_download_bytes_per_second",
            "gauge",
            "Combined torrent download rate.",
            t.download_speed,
        );
        p.one(
            "torrent_upload_bytes_per_second",
            "gauge",
            "Combined torrent upload rate.",
            t.upload_speed,
        );
        p.one(
            "torrent_peers",
            "gauge",
            "Connected torrent peers.",
            t.peers,
        );
        p.labeled(
            "conversions_active",
            "gauge",
            "Active HLS conversion sessions by route.",
            &[
                ("route=\"hlsv2\"".into(), self.conv.hlsv2),
                ("route=\"roku\"".into(), self.conv.roku),
            ],
        );
        p.one(
            "conversions_running",
            "gauge",
            "Conversion sessions with a running ffmpeg process.",
            self.conv.running,
        );
        p.labeled(
            "encoder_info",
            "gauge",
            "Current video encoder, or copy when the latest session remuxes video.",
            &[(format!("encoder=\"{}\"", self.encoder), 1)],
        );
        p.one(
            "encoder_hardware",
            "gauge",
            "1 if the current encoder is a hardware encoder.",
            b(crate::hls::is_hw_encoder(self.encoder)),
        );
        p.one(
            "encoder_hardware_fallback",
            "gauge",
            "1 if a hardware encoder failed and the server fell back to libx264.",
            b(self.hw_fallback),
        );
        p.one(
            "process_cpu_percent",
            "gauge",
            "Server process CPU usage; 100 is one full core. Excludes ffmpeg children.",
            self.cpu,
        );
        p.one(
            "process_cpu_seconds_total",
            "counter",
            "CPU time used by the server process.",
            self.cpu_seconds,
        );
        p.one(
            "process_resident_memory_bytes",
            "gauge",
            "Resident memory of the server process.",
            self.rss,
        );
        p.one(
            "segment_cache_enabled",
            "gauge",
            "1 if the converted segment cache is enabled.",
            b(self.cache["enabled"].as_bool().unwrap_or(false)),
        );
        p.one(
            "segment_cache_entries",
            "gauge",
            "Cached converted segments.",
            self.cache_u64("entries"),
        );
        p.one(
            "segment_cache_bytes",
            "gauge",
            "Bytes used by cached converted segments.",
            self.cache_u64("bytes"),
        );
        p.one(
            "segment_cache_max_bytes",
            "gauge",
            "Converted segment cache size limit.",
            self.cache_u64("maxBytes"),
        );
        p.one(
            "segment_cache_hits_total",
            "counter",
            "Converted segment cache hits.",
            self.cache_u64("hits"),
        );
        p.one(
            "segment_cache_misses_total",
            "counter",
            "Converted segment cache misses.",
            self.cache_u64("misses"),
        );
        p.one(
            "segment_cache_hit_ratio",
            "gauge",
            "Converted segment cache hit ratio from 0 to 1.",
            self.cache["hitRate"].as_f64().unwrap_or(0.0),
        );
        p.one(
            "https_enabled",
            "gauge",
            "1 if HTTPS is enabled.",
            b(self.https.enabled),
        );
        p.one(
            "https_listening",
            "gauge",
            "1 if the HTTPS listener is running.",
            b(self.https.listening),
        );
        p.labeled(
            "https_state",
            "gauge",
            "Current HTTPS state.",
            &[(format!("state=\"{}\"", self.https.state), 1)],
        );
        let url_metrics: Vec<(String, u64)> = self
            .https
            .url
            .iter()
            .map(|u| (format!("url=\"{}\"", escape_label(u)), 1))
            .collect();
        p.labeled(
            "https_info",
            "gauge",
            "HTTPS address of this server, when the HTTPS listener has a certificate.",
            &url_metrics,
        );
        p.one(
            "https_cert_expiry_timestamp_seconds",
            "gauge",
            "Unix time when the HTTPS certificate expires, or 0 if there is none.",
            self.https.expires_at,
        );
        p.one(
            "https_cert_expires_in_seconds",
            "gauge",
            "Seconds until the HTTPS certificate expires, or 0 if expired or absent.",
            self.cert_remaining,
        );
        p.one(
            "errors_total",
            "counter",
            "Server-side errors since start, excluding HTTP 4xx responses.",
            self.errors_total,
        );
        p.labeled(
            "errors_by_type_total",
            "counter",
            "Errors by type since the server started.",
            &ERROR_NAMES
                .iter()
                .zip(self.errors)
                .map(|(n, v)| (format!("type=\"{}\"", n), v))
                .collect::<Vec<_>>(),
        );
        p.0
    }
}

fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn b(v: bool) -> u8 {
    u8::from(v)
}

struct Prom(String);

impl Prom {
    fn one(&mut self, name: &str, kind: &str, help: &str, v: impl std::fmt::Display) {
        let _ = writeln!(
            self.0,
            "# HELP stremio_rs_{0} {2}\n# TYPE stremio_rs_{0} {1}\nstremio_rs_{0} {3}",
            name, kind, help, v
        );
    }

    fn labeled(&mut self, name: &str, kind: &str, help: &str, vals: &[(String, u64)]) {
        let _ = writeln!(
            self.0,
            "# HELP stremio_rs_{0} {2}\n# TYPE stremio_rs_{0} {1}",
            name, kind, help
        );
        for (l, v) in vals {
            let _ = writeln!(self.0, "stremio_rs_{}{{{}}} {}", name, l, v);
        }
    }
}

pub async fn status(State(app): State<Shared>) -> Response {
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(collect(&app).json()),
    )
        .into_response()
}

pub async fn metrics(State(app): State<Shared>) -> Response {
    (
        [
            (
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            ),
            (header::CACHE_CONTROL, "no-store"),
        ],
        collect(&app).prometheus(),
    )
        .into_response()
}

pub async fn disabled() -> StatusCode {
    StatusCode::NOT_FOUND
}

fn is_direct_stream(path: &str) -> bool {
    let mut it = path.strip_prefix('/').unwrap_or(path).split('/');
    let first = it.next().unwrap_or("");
    match first {
        "proxy" => true,
        "zip" | "tar" | "tgz" | "rar" | "7zip" | "nzb" | "ftp" => it.next() == Some("stream"),
        "casting" => matches!(it.next(), Some("transcode" | "convert")) && it.next().is_none(),
        _ => {
            if !crate::torrent::is_info_hash(first) {
                return false;
            }
            let Some(idx) = it.next() else { return false };
            if idx.parse::<usize>().is_err() {
                return false;
            }
            match it.next() {
                None => true,
                Some("stats.json" | "thumb.jpg" | "hls.m3u8" | "master.m3u8" | "stream.m3u8") => {
                    false
                }
                Some(_) => it.next().is_none(),
            }
        }
    }
}

struct StreamGuard {
    counters: Arc<Counters>,
    nzb: bool,
    session: Option<NzbSession>,
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        self.counters.active_streams.fetch_sub(1, R);
        if self.nzb {
            let n = &self.counters.nzb;
            n.active.fetch_sub(1, R);
            if let Some(NzbSession(id)) = self.session {
                let mut sessions = lock(&n.sessions);
                if let Some(count) = sessions.get_mut(&id) {
                    *count -= 1;
                    if *count == 0 {
                        sessions.remove(&id);
                    }
                }
                n.active_sessions.store(sessions.len() as u64, R);
            }
        }
    }
}

struct TrackedBody {
    inner: Body,
    guard: Option<StreamGuard>,
    remaining: Option<u64>,
}

impl http_body::Body for TrackedBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let this = self.get_mut();
        let polled = Pin::new(&mut this.inner).poll_frame(cx);
        match &polled {
            Poll::Ready(Some(Ok(frame))) => {
                if let (Some(data), Some(g)) = (frame.data_ref(), this.guard.as_ref()) {
                    let n = data.len() as u64;
                    g.counters.stream_bytes.fetch_add(n, R);
                    if g.nzb {
                        g.counters.nzb.bytes.fetch_add(n, R);
                    }
                    if let Some(rem) = this.remaining.as_mut() {
                        *rem = rem.saturating_sub(n);
                    }
                }
                if this.remaining == Some(0) || http_body::Body::is_end_stream(&this.inner) {
                    this.guard = None;
                }
            }
            Poll::Ready(Some(Err(_))) => {
                if let Some(g) = this.guard.take() {
                    g.counters.stream_errors.fetch_add(1, R);
                    if g.nzb {
                        g.counters.nzb.errors.fetch_add(1, R);
                    }
                }
            }
            Poll::Ready(None) => this.guard = None,
            Poll::Pending => {}
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        http_body::Body::is_end_stream(&self.inner)
    }

    fn size_hint(&self) -> SizeHint {
        http_body::Body::size_hint(&self.inner)
    }
}

#[cfg(test)]
fn track(resp: Response, counters: &Arc<Counters>) -> Response {
    track_kind(resp, counters, false)
}

fn track_kind(mut resp: Response, counters: &Arc<Counters>, nzb: bool) -> Response {
    if http_body::Body::is_end_stream(resp.body()) {
        return resp;
    }
    let remaining = http_body::Body::size_hint(resp.body()).exact().or_else(|| {
        resp.headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
    });
    if remaining == Some(0) {
        return resp;
    }
    counters.active_streams.fetch_add(1, R);
    counters.streams_total.fetch_add(1, R);
    let mut session = None;
    if nzb {
        let n = &counters.nzb;
        n.active.fetch_add(1, R);
        n.total.fetch_add(1, R);
        session = resp.extensions_mut().remove::<NzbSession>();
        if let Some(NzbSession(id)) = session {
            let mut sessions = lock(&n.sessions);
            *sessions.entry(id).or_insert(0) += 1;
            n.active_sessions.store(sessions.len() as u64, R);
        }
    }
    resp.map(|inner| {
        Body::new(TrackedBody {
            inner,
            guard: Some(StreamGuard {
                counters: counters.clone(),
                nzb,
                session,
            }),
            remaining,
        })
    })
}

pub async fn track_requests(State(app): State<Shared>, req: Request, next: Next) -> Response {
    let direct = req.method() == Method::GET && is_direct_stream(req.uri().path());
    let path = req.uri().path();
    let nzb = path == "/nzb/stream" || path.starts_with("/nzb/stream/");
    let resp = next.run(req).await;
    let c = &app.monitor.counters;
    if resp.status().is_client_error() {
        c.http_4xx.fetch_add(1, R);
    } else if resp.status().is_server_error() {
        c.http_5xx.fetch_add(1, R);
    }
    if direct && resp.status().is_success() {
        track_kind(resp, c, nzb)
    } else {
        resp
    }
}

#[cfg(test)]
#[path = "tests/monitor_tests.rs"]
mod tests;
