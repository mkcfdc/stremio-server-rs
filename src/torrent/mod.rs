//! Native BitTorrent engine for stremio-rs built on `librqbit`.
//!
//! Implements Stremio's exact HTTP contract for torrent routes:
//!   - POST/GET /:ih/create  and  POST/GET /create
//!   - GET/HEAD /:ih/:idx  and  /:ih/:idx/:fileName
//!   - GET /:ih/stats.json  and  /:ih/:idx/stats.json
//!   - GET/POST /:ih/remove  and  /removeAll
//!   - Stream-window-only piece downloads + head/tail prewarm + >85% read next-episode prefetch.

mod compat;
mod stream;
pub(crate) mod util;

#[cfg(test)]
#[allow(dead_code)]
mod stremio_core_statistics;
#[cfg(test)]
mod stremio_core_tests;
#[cfg(test)]
mod tests;

use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use librqbit::{
    api::TorrentIdOrHash, dht::DhtPersistenceConfig, limits::LimitsConfig, AddTorrent,
    AddTorrentOptions, DhtSessionConfig, ManagedTorrent, Session, SessionOptions,
};
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

use util::{extract_query_trackers, url_encode_tracker};
pub use util::{is_info_hash, is_subtitle_name};

pub(super) const DEFAULT_TRACKERS: &[&str] = &[
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://open.demonii.com:1337/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://tracker.qu.ax:6969/announce",
];

const DEFAULT_TORRENT_IDLE_SEC: u64 = 300;

#[derive(Clone, Debug)]
pub struct TorrentSettings {
    pub cache_size: u64,
    pub bt_max_connections: u64,
    pub bt_handshake_timeout_ms: u64,
    pub bt_request_timeout_ms: u64,
    pub bt_download_speed_soft_limit: u64,
    pub bt_download_speed_hard_limit: u64,
}

impl Default for TorrentSettings {
    fn default() -> Self {
        Self {
            cache_size: 2_147_483_648,
            bt_max_connections: 55,
            bt_handshake_timeout_ms: 20_000,
            bt_request_timeout_ms: 4_000,
            bt_download_speed_soft_limit: 2_621_440,
            bt_download_speed_hard_limit: 3_670_016,
        }
    }
}

impl TorrentSettings {
    pub fn from_map(m: &serde_json::Map<String, serde_json::Value>) -> Self {
        let mut s = Self::default();
        if let Some(v) = m.get("cacheSize").and_then(|x| x.as_u64()) {
            s.cache_size = v;
        }
        if let Some(v) = m.get("btMaxConnections").and_then(|x| x.as_u64()) {
            s.bt_max_connections = v;
        }
        if let Some(v) = m.get("btHandshakeTimeout").and_then(|x| x.as_u64()) {
            s.bt_handshake_timeout_ms = v;
        }
        if let Some(v) = m.get("btRequestTimeout").and_then(|x| x.as_u64()) {
            s.bt_request_timeout_ms = v;
        }
        if let Some(v) = m.get("btDownloadSpeedSoftLimit").and_then(|x| x.as_u64()) {
            s.bt_download_speed_soft_limit = v;
        }
        if let Some(v) = m.get("btDownloadSpeedHardLimit").and_then(|x| x.as_u64()) {
            s.bt_download_speed_hard_limit = v;
        }
        s
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct TorrentMetrics {
    pub guessed_file_idx: Option<i64>,
    pub metadata_ms: Option<u64>,
    pub first_byte_ms: Option<u64>,
    pub last_read_offset: HashMap<usize, u64>,
}

fn parse_env_u32_nz(name: &str) -> Option<NonZeroU32> {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .and_then(NonZeroU32::new)
}

fn parse_idle_timeout() -> Duration {
    let sec = std::env::var("STREMIO_RS_TORRENT_IDLE_SEC")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_TORRENT_IDLE_SEC)
        .clamp(5, 86_400);
    Duration::from_secs(sec)
}

pub struct TorrentEngine {
    pub(super) session: Arc<Session>,
    settings: StdMutex<TorrentSettings>,
    idle_timeout: Duration,
    pub(super) last_used: Arc<StdMutex<HashMap<String, Instant>>>,
    pub(super) active_streams: Arc<StdMutex<HashMap<String, usize>>>,
    pub(super) metrics: Arc<StdMutex<HashMap<String, TorrentMetrics>>>,
    pub(super) active_files: Arc<Mutex<HashMap<String, HashSet<usize>>>>,
    pub(super) prefetched: Arc<Mutex<HashSet<(String, usize)>>>,
    pub(super) tail_prefetched: Arc<Mutex<HashSet<(String, usize)>>>,
}

impl TorrentEngine {
    pub async fn new(dir: PathBuf, initial: TorrentSettings) -> Result<Self, String> {
        let _ = std::fs::create_dir_all(&dir);
        let dht_file = dir.join("dht.json");
        let ratelimits = LimitsConfig {
            download_bps: parse_env_u32_nz("STREMIO_RS_TORRENT_DL_LIMIT"),
            upload_bps: parse_env_u32_nz("STREMIO_RS_TORRENT_UL_LIMIT"),
        };
        let opts = SessionOptions {
            persistence: None,
            fastresume: false,
            stream_only: true,
            ratelimits,
            dht: Some(DhtSessionConfig {
                persistence: Some(DhtPersistenceConfig {
                    config_filename: Some(dht_file),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..SessionOptions::default()
        };
        let session = Session::new_with_opts(dir, opts)
            .await
            .map_err(|e| format!("librqbit init: {}", e))?;
        Ok(Self {
            session,
            settings: StdMutex::new(initial),
            idle_timeout: parse_idle_timeout(),
            last_used: Arc::new(StdMutex::new(HashMap::new())),
            active_streams: Arc::new(StdMutex::new(HashMap::new())),
            metrics: Arc::new(StdMutex::new(HashMap::new())),
            active_files: Arc::new(Mutex::new(HashMap::new())),
            prefetched: Arc::new(Mutex::new(HashSet::new())),
            tail_prefetched: Arc::new(Mutex::new(HashSet::new())),
        })
    }

    pub async fn update_settings(&self, m: &serde_json::Map<String, serde_json::Value>) {
        let new_s = TorrentSettings::from_map(m);
        *self.settings.lock().unwrap_or_else(|e| e.into_inner()) = new_s;
        self.enforce_cache_limit(None).await;
    }

    #[allow(dead_code)]
    pub async fn current_settings(&self) -> TorrentSettings {
        self.current_settings_sync()
    }

    pub(super) fn current_settings_sync(&self) -> TorrentSettings {
        self.settings
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(super) fn touch(&self, ih: &str) {
        if let Ok(mut g) = self.last_used.lock() {
            g.insert(ih.to_ascii_lowercase(), Instant::now());
        }
    }

    pub(super) fn active_stream_count(&self, ih: &str) -> usize {
        let low = ih.to_ascii_lowercase();
        self.active_streams
            .lock()
            .ok()
            .and_then(|g| g.get(&low).copied())
            .unwrap_or(0)
    }

    pub(super) fn record_metadata_ms(&self, ih: &str, ms: u64) {
        if let Ok(mut g) = self.metrics.lock() {
            g.entry(ih.to_ascii_lowercase()).or_default().metadata_ms = Some(ms);
        }
    }

    async fn clear_torrent_bookkeeping(&self, low: &str) {
        if let Ok(mut g) = self.last_used.lock() {
            g.remove(low);
        }
        if let Ok(mut g) = self.metrics.lock() {
            g.remove(low);
        }
        self.active_files.lock().await.remove(low);
        self.prefetched.lock().await.retain(|(h, _)| h != low);
        self.tail_prefetched.lock().await.retain(|(h, _)| h != low);
    }

    /// Evict least-recently-used idle torrents when total cached bytes exceed settings.cache_size.
    /// Torrents with active HTTP streams are never evicted.
    pub async fn enforce_cache_limit(&self, keep_ih: Option<&str>) {
        let limit = self.current_settings_sync().cache_size;
        if limit == 0 {
            return;
        }
        let items: Vec<(String, u64)> = self.session.with_torrents(|iter| {
            iter.map(|(_, h)| {
                (
                    h.info_hash().as_string().to_ascii_lowercase(),
                    h.stats().progress_bytes,
                )
            })
            .collect()
        });
        let mut total: u64 = items.iter().map(|(_, b)| *b).sum();
        if total <= limit {
            return;
        }
        let lu = self.last_used.lock().map(|g| g.clone()).unwrap_or_default();
        let active = self
            .active_streams
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        let mut candidates: Vec<(String, u64, Instant)> = items
            .into_iter()
            .filter(|(ih, _)| keep_ih.map(|k| !k.eq_ignore_ascii_case(ih)).unwrap_or(true))
            .filter(|(ih, _)| active.get(ih).copied().unwrap_or(0) == 0)
            .map(|(ih, b)| {
                let ts = lu.get(&ih).copied().unwrap_or_else(Instant::now);
                (ih, b, ts)
            })
            .collect();
        candidates.sort_by_key(|(_, _, ts)| *ts);
        for (ih, bytes, _) in candidates {
            if total <= limit {
                break;
            }
            if let Ok(id) = TorrentIdOrHash::parse(&ih) {
                if self.session.delete(id, true).await.is_ok() {
                    total = total.saturating_sub(bytes);
                    self.clear_torrent_bookkeeping(&ih).await;
                }
            }
        }
    }

    /// Pause live torrents that have no active streams and have been idle past `idle_timeout`.
    /// Cached files stay on disk and the torrent resumes automatically on the next request.
    pub async fn pause_idle_torrents(&self) -> usize {
        let now = Instant::now();
        let lu = self.last_used.lock().map(|g| g.clone()).unwrap_or_default();
        let active = self
            .active_streams
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default();
        let to_pause: Vec<Arc<ManagedTorrent>> = self.session.with_torrents(|iter| {
            iter.filter_map(|(_, h)| {
                if h.is_paused() {
                    return None;
                }
                let ih = h.info_hash().as_string().to_ascii_lowercase();
                if active.get(&ih).copied().unwrap_or(0) > 0 || h.active_stream_count() > 0 {
                    return None;
                }
                let idle_for = lu
                    .get(&ih)
                    .map(|t| now.saturating_duration_since(*t))
                    .unwrap_or(self.idle_timeout);
                if idle_for >= self.idle_timeout {
                    Some(h.clone())
                } else {
                    None
                }
            })
            .collect()
        });
        let mut paused = 0usize;
        for h in to_pause {
            if self.session.pause(&h).await.is_ok() {
                paused += 1;
            }
        }
        paused
    }

    pub(super) fn find_handle(&self, info_hash: &str) -> Option<Arc<ManagedTorrent>> {
        let target = info_hash.to_ascii_lowercase();
        self.session.with_torrents(|iter| {
            for (_id, h) in iter {
                if h.info_hash().as_string().eq_ignore_ascii_case(&target) {
                    return Some(h.clone());
                }
            }
            None
        })
    }

    pub async fn ensure_torrent(
        &self,
        info_hash: &str,
        extra_trackers: &[String],
        only_files: Option<Vec<usize>>,
    ) -> Result<Arc<ManagedTorrent>, String> {
        self.ensure_torrent_with_resume(info_hash, extra_trackers, only_files, true)
            .await
    }

    pub(super) async fn ensure_torrent_with_resume(
        &self,
        info_hash: &str,
        extra_trackers: &[String],
        only_files: Option<Vec<usize>>,
        resume_if_paused: bool,
    ) -> Result<Arc<ManagedTorrent>, String> {
        let result = self
            .ensure_torrent_inner(info_hash, extra_trackers, only_files, resume_if_paused)
            .await;
        if result.is_err() {
            crate::monitor::torrent_error();
        }
        result
    }

    async fn ensure_torrent_inner(
        &self,
        info_hash: &str,
        extra_trackers: &[String],
        only_files: Option<Vec<usize>>,
        resume_if_paused: bool,
    ) -> Result<Arc<ManagedTorrent>, String> {
        let ih = info_hash.to_ascii_lowercase();
        self.touch(&ih);
        if let Some(h) = self.find_handle(&ih) {
            let _ = tokio::time::timeout(Duration::from_secs(45), h.wait_until_initialized()).await;
            if resume_if_paused && h.is_paused() {
                let _ = self.session.unpause(&h).await;
            }
            return Ok(h);
        }
        self.enforce_cache_limit(Some(&ih)).await;
        let mut magnet = format!("magnet:?xt=urn:btih:{}", ih);
        for tr in extra_trackers {
            let cleaned = tr.strip_prefix("tracker:").unwrap_or(tr);
            if cleaned.starts_with("udp://")
                || cleaned.starts_with("http://")
                || cleaned.starts_with("https://")
            {
                magnet.push_str("&tr=");
                magnet.push_str(&url_encode_tracker(cleaned));
            }
        }
        for tr in DEFAULT_TRACKERS {
            magnet.push_str("&tr=");
            magnet.push_str(&url_encode_tracker(tr));
        }
        let opts = AddTorrentOptions {
            overwrite: true,
            only_files,
            ..Default::default()
        };
        let started = Instant::now();
        let resp = self
            .session
            .add_torrent(AddTorrent::from_url(&magnet), Some(opts))
            .await
            .map_err(|e| format!("add_torrent: {}", e))?;
        let handle = resp
            .into_handle()
            .ok_or_else(|| "torrent not managed".to_string())?;
        tokio::time::timeout(Duration::from_secs(45), handle.wait_until_initialized())
            .await
            .map_err(|_| "metadata timeout".to_string())?
            .map_err(|e| format!("metadata init: {}", e))?;
        self.record_metadata_ms(&ih, started.elapsed().as_millis() as u64);
        Ok(handle)
    }

    pub(super) fn torrent_stats_json(
        &self,
        h: &ManagedTorrent,
        file_idx: Option<usize>,
    ) -> serde_json::Value {
        let st = h.stats();
        let ih = h.info_hash().as_string();
        let ih_low = ih.to_ascii_lowercase();
        let name = h.name();
        let mut subtitles: Vec<serde_json::Value> = Vec::new();
        let files: Vec<serde_json::Value> = h
            .with_metadata(|m| {
                m.file_infos
                    .iter()
                    .enumerate()
                    .map(|(i, f)| {
                        let path = f.relative_filename.to_string_lossy().to_string();
                        let fname = f
                            .relative_filename
                            .file_name()
                            .map(|x| x.to_string_lossy().to_string())
                            .unwrap_or_else(|| path.clone());
                        if is_subtitle_name(&fname) {
                            subtitles.push(serde_json::json!({
                                "index": i,
                                "name": fname,
                                "path": path,
                                "length": f.len,
                            }));
                        }
                        serde_json::json!({
                            "name": fname,
                            "path": path,
                            "length": f.len,
                            "offset": f.offset_in_torrent,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        let (dl_speed, ul_speed, peers_live, peers_seen) = match &st.live {
            Some(l) => (
                l.download_speed.as_bytes(),
                l.upload_speed.as_bytes(),
                l.snapshot.peer_stats.live,
                l.snapshot.peer_stats.seen,
            ),
            None => (0, 0, 0, 0),
        };
        let active_streams = self.active_stream_count(&ih_low);
        let m = self
            .metrics
            .lock()
            .ok()
            .and_then(|g| g.get(&ih_low).cloned())
            .unwrap_or_default();
        let mut obj = serde_json::json!({
            "infoHash": ih,
            "name": name.unwrap_or_else(|| ih.clone()),
            "files": files,
            "subtitles": subtitles,
            "downloaded": st.progress_bytes,
            "uploaded": st.uploaded_bytes,
            "downloadSpeed": dl_speed,
            "uploadSpeed": ul_speed,
            "peers": peers_live,
            "unchoked": peers_live,
            "queued": 0,
            "unique": peers_live,
            "connectionTries": 0,
            "swarmPaused": h.is_paused(),
            "paused": h.is_paused(),
            "activeStreams": active_streams,
            "metadataMs": m.metadata_ms,
            "firstByteMs": m.first_byte_ms,
            "swarmConnections": peers_live,
            "swarmSize": peers_seen,
            "selections": [],
            "wires": [],
            "sources": [],
            "peerSearchRunning": false,
            "finished": st.finished,
            "engine": "librqbit"
        });
        let guessed = m.guessed_file_idx.unwrap_or_else(|| {
            obj["files"]
                .as_array()
                .map(|f| compat::guess_file_idx(f, &serde_json::json!({})))
                .unwrap_or(-1)
        });
        obj["guessedFileIdx"] = serde_json::json!(guessed);
        obj["opts"] = self.compat_opts(h);
        if let Some(idx) = file_idx {
            if let Some(f) = obj["files"].as_array().and_then(|a| a.get(idx)).cloned() {
                let flen = f.get("length").and_then(|x| x.as_u64()).unwrap_or(0);
                let fprog = st.file_progress.get(idx).copied().unwrap_or(0);
                let last_off = m.last_read_offset.get(&idx).copied().unwrap_or(0);
                let buffered = h.contiguous_buffered_bytes(idx, last_off);
                obj["streamLen"] = serde_json::json!(flen);
                obj["streamName"] = f.get("name").cloned().unwrap_or(serde_json::Value::Null);
                obj["streamProgress"] = serde_json::json!(if flen > 0 {
                    fprog as f64 / flen as f64
                } else {
                    0.0
                });
                obj["bufferedBytes"] = serde_json::json!(buffered);
            }
        }
        obj
    }

    pub async fn handle_create(&self, info_hash: &str, body: &[u8], query: &str) -> Response {
        let mut trackers: Vec<String> = Vec::new();
        let mut only_files: Option<Vec<usize>> = None;
        if let Ok(v) = serde_json::from_slice::<serde_json::Value>(body) {
            if let Some(arr) = v
                .get("peerSearch")
                .and_then(|p| p.get("sources"))
                .and_then(|s| s.as_array())
            {
                for item in arr {
                    if let Some(s) = item.as_str() {
                        trackers.push(s.to_string());
                    }
                }
            }
            if let Some(arr) = v.get("onlyFiles").and_then(|a| a.as_array()) {
                let idxs: Vec<usize> = arr
                    .iter()
                    .filter_map(|x| x.as_u64().map(|n| n as usize))
                    .collect();
                if !idxs.is_empty() {
                    only_files = Some(idxs);
                }
            }
        }
        trackers.extend(extract_query_trackers(query));
        let guess = serde_json::from_slice::<serde_json::Value>(body)
            .ok()
            .and_then(|v| v.get("guessFileIdx").cloned())
            .filter(compat::js_truthy);
        match self.ensure_torrent(info_hash, &trackers, only_files).await {
            Ok(h) => {
                if let Some(info) = guess {
                    let files: Vec<serde_json::Value> = h
                        .with_metadata(|m| {
                            m.file_infos
                                .iter()
                                .map(|f| {
                                    serde_json::json!({
                                        "path": f.relative_filename.to_string_lossy(),
                                        "length": f.len,
                                    })
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    let idx = compat::guess_file_idx(&files, &info);
                    self.remember_guess(&h.info_hash().as_string(), idx);
                    let mut stats = self.torrent_stats_json(&h, None);
                    stats["guessedFileIdx"] = serde_json::json!(idx);
                    Json(stats).into_response()
                } else {
                    Json(self.torrent_stats_json(&h, None)).into_response()
                }
            }
            Err(e) => (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({"error": e})),
            )
                .into_response(),
        }
    }

    /// Top-level POST/GET /create with body { "from": "magnet:...|http...|infoHash" } or { "blob": "<hex or base64 .torrent>" }
    pub async fn handle_create_generic(&self, body: &[u8], query: &str) -> Response {
        let v: serde_json::Value =
            serde_json::from_slice(body).unwrap_or_else(|_| serde_json::json!({}));
        let from = v
            .get("from")
            .and_then(|x| x.as_str())
            .map(|s| s.to_string())
            .or_else(|| crate::query_str(query, &["from"]));
        let blob = v.get("blob").and_then(|x| x.as_str());

        if let Some(b64) = blob {
            let Ok(bytes) = compat::decode_blob(b64) else {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({"error": "invalid hex or base64 blob"})),
                )
                    .into_response();
            };
            self.enforce_cache_limit(None).await;
            let started = Instant::now();
            let opts = AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            };
            match self
                .session
                .add_torrent(AddTorrent::from_bytes(bytes), Some(opts))
                .await
            {
                Ok(resp) => match resp.into_handle() {
                    Some(h) => {
                        let _ = tokio::time::timeout(
                            Duration::from_secs(30),
                            h.wait_until_initialized(),
                        )
                        .await;
                        let ih = h.info_hash().as_string();
                        self.touch(&ih);
                        self.record_metadata_ms(&ih, started.elapsed().as_millis() as u64);
                        return Json(self.torrent_stats_json(&h, None)).into_response();
                    }
                    None => {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(serde_json::json!({"error": "unmanaged"})),
                        )
                            .into_response()
                    }
                },
                Err(e) => {
                    return (
                        StatusCode::BAD_GATEWAY,
                        Json(serde_json::json!({"error": e.to_string()})),
                    )
                        .into_response()
                }
            }
        }

        if let Some(src) = from {
            if is_info_hash(&src) {
                return self.handle_create(&src, body, query).await;
            }
            self.enforce_cache_limit(None).await;
            let started = Instant::now();
            let opts = AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            };
            match self
                .session
                .add_torrent(AddTorrent::from_url(&src), Some(opts))
                .await
            {
                Ok(resp) => match resp.into_handle() {
                    Some(h) => {
                        let _ = tokio::time::timeout(
                            Duration::from_secs(45),
                            h.wait_until_initialized(),
                        )
                        .await;
                        let ih = h.info_hash().as_string();
                        self.touch(&ih);
                        self.record_metadata_ms(&ih, started.elapsed().as_millis() as u64);
                        return Json(self.torrent_stats_json(&h, None)).into_response();
                    }
                    None => {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(serde_json::json!({"error": "unmanaged"})),
                        )
                            .into_response()
                    }
                },
                Err(e) => {
                    return (
                        StatusCode::BAD_GATEWAY,
                        Json(serde_json::json!({"error": e.to_string()})),
                    )
                        .into_response()
                }
            }
        }

        (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "missing from or blob"})),
        )
            .into_response()
    }

    pub fn handle_stats_one(&self, info_hash: &str, file_idx: Option<usize>) -> Response {
        match self.find_handle(info_hash) {
            Some(h) => Json(self.torrent_stats_json(&h, file_idx)).into_response(),
            None => (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({"error": "not found"})),
            )
                .into_response(),
        }
    }

    pub(crate) fn monitor_summary(&self) -> crate::monitor::TorrentSummary {
        self.session.with_torrents(|iter| {
            let mut sum = crate::monitor::TorrentSummary::default();
            for (_, h) in iter {
                let st = h.stats();
                sum.total += 1;
                if st.error.is_some() {
                    sum.errors += 1;
                }
                if let Some(l) = st.live {
                    sum.active += 1;
                    sum.download_speed += l.download_speed.as_bytes();
                    sum.upload_speed += l.upload_speed.as_bytes();
                    sum.peers += u64::from(l.snapshot.peer_stats.live);
                }
            }
            sum
        })
    }

    pub fn all_stats_map(&self) -> serde_json::Map<String, serde_json::Value> {
        self.session.with_torrents(|iter| {
            let mut map = serde_json::Map::new();
            for (_id, h) in iter {
                let ih = h.info_hash().as_string();
                map.insert(ih, self.torrent_stats_json(h, None));
            }
            map
        })
    }

    pub async fn handle_remove(&self, info_hash: &str) -> Response {
        let low = info_hash.to_ascii_lowercase();
        self.clear_torrent_bookkeeping(&low).await;
        if let Ok(mut g) = self.active_streams.lock() {
            g.remove(&low);
        }
        match TorrentIdOrHash::parse(info_hash) {
            Ok(id) => match self.session.delete(id, true).await {
                Ok(_) => Json(serde_json::json!({"success": true})).into_response(),
                Err(_) => Json(serde_json::json!({"success": false})).into_response(),
            },
            Err(_) => StatusCode::BAD_REQUEST.into_response(),
        }
    }

    pub async fn handle_remove_all(&self) -> Response {
        if let Ok(mut g) = self.last_used.lock() {
            g.clear();
        }
        if let Ok(mut g) = self.active_streams.lock() {
            g.clear();
        }
        if let Ok(mut g) = self.metrics.lock() {
            g.clear();
        }
        self.active_files.lock().await.clear();
        self.prefetched.lock().await.clear();
        self.tail_prefetched.lock().await.clear();
        let hashes: Vec<String> = self
            .session
            .with_torrents(|iter| iter.map(|(_, h)| h.info_hash().as_string()).collect());
        let mut removed = 0usize;
        for ih in hashes {
            if let Ok(id) = TorrentIdOrHash::parse(&ih) {
                if self.session.delete(id, true).await.is_ok() {
                    removed += 1;
                }
            }
        }
        Json(serde_json::json!({"success": true, "removed": removed})).into_response()
    }
}
