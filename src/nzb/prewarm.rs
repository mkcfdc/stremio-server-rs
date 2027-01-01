//! Low-priority prefetch of the opening segments into the shared disk cache.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::OnceLock;
use tokio::sync::Semaphore;

#[derive(Default)]
pub(crate) struct Activity {
    starting: AtomicUsize,
    generation: std::sync::atomic::AtomicU64,
    last: std::sync::Mutex<Option<Instant>>,
}

pub(super) struct PlaybackStart(Arc<NzbManager>);

impl PlaybackStart {
    pub(super) fn new(m: &Arc<NzbManager>) -> Self {
        m.activity.starting.fetch_add(1, SeqCst);
        m.activity.generation.fetch_add(1, SeqCst);
        Self(m.clone())
    }
}

impl Drop for PlaybackStart {
    fn drop(&mut self) {
        *self
            .0
            .activity
            .last
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        self.0.activity.starting.fetch_sub(1, SeqCst);
    }
}

fn enabled() -> bool {
    std::env::var("STREMIO_RS_NZB_PREWARM")
        .map(|v| crate::monitor::parse_enabled(&v))
        .unwrap_or(true)
}

fn default_bytes() -> u64 {
    std::env::var("STREMIO_RS_NZB_PREWARM_MB")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(4)
        .min(16)
        * 1024
        * 1024
}

fn busy(app: &Shared) -> bool {
    let a = &app.nzb.activity;
    a.starting.load(SeqCst) > 0
        || a.last
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some_and(|t| t.elapsed() < Duration::from_secs(5))
        || crate::monitor::is_busy(app)
}

fn reply(status: &str, fetched: usize, cached: usize, bytes: u64) -> Response {
    Json(json!({
        "status": status,
        "fetchedSegments": fetched,
        "cachedSegments": cached,
        "bytes": bytes,
    }))
    .into_response()
}

/// POST /nzb/prewarm {"nzb": "...", "bytes": optional}
/// Credentials always come from the streaming server's own configuration.
pub async fn nzb_prewarm(State(app): State<Shared>, body: axum::body::Bytes) -> Response {
    if !enabled() {
        return reply("disabled", 0, 0, 0);
    }
    let Ok(v) = serde_json::from_slice::<Value>(&body) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "JSON body with nzb required"})),
        )
            .into_response();
    };
    let Some(xml) = v.get("nzb").and_then(|x| x.as_str()) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "nzb XML required"})),
        )
            .into_response();
    };
    if busy(&app) {
        return reply("skipped-active", 0, 0, 0);
    }

    static ONE: OnceLock<Semaphore> = OnceLock::new();
    let Ok(_guard) = ONE.get_or_init(|| Semaphore::new(1)).try_acquire() else {
        return reply("skipped-busy", 0, 0, 0);
    };

    let configured = default_bytes();
    let target = v
        .get("bytes")
        .and_then(|x| x.as_u64())
        .unwrap_or(configured)
        .min(16 * 1024 * 1024);
    if target == 0 || configured == 0 {
        return reply("disabled", 0, 0, 0);
    }
    let cache = &app.nzb.cache;
    let dir = &app.cfg.cache;
    if !cache.disk_available(dir).await {
        return reply("cache-disabled", 0, 0, 0);
    }

    let files = parse_nzb_xml(xml);
    let PlaybackPick::Index(idx) = pick_playback_file(&files) else {
        return reply("no-video", 0, 0, 0);
    };
    // Use the same ordered segments that normal playback reads first.
    let segments = playback_segments(&files, idx);
    let mut ids: Vec<String> = Vec::new();
    let mut estimate = 0u64;
    for s in segments {
        if estimate >= target || ids.len() >= 64 {
            break;
        }
        if s.message_id.is_empty() {
            break;
        }
        ids.push(s.message_id.clone());
        estimate = estimate.saturating_add(if s.bytes > 0 { s.bytes } else { 750_000 });
    }

    let mut servers = load_local_nntp_servers(dir);
    if servers.is_empty() {
        let settings = app.settings.lock().await;
        servers = parse_servers_from_json(&Value::Object(settings.clone()));
    }
    if servers.is_empty() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error": "no NNTP servers configured"})),
        )
            .into_response();
    }

    let generation = app.nzb.activity.generation.load(SeqCst);
    let started = Instant::now();
    let (mut fetched, mut cached, mut bytes) = (0usize, 0usize, 0u64);
    for id in &ids {
        if let Some(size) = cache.disk_segment_size(id, dir).await {
            cached += 1;
            bytes += size;
            continue;
        }
        if bytes >= target {
            break;
        }
        if busy(&app) || app.nzb.activity.generation.load(SeqCst) != generation {
            return reply("skipped-active", fetched, cached, bytes);
        }
        if !app.nzb.pool.has_spare_capacity(&servers[0]).await {
            return reply("skipped-busy", fetched, cached, bytes);
        }
        if started.elapsed() > Duration::from_secs(30) {
            return reply("timeout", fetched, cached, bytes);
        }

        // In-memory only: persist it without another NNTP request.
        let seg = match cache.memory_segment(id).await {
            Some(seg) => {
                cache.put_sync(id.clone(), seg.clone(), Some(dir)).await;
                cached += 1;
                seg
            }
            None => {
                let fetch = nntp::fetch_segment_with_opts(
                    &app,
                    &servers,
                    id,
                    nntp::Priority::Background,
                    None,
                    None,
                    None,
                );
                tokio::pin!(fetch);
                loop {
                    tokio::select! {
                        result = &mut fetch => {
                            match result {
                                Ok(seg) => {
                                    fetched += 1;
                                    break seg;
                                }
                                Err(_) => return reply("error", fetched, cached, bytes),
                            }
                        }
                        _ = tokio::time::sleep(Duration::from_millis(50)) => {
                            if busy(&app) || app.nzb.activity.generation.load(SeqCst) != generation {
                                return reply("skipped-active", fetched, cached, bytes);
                            }
                            if started.elapsed() > Duration::from_secs(30) {
                                return reply("timeout", fetched, cached, bytes);
                            }
                        }
                    }
                }
            }
        };
        bytes += seg.data.len() as u64;
    }
    if fetched > 0 {
        cache.flush_disk().await;
    }
    let status = if fetched == 0 {
        "already-warm"
    } else {
        "warmed"
    };
    if fetched > 0 {
        crate::util::log(&format!(
            "NZB prewarm: {} segments, {} bytes in {} ms",
            fetched,
            bytes,
            started.elapsed().as_millis()
        ));
    }
    reply(status, fetched, cached, bytes)
}

#[cfg(test)]
pub(super) fn clear_cooldown_for_test(m: &NzbManager) {
    *m.activity.last.lock().unwrap() = None;
}
