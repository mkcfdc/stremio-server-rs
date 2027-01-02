use super::util::{
    extract_query_trackers, is_media_name, mime_for_name, next_media_file, parse_range,
    should_trigger_prefetch,
};
use super::{TorrentEngine, TorrentMetrics};
use axum::{
    body::Body,
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use librqbit::{ManagedTorrent, Session};
use std::collections::{HashMap, HashSet};
use std::io::SeekFrom;
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, ReadBuf};
use tokio::sync::Mutex;
use tokio_util::io::ReaderStream;

const PREFETCH_THRESHOLD: f64 = 0.85;
const PREFETCH_BYTES: u64 = 20 * 1024 * 1024;
const TOUCH_INTERVAL: Duration = Duration::from_secs(2);
const SMALL_RANGE_MAX_BYTES: u64 = 1024 * 1024;
const MIN_PLAYBACK_LOOKAHEAD_BYTES: u64 = 64 * 1024 * 1024;

/// Choose a per-stream lookahead window based on the requested HTTP byte range.
/// With `stream_only`, peers fetch only pieces inside active stream windows, so the
/// window size bounds both over-fetch and pipelining depth.
/// Small bounded probes (64 KiB header/tail reads, metadata probes) get a tight
/// window of about two pieces so they do not pull megabytes they never read.
/// Larger and open-ended playback reads look ahead over the whole requested range
/// (at least 64 MiB), which restores full sequential throughput.
pub(crate) fn stream_lookahead(len: u64, piece_len: u64) -> u64 {
    if len <= SMALL_RANGE_MAX_BYTES {
        let min_window = if piece_len > 0 {
            piece_len.saturating_mul(2)
        } else {
            2 * 1024 * 1024
        };
        len.max(min_window)
    } else {
        len.max(MIN_PLAYBACK_LOOKAHEAD_BYTES)
    }
}

struct PrefetchCtx {
    session: Arc<Session>,
    handle: Arc<ManagedTorrent>,
    ih_low: String,
    file_idx: usize,
    active_files: Arc<Mutex<HashMap<String, HashSet<usize>>>>,
    prefetched: Arc<Mutex<HashSet<(String, usize)>>>,
}

fn spawn_next_episode_prefetch(ctx: PrefetchCtx) {
    tokio::spawn(async move {
        let all_files: Vec<(usize, String)> = ctx
            .handle
            .with_metadata(|m| {
                m.file_infos
                    .iter()
                    .enumerate()
                    .map(|(i, f)| (i, f.relative_filename.to_string_lossy().to_string()))
                    .collect()
            })
            .unwrap_or_default();
        let Some(next_idx) = next_media_file(&all_files, ctx.file_idx) else {
            return;
        };
        let key = (ctx.ih_low.clone(), next_idx);
        let first_time = ctx.prefetched.lock().await.insert(key);
        if !first_time {
            return;
        }
        let mut desired = HashSet::from([ctx.file_idx, next_idx]);
        {
            let mut af = ctx.active_files.lock().await;
            if let Some(cur) = af.get(&ctx.ih_low) {
                desired.extend(cur.iter().copied());
            }
            af.insert(ctx.ih_low.clone(), desired.clone());
        }
        let _ = ctx.session.update_only_files(&ctx.handle, &desired).await;
        if let Ok(mut ns) = ctx
            .handle
            .clone()
            .stream_with_lookahead(next_idx, PREFETCH_BYTES)
            .await
        {
            let target = ns.len().min(PREFETCH_BYTES);
            let mut rem = target;
            let mut buf = [0u8; 64 * 1024];
            while rem > 0 {
                let want = (rem as usize).min(buf.len());
                match tokio::time::timeout(Duration::from_secs(30), ns.read(&mut buf[..want])).await
                {
                    Ok(Ok(0)) | Err(_) | Ok(Err(_)) => break,
                    Ok(Ok(n)) => rem -= n as u64,
                }
            }
        }
    });
}

struct TrackedStream<R> {
    inner: R,
    ih_low: String,
    file_idx: usize,
    start: u64,
    total: u64,
    bytes_read: u64,
    opened_at: Instant,
    last_touch: Instant,
    recorded_first_byte: bool,
    prefetch_ctx: Option<PrefetchCtx>,
    active_streams: Arc<StdMutex<HashMap<String, usize>>>,
    last_used: Arc<StdMutex<HashMap<String, Instant>>>,
    metrics: Arc<StdMutex<HashMap<String, TorrentMetrics>>>,
}

impl<R> TrackedStream<R> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        inner: R,
        ih_low: String,
        file_idx: usize,
        start: u64,
        total: u64,
        prefetch_ctx: Option<PrefetchCtx>,
        active_streams: Arc<StdMutex<HashMap<String, usize>>>,
        last_used: Arc<StdMutex<HashMap<String, Instant>>>,
        metrics: Arc<StdMutex<HashMap<String, TorrentMetrics>>>,
    ) -> Self {
        if let Ok(mut g) = active_streams.lock() {
            *g.entry(ih_low.clone()).or_insert(0) += 1;
        }
        let now = Instant::now();
        if let Ok(mut g) = last_used.lock() {
            g.insert(ih_low.clone(), now);
        }
        Self {
            inner,
            ih_low,
            file_idx,
            start,
            total,
            bytes_read: 0,
            opened_at: now,
            last_touch: now,
            recorded_first_byte: false,
            prefetch_ctx,
            active_streams,
            last_used,
            metrics,
        }
    }
}

impl<R> Drop for TrackedStream<R> {
    fn drop(&mut self) {
        if let Ok(mut g) = self.active_streams.lock() {
            if let Some(c) = g.get_mut(&self.ih_low) {
                *c = c.saturating_sub(1);
                if *c == 0 {
                    g.remove(&self.ih_low);
                }
            }
        }
        if let Ok(mut g) = self.last_used.lock() {
            g.insert(self.ih_low.clone(), Instant::now());
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for TrackedStream<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let res = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &res {
            let n = (buf.filled().len() - before) as u64;
            if n > 0 {
                self.bytes_read += n;
                let pos = self.start + self.bytes_read;
                let now = Instant::now();
                if !self.recorded_first_byte {
                    self.recorded_first_byte = true;
                    let ms = self.opened_at.elapsed().as_millis() as u64;
                    if let Ok(mut g) = self.metrics.lock() {
                        let m = g.entry(self.ih_low.clone()).or_default();
                        if m.first_byte_ms.is_none() {
                            m.first_byte_ms = Some(ms);
                        }
                        m.last_read_offset.insert(self.file_idx, pos);
                    }
                } else if now.saturating_duration_since(self.last_touch) >= TOUCH_INTERVAL {
                    self.last_touch = now;
                    if let Ok(mut g) = self.last_used.lock() {
                        g.insert(self.ih_low.clone(), now);
                    }
                    if let Ok(mut g) = self.metrics.lock() {
                        g.entry(self.ih_low.clone())
                            .or_default()
                            .last_read_offset
                            .insert(self.file_idx, pos);
                    }
                }
                if self.prefetch_ctx.is_some()
                    && should_trigger_prefetch(
                        self.start,
                        pos,
                        self.total,
                        self.bytes_read,
                        PREFETCH_THRESHOLD,
                    )
                {
                    if let Some(ctx) = self.prefetch_ctx.take() {
                        spawn_next_episode_prefetch(ctx);
                    }
                }
            }
        }
        res
    }
}

impl TorrentEngine {
    async fn focus_file(
        &self,
        handle: &Arc<ManagedTorrent>,
        ih_low: &str,
        file_idx: usize,
        head_only: bool,
    ) {
        let mut desired = HashSet::from([file_idx]);
        let existing_pf: Vec<usize> = self
            .prefetched
            .lock()
            .await
            .iter()
            .filter(|(h, _)| h == ih_low)
            .map(|(_, idx)| *idx)
            .collect();
        for idx in existing_pf {
            desired.insert(idx);
        }
        let need_update = {
            let mut af = self.active_files.lock().await;
            if head_only && af.contains_key(ih_low) {
                false
            } else if af.get(ih_low) != Some(&desired) {
                af.insert(ih_low.to_string(), desired.clone());
                true
            } else {
                false
            }
        };
        if need_update {
            let sess = self.session.clone();
            let h_upd = handle.clone();
            tokio::spawn(async move {
                let _ = sess.update_only_files(&h_upd, &desired).await;
            });
        }
    }

    async fn maybe_prefetch_tail(
        &self,
        handle: &Arc<ManagedTorrent>,
        ih_low: &str,
        file_idx: usize,
        fname: &str,
        total: u64,
        piece_len: u64,
    ) {
        if !is_media_name(fname) || piece_len == 0 || total <= piece_len {
            return;
        }
        let key = (ih_low.to_string(), file_idx);
        if !self.tail_prefetched.lock().await.insert(key) {
            return;
        }
        let h_tail = handle.clone();
        let tail_start = total.saturating_sub(piece_len);
        tokio::spawn(async move {
            if let Ok(mut ts) = h_tail.stream_with_lookahead(file_idx, piece_len).await {
                if ts.seek(SeekFrom::Start(tail_start)).await.is_ok() {
                    let mut buf = [0u8; 64 * 1024];
                    let _ = tokio::time::timeout(Duration::from_secs(20), ts.read(&mut buf)).await;
                }
            }
        });
    }

    pub async fn handle_stream(
        &self,
        info_hash: &str,
        file_idx: usize,
        method: Method,
        headers: &HeaderMap,
        query: &str,
    ) -> Response {
        let trackers = extract_query_trackers(query);
        let is_head = method == Method::HEAD;
        let handle = match self
            .ensure_torrent_with_resume(info_hash, &trackers, Some(vec![file_idx]), !is_head)
            .await
        {
            Ok(h) => h,
            Err(e) => return (StatusCode::BAD_GATEWAY, e).into_response(),
        };
        let meta = handle
            .with_metadata(|m| {
                let dpl = m.lengths().default_piece_length() as u64;
                m.file_infos.get(file_idx).map(|f| {
                    (
                        f.relative_filename.to_string_lossy().to_string(),
                        f.len,
                        dpl,
                    )
                })
            })
            .ok()
            .flatten();
        let Some((fname, total, piece_len)) = meta else {
            return (StatusCode::NOT_FOUND, "file index out of range").into_response();
        };
        let ct = mime_for_name(&fname);
        let ih_low = handle.info_hash().as_string().to_ascii_lowercase();
        self.focus_file(&handle, &ih_low, file_idx, is_head).await;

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
        if is_head {
            return b
                .body(Body::empty())
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
        }

        // Prefetch the final piece of the main video file once so MP4 moov / MKV Cues arrive early.
        self.maybe_prefetch_tail(&handle, &ih_low, file_idx, &fname, total, piece_len)
            .await;

        let lookahead = stream_lookahead(len, piece_len);
        let mut fstream = match handle
            .clone()
            .stream_with_lookahead(file_idx, lookahead)
            .await
        {
            Ok(s) => s,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("stream error: {}", e),
                )
                    .into_response()
            }
        };
        if start > 0 {
            if let Err(e) = fstream.seek(SeekFrom::Start(start)).await {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("seek error: {}", e),
                )
                    .into_response();
            }
        }
        let prefetch_ctx = Some(PrefetchCtx {
            session: self.session.clone(),
            handle: handle.clone(),
            ih_low: ih_low.clone(),
            file_idx,
            active_files: self.active_files.clone(),
            prefetched: self.prefetched.clone(),
        });
        let tracked = TrackedStream::new(
            fstream.take(len),
            ih_low,
            file_idx,
            start,
            total,
            prefetch_ctx,
            self.active_streams.clone(),
            self.last_used.clone(),
            self.metrics.clone(),
        );
        let stream = ReaderStream::with_capacity(tracked, 64 * 1024);
        b.body(Body::from_stream(stream))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
    }
}

#[cfg(test)]
mod lookahead_tests {
    use super::*;

    #[test]
    fn small_probe_gets_tight_lookahead() {
        // 64 KiB probe on 256 KiB piece torrent -> 512 KiB window (2 pieces)
        assert_eq!(stream_lookahead(65_536, 262_144), 524_288);
        // 64 KiB probe on 4 MiB piece torrent -> two pieces (8 MiB), still bounded
        assert_eq!(stream_lookahead(65_536, 4 * 1024 * 1024), 8 * 1024 * 1024);
        // 1 MiB bounded read is still treated as a probe
        assert_eq!(stream_lookahead(1024 * 1024, 262_144), 1024 * 1024);
    }

    #[test]
    fn playback_stream_gets_wide_lookahead() {
        // 20 MiB bounded read -> at least 64 MiB
        assert_eq!(
            stream_lookahead(20 * 1024 * 1024, 262_144),
            64 * 1024 * 1024
        );
        // 200 MiB bounded read -> the requested range
        assert_eq!(
            stream_lookahead(200 * 1024 * 1024, 262_144),
            200 * 1024 * 1024
        );
        // 2 MiB bounded read -> at least 64 MiB
        assert_eq!(stream_lookahead(2 * 1024 * 1024, 262_144), 64 * 1024 * 1024);
        // 276 MiB full stream -> the whole requested range
        assert_eq!(
            stream_lookahead(276 * 1024 * 1024, 262_144),
            276 * 1024 * 1024
        );
    }
}
