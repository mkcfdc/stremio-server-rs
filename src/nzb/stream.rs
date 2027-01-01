//! On-demand random-access NZB file reader with HTTP Range streaming and read-ahead.

use super::cache::CancelToken;
use super::nntp::{fetch_segment_with_opts, Priority};
use super::{NntpServerCfg, NzbFile};
use crate::Shared;
use axum::body::{Body, Bytes};
use futures_util::stream;
use std::collections::HashMap;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, OnceLock};
use tokio::sync::RwLock;

/// Default number of segments fetched ahead of the current read position.
const DEFAULT_READAHEAD_SEGMENTS: usize = 16;
/// Default upper bound on the estimated encoded bytes held by one read-ahead window.
const DEFAULT_READAHEAD_MB: u64 = 24;

#[derive(Clone, Copy, Debug)]
pub(super) struct ReadaheadCfg {
    pub(super) segments: usize,
    max_bytes: u64,
}

/// `STREMIO_RS_NZB_READAHEAD` (segments, default 16, 0 disables) and
/// `STREMIO_RS_NZB_READAHEAD_MB` (default 24 MiB, capped at the L1 memory cache size).
pub(super) fn readahead_cfg() -> ReadaheadCfg {
    static CFG: OnceLock<ReadaheadCfg> = OnceLock::new();
    *CFG.get_or_init(|| {
        let segments = std::env::var("STREMIO_RS_NZB_READAHEAD")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(DEFAULT_READAHEAD_SEGMENTS)
            .min(256);
        let mb = std::env::var("STREMIO_RS_NZB_READAHEAD_MB")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_READAHEAD_MB);
        let l1 = super::cache::mem_cache_limit_bytes() as u64;
        let max_bytes = mb.saturating_mul(1024 * 1024).min(l1);
        ReadaheadCfg {
            segments,
            max_bytes,
        }
    })
}

/// Per-response read-ahead. Prefetches upcoming segments in parallel through the
/// shared NNTP pool (in the Readahead priority lane, nearest the player first)
/// and into the bounded L1/L2 segment cache.
///
/// On seek or close, outstanding tasks are cooperatively cancelled instead of
/// hard-aborted: queued tasks exit immediately, while in-flight articles with
/// little remaining finish draining, populate the cache, and return their NNTP
/// connections cleanly to the pool.
pub(super) struct Readahead {
    tasks: Vec<(usize, Arc<CancelToken>)>,
    cfg: ReadaheadCfg,
}

impl Readahead {
    pub(super) fn new() -> Self {
        Self {
            tasks: Vec::new(),
            cfg: readahead_cfg(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn schedule(
        &mut self,
        app: &Shared,
        servers: &[NntpServerCfg],
        file: &NzbFile,
        current_idx: usize,
        seg_end_byte: u64,
        range_end: Option<u64>,
        affinity: Option<&Arc<AtomicUsize>>,
    ) {
        if self.cfg.segments == 0 || self.cfg.max_bytes == 0 || file.segments.is_empty() {
            return;
        }
        // Cancel tasks at or behind the current segment. If a demand reader is
        // already awaiting the same segment via single-flight, the fetch stays alive.
        self.tasks.retain(|(idx, token)| {
            if *idx <= current_idx {
                token.cancel();
                return false;
            }
            true
        });

        let window_end =
            compute_readahead_window(file, current_idx, seg_end_byte, range_end, self.cfg);

        // Anything beyond the window (after a jump or at range end) is no longer useful.
        self.tasks.retain(|(i, token)| {
            if *i > window_end {
                token.cancel();
                false
            } else {
                true
            }
        });

        for (i, seg) in file
            .segments
            .iter()
            .enumerate()
            .take(window_end + 1)
            .skip(current_idx + 1)
        {
            if self.tasks.iter().any(|(t, _)| *t == i) {
                continue;
            }
            let app_c = app.clone();
            let servers_c = servers.to_vec();
            let mid = seg.message_id.clone();
            let expected = (seg.bytes > 0).then_some(seg.bytes);
            let distance = i.saturating_sub(current_idx);
            let aff_c = affinity.cloned();
            let token = CancelToken::new();
            let token_c = token.clone();
            tokio::spawn(async move {
                let _ = fetch_segment_with_opts(
                    &app_c,
                    &servers_c,
                    &mid,
                    Priority::Readahead(distance),
                    expected,
                    aff_c,
                    Some(token_c),
                )
                .await;
            });
            self.tasks.push((i, token));
        }
    }
}

/// Compute the inclusive last segment index to prefetch after `current_idx`,
/// bounded by `cfg` and clamped to `range_end` (inclusive) when present.
pub(super) fn compute_readahead_window(
    file: &NzbFile,
    current_idx: usize,
    seg_end_byte: u64,
    range_end: Option<u64>,
    cfg: ReadaheadCfg,
) -> usize {
    if cfg.segments == 0 || cfg.max_bytes == 0 || file.segments.is_empty() {
        return current_idx;
    }
    let remaining_range = match range_end {
        Some(re) if re < seg_end_byte => return current_idx,
        Some(re) => Some(re.saturating_add(1).saturating_sub(seg_end_byte)),
        None => None,
    };
    let last = file.segments.len() - 1;
    let mut bytes = 0u64;
    let mut idx = current_idx + 1;
    let mut window_end = current_idx;
    while idx <= last && idx <= current_idx + cfg.segments {
        let sz = file.segments[idx].bytes;
        if bytes.saturating_add(sz) > cfg.max_bytes && idx > current_idx + 1 {
            break;
        }
        bytes = bytes.saturating_add(sz);
        window_end = idx;
        if let Some(rem) = remaining_range {
            if bytes >= rem {
                break;
            }
        }
        idx += 1;
    }
    window_end
}

impl Drop for Readahead {
    fn drop(&mut self) {
        for (_, token) in self.tasks.drain(..) {
            token.cancel();
        }
    }
}

#[derive(Debug)]
pub struct NzbFileMeta {
    pub total_size: u64,
    pub nominal_seg_size: u64,
    pub seg_offsets: RwLock<HashMap<usize, (u64, u64)>>,
}

/// Probe segment 0 (and last segment only if needed) to determine exact decoded
/// file size and nominal segment size without downloading the whole file.
pub(super) async fn probe_file(
    app: &Shared,
    servers: &[NntpServerCfg],
    file: &NzbFile,
    affinity: Option<&Arc<AtomicUsize>>,
) -> Result<Arc<NzbFileMeta>, String> {
    probe_file_with_priority(app, servers, file, Priority::Demand, affinity).await
}

pub(super) async fn probe_file_with_priority(
    app: &Shared,
    servers: &[NntpServerCfg],
    file: &NzbFile,
    priority: Priority,
    affinity: Option<&Arc<AtomicUsize>>,
) -> Result<Arc<NzbFileMeta>, String> {
    if file.segments.is_empty() {
        return Err("nzb file has no segments".into());
    }
    let exp0 = (file.segments[0].bytes > 0).then_some(file.segments[0].bytes);
    let seg0 = fetch_segment_with_opts(
        app,
        servers,
        &file.segments[0].message_id,
        priority,
        exp0,
        affinity.cloned(),
        None,
    )
    .await?;
    let seg0_len = seg0.data.len() as u64;
    let mut offsets = HashMap::new();
    let seg0_start = seg0.offset.unwrap_or(0);
    offsets.insert(0, (seg0_start, seg0_len));

    let total_size = if file.segments.len() == 1 {
        seg0_len
    } else if let Some(sz) = seg0.file_size.filter(|&s| s > 0) {
        sz
    } else {
        // Fallback: probe the last segment to see if it reports file_size or offset.
        let last_idx = file.segments.len() - 1;
        let exp_last = (file.segments[last_idx].bytes > 0).then_some(file.segments[last_idx].bytes);
        match fetch_segment_with_opts(
            app,
            servers,
            &file.segments[last_idx].message_id,
            priority,
            exp_last,
            affinity.cloned(),
            None,
        )
        .await
        {
            Ok(last) => {
                let last_len = last.data.len() as u64;
                if let Some(off) = last.offset {
                    offsets.insert(last_idx, (off, last_len));
                    off.saturating_add(last_len)
                } else if let Some(sz) = last.file_size.filter(|&s| s > 0) {
                    sz
                } else {
                    (last_idx as u64)
                        .saturating_mul(seg0_len)
                        .saturating_add(last_len)
                }
            }
            Err(_) => file.estimated_size.max(seg0_len),
        }
    };

    Ok(Arc::new(NzbFileMeta {
        total_size,
        nominal_seg_size: seg0_len.max(1),
        seg_offsets: RwLock::new(offsets),
    }))
}

/// Read one contiguous chunk starting at `offset` (up to `max_len` bytes) from
/// the segment covering `offset`, triggering background read-ahead for subsequent segments.
#[allow(clippy::too_many_arguments)]
pub(super) async fn read_chunk_at(
    app: &Shared,
    servers: &[NntpServerCfg],
    file: &NzbFile,
    meta: &NzbFileMeta,
    offset: u64,
    max_len: usize,
    range_end: Option<u64>,
    readahead: Option<&mut Readahead>,
    affinity: Option<&Arc<AtomicUsize>>,
) -> Result<Bytes, String> {
    read_chunk_at_with_priority(
        app,
        servers,
        file,
        meta,
        offset,
        max_len,
        range_end,
        readahead,
        Priority::Demand,
        affinity,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn read_chunk_at_with_priority(
    app: &Shared,
    servers: &[NntpServerCfg],
    file: &NzbFile,
    meta: &NzbFileMeta,
    offset: u64,
    max_len: usize,
    range_end: Option<u64>,
    mut readahead: Option<&mut Readahead>,
    priority: Priority,
    affinity: Option<&Arc<AtomicUsize>>,
) -> Result<Bytes, String> {
    if offset >= meta.total_size || max_len == 0 {
        return Ok(Bytes::new());
    }
    let seg_count = file.segments.len();
    let mut idx = if seg_count <= 1 {
        0
    } else {
        (offset / meta.nominal_seg_size).min((seg_count - 1) as u64) as usize
    };

    for _ in 0..16 {
        let exp = (file.segments[idx].bytes > 0).then_some(file.segments[idx].bytes);
        let seg = fetch_segment_with_opts(
            app,
            servers,
            &file.segments[idx].message_id,
            priority,
            exp,
            affinity.cloned(),
            None,
        )
        .await?;
        let seg_len = seg.data.len() as u64;
        let seg_start = if let Some(off) = seg.offset {
            off
        } else {
            let known = meta.seg_offsets.read().await.get(&idx).copied();
            known
                .map(|(s, _)| s)
                .unwrap_or_else(|| (idx as u64).saturating_mul(meta.nominal_seg_size))
        };
        meta.seg_offsets
            .write()
            .await
            .insert(idx, (seg_start, seg_len));

        if offset < seg_start && idx > 0 {
            idx -= 1;
            continue;
        }
        if offset >= seg_start.saturating_add(seg_len) && idx + 1 < seg_count {
            idx += 1;
            continue;
        }
        if offset < seg_start || offset >= seg_start.saturating_add(seg_len) {
            return Err(format!(
                "segment {} ({}..{}) does not cover offset {}",
                idx,
                seg_start,
                seg_start.saturating_add(seg_len),
                offset
            ));
        }

        if let Some(r) = readahead.as_deref_mut() {
            r.schedule(
                app,
                servers,
                file,
                idx,
                seg_start.saturating_add(seg_len),
                range_end,
                affinity,
            );
        }

        let local_start = (offset - seg_start) as usize;
        let avail = seg.data.len().saturating_sub(local_start);
        let take = avail.min(max_len);
        return Ok(seg.data.slice(local_start..local_start + take));
    }

    Err(format!("could not locate segment for offset {}", offset))
}

/// Read up to `len` bytes starting at `offset` (used for small header reads like RAR metadata).
pub(super) async fn read_bytes_at(
    app: &Shared,
    servers: &[NntpServerCfg],
    file: &NzbFile,
    meta: &NzbFileMeta,
    offset: u64,
    len: usize,
    affinity: Option<&Arc<AtomicUsize>>,
) -> Result<Vec<u8>, String> {
    read_bytes_at_with_priority(
        app,
        servers,
        file,
        meta,
        offset,
        len,
        Priority::Demand,
        affinity,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn read_bytes_at_with_priority(
    app: &Shared,
    servers: &[NntpServerCfg],
    file: &NzbFile,
    meta: &NzbFileMeta,
    offset: u64,
    len: usize,
    priority: Priority,
    affinity: Option<&Arc<AtomicUsize>>,
) -> Result<Vec<u8>, String> {
    let want = (meta.total_size.saturating_sub(offset) as usize).min(len);
    let mut out = Vec::with_capacity(want);
    let mut cursor = offset;
    while out.len() < want {
        let rem = want - out.len();
        let chunk = read_chunk_at_with_priority(
            app, servers, file, meta, cursor, rem, None, None, priority, affinity,
        )
        .await?;
        if chunk.is_empty() {
            break;
        }
        cursor = cursor.saturating_add(chunk.len() as u64);
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

/// Create a lazy HTTP response `Body` that streams `start..=end` on demand without
/// ever buffering the whole file in memory.
pub(super) fn stream_file_range(
    app: Shared,
    servers: Vec<NntpServerCfg>,
    file: NzbFile,
    meta: Arc<NzbFileMeta>,
    start: u64,
    end: u64,
    affinity: Arc<AtomicUsize>,
) -> Body {
    let total_to_send = if end >= start && meta.total_size > 0 {
        end - start + 1
    } else {
        0
    };
    let s = stream::unfold(
        (
            app,
            servers,
            file,
            meta,
            start,
            end,
            total_to_send,
            Readahead::new(),
            affinity,
        ),
        |(app, servers, file, meta, cursor, end, remaining, mut readahead, affinity)| async move {
            if remaining == 0 {
                return None;
            }
            let want = remaining.min(1024 * 1024) as usize;
            match read_chunk_at(
                &app,
                &servers,
                &file,
                &meta,
                cursor,
                want,
                Some(end),
                Some(&mut readahead),
                Some(&affinity),
            )
            .await
            {
                Ok(chunk) if chunk.is_empty() => None,
                Ok(chunk) => {
                    let n = chunk.len() as u64;
                    let next_cursor = cursor.saturating_add(n);
                    let next_rem = remaining.saturating_sub(n);
                    Some((
                        Ok::<Bytes, std::io::Error>(chunk),
                        (
                            app,
                            servers,
                            file,
                            meta,
                            next_cursor,
                            end,
                            next_rem,
                            readahead,
                            affinity,
                        ),
                    ))
                }
                Err(e) => {
                    crate::util::log_warn(&format!(
                        "NZB: stream interrupted file={:?} offset={} error={:?}",
                        super::diag::safe_text(&file.name),
                        cursor,
                        super::diag::safe_text(&e)
                    ));
                    Some((
                        Err(std::io::Error::other(e)),
                        (
                            app, servers, file, meta, cursor, end, 0, readahead, affinity,
                        ),
                    ))
                }
            }
        },
    );
    Body::from_stream(s)
}

pub(super) async fn fetch_first(
    app: &Shared,
    servers: &[NntpServerCfg],
    message_id: &str,
    affinity: Option<&Arc<AtomicUsize>>,
) -> Result<Vec<u8>, String> {
    let seg = fetch_segment_with_opts(
        app,
        servers,
        message_id,
        Priority::Demand,
        None,
        affinity.cloned(),
        None,
    )
    .await?;
    Ok(seg.data.iter().take(16).copied().collect())
}
