//! On-demand random-access NZB file reader with HTTP Range streaming and read-ahead.

use super::nntp::fetch_segment;
use super::{NntpServerCfg, NzbFile};
use crate::Shared;
use axum::body::{Body, Bytes};
use futures_util::stream;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

const READAHEAD_SEGMENTS: usize = 4;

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
) -> Result<Arc<NzbFileMeta>, String> {
    if file.segments.is_empty() {
        return Err("nzb file has no segments".into());
    }
    let seg0 = fetch_segment(app, servers, &file.segments[0].message_id).await?;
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
        match fetch_segment(app, servers, &file.segments[last_idx].message_id).await {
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

fn spawn_readahead(app: &Shared, servers: &[NntpServerCfg], file: &NzbFile, current_idx: usize) {
    let end_idx = (current_idx + READAHEAD_SEGMENTS).min(file.segments.len().saturating_sub(1));
    if end_idx <= current_idx {
        return;
    }
    for seg in &file.segments[(current_idx + 1)..=end_idx] {
        let app_c = app.clone();
        let servers_c = servers.to_vec();
        let mid = seg.message_id.clone();
        tokio::spawn(async move {
            let _ = fetch_segment(&app_c, &servers_c, &mid).await;
        });
    }
}

/// Read one contiguous chunk starting at `offset` (up to `max_len` bytes) from
/// the segment covering `offset`, triggering background read-ahead for subsequent segments.
pub(super) async fn read_chunk_at(
    app: &Shared,
    servers: &[NntpServerCfg],
    file: &NzbFile,
    meta: &NzbFileMeta,
    offset: u64,
    max_len: usize,
    prefetch: bool,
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
        let seg = fetch_segment(app, servers, &file.segments[idx].message_id).await?;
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

        if prefetch {
            spawn_readahead(app, servers, file, idx);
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
) -> Result<Vec<u8>, String> {
    let want = (meta.total_size.saturating_sub(offset) as usize).min(len);
    let mut out = Vec::with_capacity(want);
    let mut cursor = offset;
    while out.len() < want {
        let rem = want - out.len();
        let chunk = read_chunk_at(app, servers, file, meta, cursor, rem, false).await?;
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
) -> Body {
    let total_to_send = if end >= start && meta.total_size > 0 {
        end - start + 1
    } else {
        0
    };
    let s = stream::unfold(
        (app, servers, file, meta, start, total_to_send),
        |(app, servers, file, meta, cursor, remaining)| async move {
            if remaining == 0 {
                return None;
            }
            let want = remaining.min(1024 * 1024) as usize;
            match read_chunk_at(&app, &servers, &file, &meta, cursor, want, true).await {
                Ok(chunk) if chunk.is_empty() => None,
                Ok(chunk) => {
                    let n = chunk.len() as u64;
                    let next_cursor = cursor.saturating_add(n);
                    let next_rem = remaining.saturating_sub(n);
                    Some((
                        Ok::<Bytes, std::io::Error>(chunk),
                        (app, servers, file, meta, next_cursor, next_rem),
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
                        (app, servers, file, meta, cursor, 0),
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
) -> Result<Vec<u8>, String> {
    let seg = fetch_segment(app, servers, message_id).await?;
    Ok(seg.data.iter().take(16).copied().collect())
}
