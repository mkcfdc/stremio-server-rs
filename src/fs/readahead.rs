//! Pipelined adaptive readahead stream for positional remote backends (SFTP, SMB, NFS).
//!
//! - Small bounded probes (<= 1 MiB, e.g. ffprobe / MP4 moov / MKV Cues): exact blocks only,
//!   zero extra readahead.
//! - Larger/open ranges: starts at 2 blocks (512 KiB) in flight and doubles up to 32 blocks
//!   (8 MiB) per stream as the client keeps consuming, bounded by a shared global budget
//!   (64 MiB) and clamped to the requested range end.
//! - Transient read errors retry up to 3 times (100 ms, 250 ms, 500 ms) via backend reopen,
//!   verifying file size and mtime have not changed; otherwise the HTTP stream fails loudly.

use super::cache::{BlockKey, FsBlockCache, FS_BLOCK_SIZE};
use super::{FileStat, FsError, OpenHandle, PositionalFile, RemoteBackend};
use bytes::Bytes;
use futures_util::Stream;
use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};

/// Requests <= 1 MiB are treated as probes and fetch only the requested blocks.
const PROBE_NO_READAHEAD_MAX: u64 = 1024 * 1024;
const INITIAL_WINDOW_BLOCKS: usize = 2; // 512 KiB
const MAX_WINDOW_BLOCKS: usize = 32; // 8 MiB per stream
const RETRY_DELAYS_MS: [u64; 3] = [100, 250, 500];

/// Fetch one aligned block (up to `FS_BLOCK_SIZE`, clamped to file size) using the
/// shared single-flight cache, retrying transient backend failures with size/mtime verification.
async fn fetch_block_with_retry(
    backend: Arc<dyn RemoteBackend>,
    source_name: String,
    rel_path: String,
    expected_stat: FileStat,
    handle_slot: Arc<tokio::sync::RwLock<Arc<dyn PositionalFile>>>,
    cache: Arc<FsBlockCache>,
    block_index: u64,
) -> Result<Bytes, String> {
    let key = BlockKey {
        source: source_name,
        path: rel_path.clone(),
        size: expected_stat.size,
        mtime: expected_stat.mtime,
        file_id: expected_stat.file_id.clone(),
        block_index,
    };
    let offset = block_index.saturating_mul(FS_BLOCK_SIZE);
    let expected_len = FS_BLOCK_SIZE.min(expected_stat.size.saturating_sub(offset)) as usize;
    if expected_len == 0 {
        return Ok(Bytes::new());
    }

    cache
        .get_or_fetch(key, move || async move {
            let mut last_err = String::new();
            for delay in RETRY_DELAYS_MS
                .iter()
                .map(Some)
                .chain(std::iter::once(None))
            {
                let handle = handle_slot.read().await.clone();
                match read_exact_block(handle.as_ref(), offset, expected_len).await {
                    Ok(bytes) => return Ok(bytes),
                    Err(e) => {
                        last_err = e.to_string();
                        let Some(delay_ms) = delay else {
                            break;
                        };
                        if !e.is_retryable() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(*delay_ms)).await;
                        // Reopen and verify size + mtime have not changed
                        match backend.open(&rel_path).await {
                            Ok(OpenHandle::Positional(new_h)) => {
                                let new_stat = new_h.stat();
                                if new_stat.size != expected_stat.size
                                    || (expected_stat.mtime.is_some()
                                        && new_stat.mtime.is_some()
                                        && new_stat.mtime != expected_stat.mtime)
                                {
                                    return Err(
                                        "remote file changed during streaming; aborting".into()
                                    );
                                }
                                *handle_slot.write().await = new_h;
                            }
                            Ok(OpenHandle::Stream(_)) => {
                                return Err("unexpected stream handle on positional reopen".into());
                            }
                            Err(re_err) => {
                                last_err = re_err.to_string();
                            }
                        }
                    }
                }
            }
            Err(last_err)
        })
        .await
}

/// Fill a full block even if the underlying protocol returns short reads (common in SFTP/NFS).
async fn read_exact_block(
    file: &dyn PositionalFile,
    offset: u64,
    expected_len: usize,
) -> Result<Bytes, FsError> {
    let max_chunk = file.max_read_size().max(32 * 1024);
    if expected_len <= max_chunk {
        let first = file.read_at(offset, expected_len).await?;
        if first.len() >= expected_len {
            return Ok(first.slice(..expected_len));
        }
        if first.is_empty() {
            return Err(FsError::Io("unexpected EOF from remote file".into()));
        }
        let mut buf = Vec::with_capacity(expected_len);
        buf.extend_from_slice(&first);
        while buf.len() < expected_len {
            let rem = expected_len - buf.len();
            let chunk = file.read_at(offset + buf.len() as u64, rem).await?;
            if chunk.is_empty() {
                return Err(FsError::Io(
                    "unexpected EOF while filling short read".into(),
                ));
            }
            let take = rem.min(chunk.len());
            buf.extend_from_slice(&chunk[..take]);
        }
        return Ok(Bytes::from(buf));
    }

    // Multiple sub-chunks needed (e.g., SFTP 32-128 KiB packet cap) — pipeline them concurrently!
    let mut sub_offsets = Vec::new();
    let mut pos = 0usize;
    while pos < expected_len {
        let len = max_chunk.min(expected_len - pos);
        sub_offsets.push((pos, len));
        pos += len;
    }

    let futs = sub_offsets.iter().map(|&(rel, len)| async move {
        let mut got = Vec::with_capacity(len);
        while got.len() < len {
            let rem = len - got.len();
            let chunk = file.read_at(offset + (rel + got.len()) as u64, rem).await?;
            if chunk.is_empty() {
                return Err(FsError::Io("unexpected EOF in sub-chunk read".into()));
            }
            let take = rem.min(chunk.len());
            got.extend_from_slice(&chunk[..take]);
        }
        Ok::<(usize, Vec<u8>), FsError>((rel, got))
    });

    let results = futures_util::future::try_join_all(futs).await?;
    let mut out = vec![0u8; expected_len];
    for (rel, data) in results {
        out[rel..rel + data.len()].copy_from_slice(&data);
    }
    Ok(Bytes::from(out))
}

pub struct PositionalRangeStream {
    rx: mpsc::Receiver<Result<Bytes, io::Error>>,
    cancelled: Arc<AtomicBool>,
}

impl Drop for PositionalRangeStream {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
    }
}

impl Stream for PositionalRangeStream {
    type Item = Result<Bytes, io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

type InflightBlock = (
    u64,
    tokio::task::JoinHandle<Result<Bytes, String>>,
    Option<OwnedSemaphorePermit>,
);

/// Spawn a pipelined adaptive readahead stream over `[start, end_inclusive]`.
#[allow(clippy::too_many_arguments)]
pub fn spawn_positional_range_stream(
    backend: Arc<dyn RemoteBackend>,
    source_name: String,
    rel_path: String,
    stat: FileStat,
    handle: Arc<dyn PositionalFile>,
    cache: Arc<FsBlockCache>,
    global_budget: Arc<Semaphore>,
    start: u64,
    end_inclusive: u64,
    is_bounded_probe: bool,
) -> PositionalRangeStream {
    let total_len = end_inclusive.saturating_sub(start).saturating_add(1);
    let no_readahead = is_bounded_probe && total_len <= PROBE_NO_READAHEAD_MAX;
    let first_block = start / FS_BLOCK_SIZE;
    let last_block = end_inclusive / FS_BLOCK_SIZE;
    let cancelled = Arc::new(AtomicBool::new(false));
    let cancelled_c = cancelled.clone();
    let (tx, rx) = mpsc::channel::<Result<Bytes, io::Error>>(8);
    let handle_slot = Arc::new(tokio::sync::RwLock::new(handle));

    tokio::spawn(async move {
        let mut inflight: VecDeque<InflightBlock> = VecDeque::new();
        let mut next_block = first_block;
        let mut window = if no_readahead {
            1usize
        } else {
            INITIAL_WINDOW_BLOCKS
        };
        let mut delivered_blocks = 0usize;

        while next_block <= last_block || !inflight.is_empty() {
            if cancelled_c.load(Ordering::Acquire) || tx.is_closed() {
                break;
            }

            // Fill pipelined window up to current adaptive cap & global budget
            while inflight.len() < window && next_block <= last_block {
                let permit = if inflight.is_empty() {
                    // Always allow at least 1 demand block even under heavy global load
                    global_budget.clone().try_acquire_owned().ok()
                } else {
                    match global_budget.clone().try_acquire_owned() {
                        Ok(p) => Some(p),
                        Err(_) => break,
                    }
                };
                let bidx = next_block;
                next_block += 1;
                let b = backend.clone();
                let sn = source_name.clone();
                let rp = rel_path.clone();
                let st = stat.clone();
                let hs = handle_slot.clone();
                let ca = cache.clone();
                let jh = tokio::spawn(async move {
                    fetch_block_with_retry(b, sn, rp, st, hs, ca, bidx).await
                });
                inflight.push_back((bidx, jh, permit));
            }

            if let Some((bidx, jh, _permit)) = inflight.pop_front() {
                let block_res = match jh.await {
                    Ok(Ok(bytes)) => Ok(bytes),
                    Ok(Err(e)) => Err(io::Error::other(e)),
                    Err(e) => Err(io::Error::other(format!("readahead task failed: {}", e))),
                };
                // Permit drops here, returning block slot to global budget
                match block_res {
                    Ok(block) => {
                        let block_start = bidx.saturating_mul(FS_BLOCK_SIZE);
                        let slice_start = start.saturating_sub(block_start) as usize;
                        let block_end = block_start.saturating_add(block.len() as u64);
                        let want_end = (end_inclusive + 1).min(block_end);
                        let slice_end = want_end.saturating_sub(block_start) as usize;
                        if slice_start < slice_end && slice_end <= block.len() {
                            let slice = block.slice(slice_start..slice_end);
                            if tx.send(Ok(slice)).await.is_err() {
                                break;
                            }
                        }
                        delivered_blocks += 1;
                        // Double adaptive readahead window as sequential consumption continues
                        if !no_readahead && window < MAX_WINDOW_BLOCKS && delivered_blocks >= window
                        {
                            window = (window * 2).min(MAX_WINDOW_BLOCKS);
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        break;
                    }
                }
            }
        }
    });

    PositionalRangeStream { rx, cancelled }
}
