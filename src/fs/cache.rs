//! Dedicated memory-only LRU block cache with single-flight deduplication
//! for remote file streaming, modeled on `src/nzb/cache.rs`.
//!
//! - Separate 64 MiB default budget (never shares budget with NZB segment cache).
//! - Keyed by source + path + size + mtime + file_id + block_index so replaced
//!   remote files never serve stale blocks.
//! - Preferentially retains head (first 1 MiB) and tail (last 1 MiB) blocks for
//!   MP4 moov / MKV Cues / repeated ffprobe & player probes.
//! - Cancellation-safe: dropping a caller never cancels an in-flight block read
//!   that would corrupt an underlying protocol session; the fetch drains into cache.

use bytes::Bytes;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use tokio::sync::{Mutex, Notify};

pub const FS_BLOCK_SIZE: u64 = 256 * 1024; // 256 KiB
pub const DEFAULT_FS_CACHE_BYTES: usize = 64 * 1024 * 1024; // 64 MiB
const HEAD_TAIL_PIN_BYTES: u64 = 1024 * 1024; // 1 MiB

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct BlockKey {
    pub source: String,
    pub path: String,
    pub size: u64,
    pub mtime: Option<i64>,
    pub file_id: Option<String>,
    pub block_index: u64,
}

impl BlockKey {
    pub fn is_head_or_tail(&self) -> bool {
        let offset = self.block_index.saturating_mul(FS_BLOCK_SIZE);
        if offset < HEAD_TAIL_PIN_BYTES {
            return true;
        }
        let tail_start = self.size.saturating_sub(HEAD_TAIL_PIN_BYTES);
        offset.saturating_add(FS_BLOCK_SIZE) > tail_start
    }
}

struct CacheEntry {
    data: Bytes,
    last_touch: u64,
    pinned: bool,
}

struct CacheMap {
    map: HashMap<BlockKey, CacheEntry>,
    total_bytes: usize,
}

struct Inflight {
    notify: Notify,
    result: StdMutex<Option<Result<Bytes, String>>>,
}

pub struct FsBlockCache {
    max_bytes: usize,
    tick: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    mem: Mutex<CacheMap>,
    inflight: StdMutex<HashMap<BlockKey, Arc<Inflight>>>,
}

impl FsBlockCache {
    pub fn new(max_bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            max_bytes,
            tick: AtomicU64::new(1),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            mem: Mutex::new(CacheMap {
                map: HashMap::new(),
                total_bytes: 0,
            }),
            inflight: StdMutex::new(HashMap::new()),
        })
    }

    fn next_tick(&self) -> u64 {
        self.tick.fetch_add(1, Ordering::Relaxed)
    }

    pub async fn get(&self, key: &BlockKey) -> Option<Bytes> {
        if self.max_bytes == 0 {
            return None;
        }
        let tick = self.next_tick();
        let mut g = self.mem.lock().await;
        if let Some(entry) = g.map.get_mut(key) {
            entry.last_touch = tick;
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Some(entry.data.clone());
        }
        None
    }

    pub async fn put(&self, key: BlockKey, data: Bytes) {
        if self.max_bytes == 0 || data.len() > self.max_bytes {
            return;
        }
        let tick = self.next_tick();
        let pinned = key.is_head_or_tail();
        let new_len = data.len();
        let mut g = self.mem.lock().await;
        if let Some(old) = g.map.remove(&key) {
            g.total_bytes = g.total_bytes.saturating_sub(old.data.len());
        }
        while g.total_bytes + new_len > self.max_bytes && !g.map.is_empty() {
            // Prefer evicting oldest non-pinned block; fall back to oldest pinned block.
            let victim = g
                .map
                .iter()
                .filter(|(_, e)| !e.pinned)
                .min_by_key(|(_, e)| e.last_touch)
                .or_else(|| g.map.iter().min_by_key(|(_, e)| e.last_touch))
                .map(|(k, _)| k.clone());
            if let Some(vk) = victim {
                if let Some(removed) = g.map.remove(&vk) {
                    g.total_bytes = g.total_bytes.saturating_sub(removed.data.len());
                }
            } else {
                break;
            }
        }
        g.total_bytes += new_len;
        g.map.insert(
            key,
            CacheEntry {
                data,
                last_touch: tick,
                pinned,
            },
        );
    }

    /// Single-flight fetch: returns cached bytes or runs `fetch` once across concurrent
    /// callers for the same `BlockKey`. The fetch runs in a spawned task so a cancelled
    /// HTTP client never aborts an in-flight protocol read mid-frame.
    pub async fn get_or_fetch<F, Fut>(
        self: &Arc<Self>,
        key: BlockKey,
        fetch: F,
    ) -> Result<Bytes, String>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Bytes, String>> + Send + 'static,
    {
        if let Some(hit) = self.get(&key).await {
            return Ok(hit);
        }

        let (entry, is_leader) = {
            let mut map = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = map.get(&key) {
                (existing.clone(), false)
            } else {
                let entry = Arc::new(Inflight {
                    notify: Notify::new(),
                    result: StdMutex::new(None),
                });
                map.insert(key.clone(), entry.clone());
                (entry, true)
            }
        };

        if is_leader {
            self.misses.fetch_add(1, Ordering::Relaxed);
            let cache = self.clone();
            let key_c = key.clone();
            let entry_c = entry.clone();
            let fut = fetch();
            tokio::spawn(async move {
                let res = fut.await;
                if let Ok(ref data) = res {
                    cache.put(key_c.clone(), data.clone()).await;
                }
                {
                    let mut r = entry_c.result.lock().unwrap_or_else(|e| e.into_inner());
                    *r = Some(res);
                }
                {
                    let mut map = cache.inflight.lock().unwrap_or_else(|e| e.into_inner());
                    map.remove(&key_c);
                }
                entry_c.notify.notify_waiters();
            });
        }

        loop {
            let notified = entry.notify.notified();
            if let Some(res) = entry
                .result
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
            {
                return res;
            }
            notified.await;
        }
    }

    pub async fn stats(&self) -> (usize, usize, u64, u64) {
        let g = self.mem.lock().await;
        (
            g.map.len(),
            g.total_bytes,
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
        )
    }
}
