//! Bounded two-tier (L1 memory LRU + L2 disk LRU) NZB segment cache with
//! single-flight in-flight deduplication.

use axum::body::Bytes;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::time::SystemTime;
use tokio::sync::{Mutex, Notify};

const DEFAULT_MEM_CACHE_BYTES: usize = 64 * 1024 * 1024; // 64 MiB
const DEFAULT_DISK_CACHE_BYTES: u64 = 512 * 1024 * 1024; // 512 MiB

/// Configured L1 memory cache size in bytes (used to bound NZB read-ahead).
pub(super) fn mem_cache_limit_bytes() -> usize {
    std::env::var("STREMIO_RS_NZB_MEM_CACHE_MB")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .map(|mb| mb.saturating_mul(1024 * 1024))
        .unwrap_or(DEFAULT_MEM_CACHE_BYTES)
}

#[derive(Clone, Debug)]
pub struct CachedSegment {
    pub data: Bytes,
    pub file_size: Option<u64>,
    pub offset: Option<u64>,
}

struct MemEntry {
    seg: CachedSegment,
    last_touch: u64,
}

struct DiskEntry {
    size: u64,
    last_touch: u64,
}

struct MemState {
    map: HashMap<String, MemEntry>,
    total_bytes: usize,
    max_bytes: usize,
}

struct DiskState {
    dir: Option<PathBuf>,
    initialized: bool,
    /// Keyed by disk filename (e.g. "<hash>.seg") so startup indexing matches lookups.
    map: HashMap<String, DiskEntry>,
    total_bytes: u64,
    max_bytes: u64,
}

pub struct SegmentCache {
    mem: Mutex<MemState>,
    disk: Mutex<DiskState>,
    inflight: StdMutex<HashMap<String, Arc<Notify>>>,
    clock: AtomicU64,
}

impl SegmentCache {
    pub fn new() -> Arc<Self> {
        let mem_mb = std::env::var("STREMIO_RS_NZB_MEM_CACHE_MB")
            .ok()
            .and_then(|s| s.parse::<usize>().ok());
        let max_mem = mem_mb
            .map(|m| m.saturating_mul(1024 * 1024))
            .unwrap_or(DEFAULT_MEM_CACHE_BYTES);

        let disk_mb = std::env::var("STREMIO_RS_NZB_DISK_CACHE_MB")
            .ok()
            .and_then(|s| s.parse::<u64>().ok());
        let max_disk = disk_mb
            .map(|m| m.saturating_mul(1024 * 1024))
            .unwrap_or(DEFAULT_DISK_CACHE_BYTES);

        Self::with_limits(max_mem, max_disk, None)
    }

    pub fn with_limits(
        max_mem_bytes: usize,
        max_disk_bytes: u64,
        disk_dir: Option<PathBuf>,
    ) -> Arc<Self> {
        Arc::new(Self {
            mem: Mutex::new(MemState {
                map: HashMap::new(),
                total_bytes: 0,
                max_bytes: max_mem_bytes,
            }),
            disk: Mutex::new(DiskState {
                dir: disk_dir,
                initialized: false,
                map: HashMap::new(),
                total_bytes: 0,
                max_bytes: max_disk_bytes,
            }),
            inflight: StdMutex::new(HashMap::new()),
            clock: AtomicU64::new(1),
        })
    }

    fn tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::Relaxed)
    }

    fn disk_filename(key: &str) -> String {
        format!("{}.seg", crate::hash_id(key))
    }

    /// Initialize and index the L2 disk cache directory on startup:
    /// removes stale `.tmp` files, accounts for existing `.seg` files ordered by
    /// modification time, and evicts oldest entries if total size exceeds `max_bytes`.
    pub async fn init_disk_cache(&self, base_cache_dir: &Path) {
        let _ = self.ensure_disk_dir(Some(base_cache_dir)).await;
    }

    async fn ensure_disk_dir(&self, base_cache_dir: Option<&Path>) -> Option<PathBuf> {
        let dir = {
            let mut d = self.disk.lock().await;
            if d.max_bytes == 0 {
                return None;
            }
            if d.initialized {
                return d.dir.clone();
            }
            let dir = if let Some(ref existing) = d.dir {
                existing.clone()
            } else {
                let base = base_cache_dir?;
                let created = base.join("nzb_segments");
                if tokio::fs::create_dir_all(&created).await.is_err() {
                    return None;
                }
                d.dir = Some(created.clone());
                created
            };
            dir
        };

        // Scan directory outside the lock to avoid blocking concurrent operations during I/O.
        let mut stale_tmps: Vec<PathBuf> = Vec::new();
        let mut existing_segs: Vec<(String, u64, SystemTime)> = Vec::new();
        if let Ok(mut rd) = tokio::fs::read_dir(&dir).await {
            while let Ok(Some(entry)) = rd.next_entry().await {
                let path = entry.path();
                let Some(name_os) = path.file_name() else {
                    continue;
                };
                let name = name_os.to_string_lossy().into_owned();
                if name.ends_with(".tmp") {
                    stale_tmps.push(path);
                    continue;
                }
                if !name.ends_with(".seg") {
                    continue;
                }
                if let Ok(meta) = entry.metadata().await {
                    if meta.is_file() {
                        let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                        existing_segs.push((name, meta.len(), mtime));
                    }
                }
            }
        }

        for tmp in stale_tmps {
            let _ = tokio::fs::remove_file(tmp).await;
        }

        // Oldest mtime first so oldest files receive the smallest `last_touch` ticks.
        existing_segs.sort_by_key(|(_, _, mtime)| *mtime);

        let evict_paths: Vec<PathBuf> = {
            let mut d = self.disk.lock().await;
            if d.initialized {
                return d.dir.clone();
            }
            for (fname, size, _) in existing_segs {
                if !d.map.contains_key(&fname) {
                    let t = self.tick();
                    d.total_bytes = d.total_bytes.saturating_add(size);
                    d.map.insert(
                        fname,
                        DiskEntry {
                            size,
                            last_touch: t,
                        },
                    );
                }
            }
            let mut to_remove = Vec::new();
            while d.total_bytes > d.max_bytes && !d.map.is_empty() {
                if let Some(oldest_k) = d
                    .map
                    .iter()
                    .min_by_key(|(_, v)| v.last_touch)
                    .map(|(k, _)| k.clone())
                {
                    if let Some(removed) = d.map.remove(&oldest_k) {
                        d.total_bytes = d.total_bytes.saturating_sub(removed.size);
                        to_remove.push(dir.join(oldest_k));
                    }
                } else {
                    break;
                }
            }
            d.initialized = true;
            to_remove
        };

        for p in evict_paths {
            let _ = tokio::fs::remove_file(p).await;
        }

        Some(dir)
    }

    pub async fn get(&self, key: &str, base_cache_dir: Option<&Path>) -> Option<CachedSegment> {
        let now = self.tick();
        {
            let mut m = self.mem.lock().await;
            if let Some(e) = m.map.get_mut(key) {
                e.last_touch = now;
                return Some(e.seg.clone());
            }
        }
        // Check L2 disk cache
        let dir = self.ensure_disk_dir(base_cache_dir).await?;
        let fname = Self::disk_filename(key);
        let path = dir.join(&fname);
        let raw = tokio::fs::read(&path).await.ok()?;
        let seg = decode_disk_record(&raw)?;
        {
            let mut d = self.disk.lock().await;
            if let Some(e) = d.map.get_mut(&fname) {
                e.last_touch = now;
            } else {
                let sz = raw.len() as u64;
                d.total_bytes = d.total_bytes.saturating_add(sz);
                d.map.insert(
                    fname,
                    DiskEntry {
                        size: sz,
                        last_touch: now,
                    },
                );
            }
        }
        self.put_mem(key.to_string(), seg.clone()).await;
        Some(seg)
    }

    async fn put_mem(&self, key: String, seg: CachedSegment) {
        let sz = seg.data.len();
        let now = self.tick();
        let mut m = self.mem.lock().await;
        if m.max_bytes == 0 || sz > m.max_bytes {
            return;
        }
        if let Some(old) = m.map.remove(&key) {
            m.total_bytes = m.total_bytes.saturating_sub(old.seg.data.len());
        }
        while m.total_bytes.saturating_add(sz) > m.max_bytes && !m.map.is_empty() {
            if let Some(oldest_k) = m
                .map
                .iter()
                .min_by_key(|(_, v)| v.last_touch)
                .map(|(k, _)| k.clone())
            {
                if let Some(removed) = m.map.remove(&oldest_k) {
                    m.total_bytes = m.total_bytes.saturating_sub(removed.seg.data.len());
                }
            } else {
                break;
            }
        }
        m.total_bytes = m.total_bytes.saturating_add(sz);
        m.map.insert(
            key,
            MemEntry {
                seg,
                last_touch: now,
            },
        );
    }

    pub async fn put(&self, key: String, seg: CachedSegment, base_cache_dir: Option<&Path>) {
        self.put_mem(key.clone(), seg.clone()).await;

        let Some(dir) = self.ensure_disk_dir(base_cache_dir).await else {
            return;
        };
        let encoded = encode_disk_record(&seg);
        let sz = encoded.len() as u64;
        let now = self.tick();
        let fname = Self::disk_filename(&key);
        let path = dir.join(&fname);

        let evict_paths: Vec<PathBuf> = {
            let mut d = self.disk.lock().await;
            if d.max_bytes == 0 || sz > d.max_bytes {
                return;
            }
            if let Some(old) = d.map.remove(&fname) {
                d.total_bytes = d.total_bytes.saturating_sub(old.size);
            }
            let mut to_remove = Vec::new();
            while d.total_bytes.saturating_add(sz) > d.max_bytes && !d.map.is_empty() {
                if let Some(oldest_k) = d
                    .map
                    .iter()
                    .min_by_key(|(_, v)| v.last_touch)
                    .map(|(k, _)| k.clone())
                {
                    if let Some(removed) = d.map.remove(&oldest_k) {
                        d.total_bytes = d.total_bytes.saturating_sub(removed.size);
                        to_remove.push(dir.join(oldest_k));
                    }
                } else {
                    break;
                }
            }
            d.total_bytes = d.total_bytes.saturating_add(sz);
            d.map.insert(
                fname.clone(),
                DiskEntry {
                    size: sz,
                    last_touch: now,
                },
            );
            to_remove
        };

        for p in evict_paths {
            let _ = tokio::fs::remove_file(p).await;
        }
        let tmp = dir.join(format!("{}.{}.seg.tmp", fname, now));
        let wrote = tokio::fs::write(&tmp, &encoded).await.is_ok()
            && tokio::fs::rename(&tmp, &path).await.is_ok();
        if !wrote {
            let _ = tokio::fs::remove_file(&tmp).await;
            let mut d = self.disk.lock().await;
            if let Some(removed) = d.map.remove(&fname) {
                d.total_bytes = d.total_bytes.saturating_sub(removed.size);
            }
        }
    }

    pub(super) async fn disk_available(&self, base: &Path) -> bool {
        self.ensure_disk_dir(Some(base)).await.is_some()
    }

    /// Decoded size if this segment is stored on disk.
    pub(super) async fn disk_segment_size(&self, key: &str, base: &Path) -> Option<u64> {
        let dir = self.ensure_disk_dir(Some(base)).await?;
        let fname = Self::disk_filename(key);
        let tick = self.tick();
        let mut d = self.disk.lock().await;
        let e = d.map.get_mut(&fname)?;
        if tokio::fs::metadata(dir.join(&fname)).await.is_err() {
            return None;
        }
        e.last_touch = tick;
        Some(e.size.saturating_sub(17))
    }

    pub(super) async fn memory_segment(&self, key: &str) -> Option<CachedSegment> {
        self.mem.lock().await.map.get(key).map(|e| e.seg.clone())
    }

    /// Single-flight helper: returns `Ok(seg)` from cache or runs `fetch` once
    /// across concurrent callers for the same `key`.
    pub async fn get_or_fetch<F, Fut>(
        &self,
        key: &str,
        base_cache_dir: Option<&Path>,
        fetch: F,
    ) -> Result<CachedSegment, String>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<CachedSegment, String>>,
    {
        loop {
            if let Some(hit) = self.get(key, base_cache_dir).await {
                return Ok(hit);
            }
            let waiter_opt = {
                let mut map = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(notify) = map.get(key) {
                    Some(notify.clone())
                } else {
                    map.insert(key.to_string(), Arc::new(Notify::new()));
                    None
                }
            };
            if let Some(notify) = waiter_opt {
                // Subscribe before checking so a completion between the check and the
                // wait cannot be missed.
                let notified = notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                notified.await;
                continue;
            }
            // We are the leader for this key. The guard releases waiters even if
            // this future is cancelled (for example an aborted read-ahead task).
            let guard = InflightGuard { cache: self, key };
            let res = fetch().await;
            if let Ok(ref seg) = res {
                self.put(key.to_string(), seg.clone(), base_cache_dir).await;
            }
            drop(guard);
            return res;
        }
    }

    #[cfg(test)]
    pub async fn mem_bytes(&self) -> usize {
        self.mem.lock().await.total_bytes
    }

    #[cfg(test)]
    pub async fn disk_bytes(&self) -> u64 {
        self.disk.lock().await.total_bytes
    }
}

/// Binary disk record:
/// [flags: u8] (bit 0 = has file_size, bit 1 = has offset)
/// [file_size: u64 LE]
/// [offset: u64 LE]
/// [payload bytes...]
fn encode_disk_record(seg: &CachedSegment) -> Vec<u8> {
    let mut out = Vec::with_capacity(17 + seg.data.len());
    let mut flags = 0u8;
    if seg.file_size.is_some() {
        flags |= 1;
    }
    if seg.offset.is_some() {
        flags |= 2;
    }
    out.push(flags);
    out.extend_from_slice(&seg.file_size.unwrap_or(0).to_le_bytes());
    out.extend_from_slice(&seg.offset.unwrap_or(0).to_le_bytes());
    out.extend_from_slice(&seg.data);
    out
}

fn decode_disk_record(raw: &[u8]) -> Option<CachedSegment> {
    if raw.len() < 17 {
        return None;
    }
    let flags = raw[0];
    let fs = u64::from_le_bytes(raw[1..9].try_into().ok()?);
    let off = u64::from_le_bytes(raw[9..17].try_into().ok()?);
    Some(CachedSegment {
        data: Bytes::copy_from_slice(&raw[17..]),
        file_size: if flags & 1 != 0 { Some(fs) } else { None },
        offset: if flags & 2 != 0 { Some(off) } else { None },
    })
}

/// Removes an in-flight marker and wakes waiters when the leader finishes or is cancelled.
struct InflightGuard<'a> {
    cache: &'a SegmentCache,
    key: &'a str,
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        let removed = self
            .cache
            .inflight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(self.key);
        if let Some(notify) = removed {
            notify.notify_waiters();
        }
    }
}
