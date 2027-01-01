//! Bounded two-tier (L1 memory LRU + L2 disk LRU) NZB segment cache with
//! cancellation-safe single-flight deduplication and async bounded disk writes.

use axum::body::Bytes;
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::time::SystemTime;
use tokio::sync::{mpsc, oneshot, Mutex, Notify};

const DEFAULT_MEM_CACHE_BYTES: usize = 64 * 1024 * 1024; // 64 MiB
const DEFAULT_DISK_CACHE_BYTES: u64 = 512 * 1024 * 1024; // 512 MiB
const DEFAULT_DISK_WRITE_QUEUE: usize = 64;
pub(super) const CANCELLED_ERR: &str = "nntp fetch cancelled";

/// Cooperative cancellation signal used by read-ahead and single-flight fetches.
#[derive(Default)]
pub(super) struct CancelToken {
    flag: AtomicBool,
    notify: Notify,
}

impl CancelToken {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub(super) fn cancel(&self) {
        if !self.flag.swap(true, Ordering::AcqRel) {
            self.notify.notify_waiters();
        }
    }

    pub(super) fn clear(&self) {
        self.flag.store(false, Ordering::Release);
    }

    pub(super) fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }

    pub(super) async fn cancelled(&self) {
        loop {
            let n = self.notify.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            if self.is_cancelled() {
                return;
            }
            n.await;
        }
    }
}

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

struct InflightEntry {
    notify: Notify,
    result: StdMutex<Option<Result<CachedSegment, String>>>,
    waiters: AtomicUsize,
    cancel: Arc<CancelToken>,
}

enum DiskOp {
    Write {
        key: String,
        seg: CachedSegment,
        base_cache_dir: Option<PathBuf>,
    },
    Flush(oneshot::Sender<()>),
}

pub struct SegmentCache {
    mem: Mutex<MemState>,
    disk: Mutex<DiskState>,
    inflight: StdMutex<HashMap<String, Arc<InflightEntry>>>,
    clock: AtomicU64,
    writer: StdMutex<Option<mpsc::Sender<DiskOp>>>,
    disk_write_queue_cap: usize,
    disk_writes_skipped: AtomicU64,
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
        Self::with_limits_and_queue(
            max_mem_bytes,
            max_disk_bytes,
            disk_dir,
            DEFAULT_DISK_WRITE_QUEUE,
        )
    }

    pub(super) fn with_limits_and_queue(
        max_mem_bytes: usize,
        max_disk_bytes: u64,
        disk_dir: Option<PathBuf>,
        queue_cap: usize,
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
            writer: StdMutex::new(None),
            disk_write_queue_cap: queue_cap.max(1),
            disk_writes_skipped: AtomicU64::new(0),
        })
    }

    fn tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::Relaxed)
    }

    fn disk_filename(key: &str) -> String {
        format!("{}.seg", crate::hash_id(key))
    }

    fn ensure_writer(self: &Arc<Self>) -> mpsc::Sender<DiskOp> {
        let mut guard = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ref tx) = *guard {
            if !tx.is_closed() {
                return tx.clone();
            }
        }
        let (tx, mut rx) = mpsc::channel::<DiskOp>(self.disk_write_queue_cap);
        let cache = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(op) = rx.recv().await {
                let Some(cache) = cache.upgrade() else {
                    break;
                };
                match op {
                    DiskOp::Write {
                        key,
                        seg,
                        base_cache_dir,
                    } => {
                        cache
                            .write_disk_now(&key, &seg, base_cache_dir.as_deref())
                            .await;
                    }
                    DiskOp::Flush(done) => {
                        let _ = done.send(());
                    }
                }
            }
        });
        *guard = Some(tx.clone());
        tx
    }

    /// Wait for all currently queued background disk writes to complete.
    pub async fn flush_disk(self: &Arc<Self>) {
        let tx = {
            let guard = self.writer.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        let Some(tx) = tx else {
            return;
        };
        let (done_tx, done_rx) = oneshot::channel();
        if tx.send(DiskOp::Flush(done_tx)).await.is_ok() {
            let _ = done_rx.await;
        }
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
        // Check L2 disk cache (zero-copy slice over the read buffer).
        let dir = self.ensure_disk_dir(base_cache_dir).await?;
        let fname = Self::disk_filename(key);
        let path = dir.join(&fname);
        let raw = tokio::fs::read(&path).await.ok()?;
        let sz = raw.len() as u64;
        let seg = decode_disk_record(raw)?;
        {
            let mut d = self.disk.lock().await;
            if let Some(e) = d.map.get_mut(&fname) {
                e.last_touch = now;
            } else {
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

    async fn write_disk_now(&self, key: &str, seg: &CachedSegment, base_cache_dir: Option<&Path>) {
        let Some(dir) = self.ensure_disk_dir(base_cache_dir).await else {
            return;
        };
        let encoded = encode_disk_record(seg);
        let sz = encoded.len() as u64;
        let now = self.tick();
        let fname = Self::disk_filename(key);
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

    /// Store in L1 memory immediately and enqueue an asynchronous L2 disk write.
    /// If the bounded disk write queue is full, the disk write is skipped without blocking.
    pub async fn put(
        self: &Arc<Self>,
        key: String,
        seg: CachedSegment,
        base_cache_dir: Option<&Path>,
    ) {
        self.put_mem(key.clone(), seg.clone()).await;
        let tx = self.ensure_writer();
        if tx
            .try_send(DiskOp::Write {
                key,
                seg,
                base_cache_dir: base_cache_dir.map(Path::to_path_buf),
            })
            .is_err()
        {
            self.disk_writes_skipped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Store in L1 memory and wait for the L2 disk write to finish (used by prewarm).
    pub async fn put_sync(
        self: &Arc<Self>,
        key: String,
        seg: CachedSegment,
        base_cache_dir: Option<&Path>,
    ) {
        self.put_mem(key.clone(), seg.clone()).await;
        let tx = self.ensure_writer();
        let _ = tx
            .send(DiskOp::Write {
                key,
                seg,
                base_cache_dir: base_cache_dir.map(Path::to_path_buf),
            })
            .await;
        self.flush_disk().await;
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
    ///
    /// If the original caller is cancelled while another waiter is waiting, the
    /// spawned fetch continues uninterrupted for the remaining waiter(s). When
    /// every waiter has left, `cancel` is signalled so the fetch can stop or
    /// drain cleanly without restarting.
    pub(super) async fn get_or_fetch<F, Fut>(
        self: &Arc<Self>,
        key: &str,
        base_cache_dir: Option<&Path>,
        caller_cancel: Option<Arc<CancelToken>>,
        mut fetch: F,
    ) -> Result<CachedSegment, String>
    where
        F: FnMut(Arc<CancelToken>) -> Fut,
        Fut: Future<Output = Result<CachedSegment, String>> + Send + 'static,
    {
        loop {
            if caller_cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
                return Err(CANCELLED_ERR.into());
            }
            if let Some(hit) = self.get(key, base_cache_dir).await {
                return Ok(hit);
            }

            let (entry, is_leader) = {
                let mut map = self.inflight.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(existing) = map.get(key) {
                    existing.waiters.fetch_add(1, Ordering::AcqRel);
                    // Another reader wants this segment: clear any prior cancel signal.
                    existing.cancel.clear();
                    (existing.clone(), false)
                } else {
                    let entry = Arc::new(InflightEntry {
                        notify: Notify::new(),
                        result: StdMutex::new(None),
                        waiters: AtomicUsize::new(1),
                        cancel: CancelToken::new(),
                    });
                    map.insert(key.to_string(), entry.clone());
                    (entry, true)
                }
            };

            let waiter_guard = WaiterGuard {
                entry: entry.clone(),
            };

            if is_leader {
                let fut = fetch(entry.cancel.clone());
                let cache = self.clone();
                let key_owned = key.to_string();
                let dir_owned = base_cache_dir.map(Path::to_path_buf);
                let entry_c = entry.clone();
                tokio::spawn(async move {
                    let res = fut.await;
                    if let Ok(ref seg) = res {
                        cache
                            .put(key_owned.clone(), seg.clone(), dir_owned.as_deref())
                            .await;
                    }
                    {
                        let mut slot = entry_c.result.lock().unwrap_or_else(|e| e.into_inner());
                        *slot = Some(res);
                    }
                    {
                        let mut map = cache.inflight.lock().unwrap_or_else(|e| e.into_inner());
                        if map
                            .get(&key_owned)
                            .is_some_and(|e| Arc::ptr_eq(e, &entry_c))
                        {
                            map.remove(&key_owned);
                        }
                    }
                    entry_c.notify.notify_waiters();
                });
            }

            let res = loop {
                let notified = entry.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if let Some(res) = entry
                    .result
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                {
                    break res;
                }
                if let Some(ref cc) = caller_cancel {
                    tokio::select! {
                        _ = notified => {}
                        _ = cc.cancelled() => {
                            break Err(CANCELLED_ERR.into());
                        }
                    }
                } else {
                    notified.await;
                }
            };
            drop(waiter_guard);

            // If we joined an in-flight entry that was already winding down from
            // a previous cancellation while we ourselves were not cancelled, retry once.
            if !is_leader
                && res.as_ref().is_err_and(|e| e == CANCELLED_ERR)
                && !caller_cancel.as_ref().is_some_and(|c| c.is_cancelled())
            {
                continue;
            }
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

    #[cfg(test)]
    pub fn disk_writes_skipped(&self) -> u64 {
        self.disk_writes_skipped.load(Ordering::Relaxed)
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

fn decode_disk_record(raw: Vec<u8>) -> Option<CachedSegment> {
    if raw.len() < 17 {
        return None;
    }
    let flags = raw[0];
    let fs = u64::from_le_bytes(raw[1..9].try_into().ok()?);
    let off = u64::from_le_bytes(raw[9..17].try_into().ok()?);
    let data = Bytes::from(raw).slice(17..);
    Some(CachedSegment {
        data,
        file_size: if flags & 1 != 0 { Some(fs) } else { None },
        offset: if flags & 2 != 0 { Some(off) } else { None },
    })
}

/// Tracks active callers awaiting an in-flight fetch. Only signals cancellation
/// when the last waiter drops.
struct WaiterGuard {
    entry: Arc<InflightEntry>,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        if self.entry.waiters.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.entry.cancel.cancel();
        }
    }
}
