//! Disk cache of finished converted HLS segments.
//!
//! Keyed by a hash of the stable source identity plus the output profile, so a new
//! job for the same source and profile can serve segments converted earlier, even
//! after the previous job was destroyed. Raw URLs are never written to disk or logs.

use crate::util::{hex, log};
use sha1::{Digest, Sha1};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime},
};
use tokio::sync::Mutex;

pub const CACHE_DIR_NAME: &str = ".segcache";
const INDEX_NAME: &str = "index.tsv";

#[derive(Default)]
struct Entry {
    size: u64,
    crc: u32,
    /// Unix seconds of the last read or write (TTL).
    used: u64,
    /// Monotonic access order (LRU), finer than seconds.
    lru: u64,
}

#[derive(Default)]
struct Index {
    map: HashMap<String, Entry>,
    bytes: u64,
}

/// Cache index whose size is mirrored into atomics whenever a guard is released.
struct IndexStore {
    mutex: Mutex<Index>,
    entries: AtomicU64,
    bytes: AtomicU64,
}

struct IndexGuard<'a> {
    store: &'a IndexStore,
    guard: tokio::sync::MutexGuard<'a, Index>,
}

impl IndexStore {
    fn new(idx: Index) -> Self {
        Self {
            entries: AtomicU64::new(idx.map.len() as u64),
            bytes: AtomicU64::new(idx.bytes),
            mutex: Mutex::new(idx),
        }
    }

    async fn lock(&self) -> IndexGuard<'_> {
        IndexGuard {
            store: self,
            guard: self.mutex.lock().await,
        }
    }

    #[cfg(test)]
    pub(super) async fn hold(&self) -> tokio::sync::MutexGuard<'_, Index> {
        self.mutex.lock().await
    }
}

impl std::ops::Deref for IndexGuard<'_> {
    type Target = Index;
    fn deref(&self) -> &Index {
        &self.guard
    }
}

impl std::ops::DerefMut for IndexGuard<'_> {
    fn deref_mut(&mut self) -> &mut Index {
        &mut self.guard
    }
}

impl Drop for IndexGuard<'_> {
    fn drop(&mut self) {
        self.store
            .entries
            .store(self.guard.map.len() as u64, Ordering::Relaxed);
        self.store.bytes.store(self.guard.bytes, Ordering::Relaxed);
    }
}

pub struct SegCache {
    root: PathBuf,
    max_bytes: u64,
    ttl: Duration,
    index: IndexStore,
    write_lock: Mutex<()>,
    pub hits: AtomicU64,
    pub misses: AtomicU64,
    pub bytes_served: AtomicU64,
    pub stored: AtomicU64,
    pub evicted: AtomicU64,
    tick: AtomicU64,
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub fn crc32(data: &[u8]) -> u32 {
    let mut c = flate2::Crc::new();
    c.update(data);
    c.sum()
}

/// Parse a byte size: plain bytes or with K/M/G (optionally followed by iB/B).
pub fn parse_size(s: &str) -> Option<u64> {
    let t = s.trim().to_ascii_lowercase();
    let t = t.trim_end_matches("ib").trim_end_matches('b');
    let (num, mult) = match t.chars().last()? {
        'k' => (&t[..t.len() - 1], 1024u64),
        'm' => (&t[..t.len() - 1], 1024 * 1024),
        'g' => (&t[..t.len() - 1], 1024 * 1024 * 1024),
        _ => (t, 1),
    };
    let v: f64 = num.trim().parse().ok()?;
    if !v.is_finite() || v < 0.0 {
        return None;
    }
    Some((v * mult as f64) as u64)
}

/// Parse a duration: plain seconds or with s/m/h/d suffix.
pub fn parse_duration(s: &str) -> Option<Duration> {
    let t = s.trim().to_ascii_lowercase();
    let (num, mult) = match t.chars().last()? {
        's' => (&t[..t.len() - 1], 1u64),
        'm' => (&t[..t.len() - 1], 60),
        'h' => (&t[..t.len() - 1], 3600),
        'd' => (&t[..t.len() - 1], 86400),
        _ => (t.as_str(), 1),
    };
    let v: u64 = num.trim().parse().ok()?;
    Some(Duration::from_secs(v.saturating_mul(mult)))
}

fn sha1_hex(s: &str) -> String {
    let mut h = Sha1::new();
    h.update(s.as_bytes());
    hex(&h.finalize())
}

fn is_volatile_param(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    n.starts_with("x-amz-")
        || n.starts_with("x-goog-")
        || matches!(
            n.as_str(),
            "token"
                | "sig"
                | "signature"
                | "expires"
                | "expiry"
                | "exp"
                | "policy"
                | "key-pair-id"
                | "hdnts"
                | "hdnea"
                | "auth"
                | "auth_token"
                | "se"
                | "sp"
                | "sv"
                | "sr"
                | "skoid"
                | "sktid"
                | "skt"
                | "ske"
                | "sks"
                | "skv"
        )
}

/// Stable identity of a source URL. Local torrent URLs (`/<infohash>/<idx>[/name]`)
/// reduce to infohash + file index. Other URLs keep scheme, host and path, and drop
/// known signature/expiry query parameters (remaining parameters are sorted).
pub fn source_identity(url: &str) -> String {
    let Ok(u) = url::Url::parse(url) else {
        return format!("raw:{}", url);
    };
    let segs: Vec<&str> = u
        .path_segments()
        .map(|s| s.filter(|p| !p.is_empty()).collect())
        .unwrap_or_default();
    if segs.len() >= 2
        && segs.len() <= 3
        && segs[0].len() == 40
        && segs[0].bytes().all(|b| b.is_ascii_hexdigit())
        && segs[1].parse::<usize>().is_ok()
    {
        return format!(
            "torrent:{}:{}",
            segs[0].to_ascii_lowercase(),
            segs[1].parse::<usize>().unwrap_or(0)
        );
    }
    let mut kept: Vec<(String, String)> = u
        .query_pairs()
        .filter(|(k, _)| !is_volatile_param(k))
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    kept.sort();
    let q: Vec<String> = kept.iter().map(|(k, v)| format!("{}={}", k, v)).collect();
    format!(
        "url:{}://{}:{}{}?{}",
        u.scheme(),
        u.host_str().unwrap_or(""),
        u.port_or_known_default().unwrap_or(0),
        u.path(),
        q.join("&")
    )
}

/// Hash of source identity, validators and output profile. Safe to use as a directory name.
pub fn cache_key(identity: &str, validators: &str, profile: &str) -> String {
    sha1_hex(&format!("{}\n{}\n{}", identity, validators, profile))
}

fn valid_key(k: &str) -> bool {
    k.len() == 40 && k.bytes().all(|b| b.is_ascii_hexdigit())
}

fn entry_name(key: &str, seg: usize) -> String {
    format!("{}_{}", key, seg)
}

impl SegCache {
    /// `max_bytes == 0` disables the cache.
    pub fn open(cache_root: &Path, max_bytes: u64, ttl: Duration) -> Self {
        let root = cache_root.join(CACHE_DIR_NAME);
        let mut idx = Index::default();
        if max_bytes > 0 {
            let _ = std::fs::create_dir_all(&root);
            // Recorded checksums and access times, if the previous run saved them.
            let mut saved: HashMap<String, (u64, u32, u64)> = HashMap::new();
            if let Ok(txt) = std::fs::read_to_string(root.join(INDEX_NAME)) {
                for line in txt.lines() {
                    let f: Vec<&str> = line.split('\t').collect();
                    if f.len() == 4 {
                        if let (Ok(sz), Ok(crc), Ok(used)) =
                            (f[1].parse(), f[2].parse(), f[3].parse())
                        {
                            saved.insert(f[0].to_string(), (sz, crc, used));
                        }
                    }
                }
            }
            if let Ok(rd) = std::fs::read_dir(&root) {
                for e in rd.flatten() {
                    let name = e.file_name().to_string_lossy().to_string();
                    if name.ends_with(".tmp") {
                        let _ = std::fs::remove_file(e.path());
                        continue;
                    }
                    let Some((k, s)) = name.strip_suffix(".ts").and_then(|n| n.split_once('_'))
                    else {
                        continue;
                    };
                    if !valid_key(k) || s.parse::<usize>().is_err() {
                        continue;
                    }
                    let Ok(data) = std::fs::read(e.path()) else {
                        continue;
                    };
                    let crc = crc32(&data);
                    let mtime = e
                        .metadata()
                        .ok()
                        .and_then(|m| m.modified().ok())
                        .and_then(|m| m.duration_since(SystemTime::UNIX_EPOCH).ok())
                        .map(|d| d.as_secs())
                        .unwrap_or(0);
                    let saved_entry = saved
                        .get(name.strip_suffix(".ts").unwrap_or(&name))
                        .or_else(|| saved.get(&name));
                    let used = match saved_entry {
                        Some((sz, c, used)) if *sz == data.len() as u64 && *c == crc => *used,
                        Some((sz, c, _)) if *sz != data.len() as u64 || *c != crc => {
                            let _ = std::fs::remove_file(e.path());
                            continue;
                        }
                        _ => mtime,
                    };
                    idx.bytes += data.len() as u64;
                    idx.map.insert(
                        name.trim_end_matches(".ts").to_string(),
                        Entry {
                            size: data.len() as u64,
                            crc,
                            used,
                            lru: used,
                        },
                    );
                }
            }
            log(&format!(
                "segment cache: {} entries, {} MiB, cap {} MiB, ttl {}s",
                idx.map.len(),
                idx.bytes / (1024 * 1024),
                max_bytes / (1024 * 1024),
                ttl.as_secs()
            ));
        }
        // Normalize LRU order after restart so new entries are always newer.
        let mut ordered: Vec<(u64, String)> =
            idx.map.iter().map(|(k, e)| (e.used, k.clone())).collect();
        ordered.sort();
        let mut n = 0u64;
        for (_, k) in ordered {
            if let Some(e) = idx.map.get_mut(&k) {
                e.lru = n;
                n += 1;
            }
        }
        Self {
            root,
            max_bytes,
            ttl,
            index: IndexStore::new(idx),
            write_lock: Mutex::new(()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            bytes_served: AtomicU64::new(0),
            stored: AtomicU64::new(0),
            evicted: AtomicU64::new(0),
            tick: AtomicU64::new(n),
        }
    }

    pub fn enabled(&self) -> bool {
        self.max_bytes > 0
    }

    fn path(&self, key: &str, seg: usize) -> PathBuf {
        self.root.join(format!("{}.ts", entry_name(key, seg)))
    }

    /// True if a valid cached segment exists (no hit/miss counting).
    pub async fn contains(&self, key: &str, seg: usize) -> bool {
        if !self.enabled() {
            return false;
        }
        let name = entry_name(key, seg);
        let idx = self.index.lock().await;
        match idx.map.get(&name) {
            Some(e) => {
                self.ttl.is_zero() || now_secs().saturating_sub(e.used) <= self.ttl.as_secs()
            }
            None => false,
        }
    }

    /// Read a cached segment, verifying size and checksum. Counts a hit or a miss.
    pub async fn get(&self, key: &str, seg: usize) -> Option<Vec<u8>> {
        if !self.enabled() {
            return None;
        }
        let name = entry_name(key, seg);
        let expected = {
            let mut idx = self.index.lock().await;
            match idx.map.get_mut(&name) {
                Some(e)
                    if self.ttl.is_zero()
                        || now_secs().saturating_sub(e.used) <= self.ttl.as_secs() =>
                {
                    e.used = now_secs();
                    e.lru = self.tick.fetch_add(1, Ordering::Relaxed);
                    Some((e.size, e.crc))
                }
                Some(_) => {
                    let e = idx.map.remove(&name).unwrap();
                    idx.bytes = idx.bytes.saturating_sub(e.size);
                    let _ = tokio::fs::remove_file(self.path(key, seg)).await;
                    None
                }
                None => None,
            }
        };
        let Some((size, crc)) = expected else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        match tokio::fs::read(self.path(key, seg)).await {
            Ok(d) if d.len() as u64 == size && crc32(&d) == crc => {
                self.hits.fetch_add(1, Ordering::Relaxed);
                self.bytes_served
                    .fetch_add(d.len() as u64, Ordering::Relaxed);
                Some(d)
            }
            _ => {
                let mut idx = self.index.lock().await;
                if idx
                    .map
                    .get(&name)
                    .map(|e| e.size == size && e.crc == crc)
                    .unwrap_or(false)
                {
                    if let Some(e) = idx.map.remove(&name) {
                        idx.bytes = idx.bytes.saturating_sub(e.size);
                    }
                    let _ = tokio::fs::remove_file(self.path(key, seg)).await;
                }
                self.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    /// Store a finished segment atomically (temp file + rename). Existing valid entries are kept.
    pub async fn put(&self, key: &str, seg: usize, data: &[u8]) {
        if !self.enabled() || data.is_empty() || !valid_key(key) {
            return;
        }
        if data.len() as u64 > self.max_bytes {
            return;
        }
        let _w = self.write_lock.lock().await;
        let name = entry_name(key, seg);
        {
            let mut idx = self.index.lock().await;
            if let Some(e) = idx.map.get(&name) {
                let expired =
                    !self.ttl.is_zero() && now_secs().saturating_sub(e.used) > self.ttl.as_secs();
                if !expired {
                    return;
                }
                if let Some(e) = idx.map.remove(&name) {
                    idx.bytes = idx.bytes.saturating_sub(e.size);
                }
                let _ = tokio::fs::remove_file(self.path(key, seg)).await;
            }
        }
        let tmp = self
            .root
            .join(format!("{}.{}.tmp", name, crate::random_token()));
        if tokio::fs::write(&tmp, data).await.is_err() {
            let _ = tokio::fs::remove_file(&tmp).await;
            return;
        }
        let crc = crc32(data);
        let mut idx = self.index.lock().await;
        if tokio::fs::rename(&tmp, self.path(key, seg)).await.is_err() {
            let _ = tokio::fs::remove_file(&tmp).await;
            return;
        }
        idx.bytes += data.len() as u64;
        idx.map.insert(
            name,
            Entry {
                size: data.len() as u64,
                crc,
                used: now_secs(),
                lru: self.tick.fetch_add(1, Ordering::Relaxed),
            },
        );
        self.stored.fetch_add(1, Ordering::Relaxed);
        drop(idx);
        self.evict_to_limit().await;
    }

    async fn evict_to_limit(&self) {
        let mut idx = self.index.lock().await;
        while idx.bytes > self.max_bytes {
            let Some(oldest) = idx
                .map
                .iter()
                .min_by_key(|(_, e)| e.lru)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            if let Some(e) = idx.map.remove(&oldest) {
                idx.bytes = idx.bytes.saturating_sub(e.size);
            }
            let _ = tokio::fs::remove_file(self.root.join(format!("{}.ts", oldest))).await;
            self.evicted.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Drop expired entries, enforce the size cap, and save the index.
    pub async fn sweep(&self) {
        if !self.enabled() {
            return;
        }
        if !self.ttl.is_zero() {
            let now = now_secs();
            let mut idx = self.index.lock().await;
            let stale: Vec<String> = idx
                .map
                .iter()
                .filter(|(_, e)| now.saturating_sub(e.used) > self.ttl.as_secs())
                .map(|(k, _)| k.clone())
                .collect();
            for k in stale {
                if let Some(e) = idx.map.remove(&k) {
                    idx.bytes = idx.bytes.saturating_sub(e.size);
                }
                let _ = tokio::fs::remove_file(self.root.join(format!("{}.ts", k))).await;
                self.evicted.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.evict_to_limit().await;
        self.save_index().await;
    }

    pub async fn save_index(&self) {
        if !self.enabled() {
            return;
        }
        let txt = {
            let idx = self.index.lock().await;
            let mut s = String::new();
            for (k, e) in idx.map.iter() {
                s.push_str(&format!("{}\t{}\t{}\t{}\n", k, e.size, e.crc, e.used));
            }
            s
        };
        let tmp = self.root.join("index.tsv.tmp");
        if tokio::fs::write(&tmp, txt).await.is_ok() {
            let _ = tokio::fs::rename(&tmp, self.root.join(INDEX_NAME)).await;
        }
    }

    pub(crate) fn try_size(&self) -> Option<(u64, u64)> {
        let idx = match self.index.mutex.try_lock() {
            Ok(idx) => return Some((idx.map.len() as u64, idx.bytes)),
            Err(_) => (
                self.index.entries.load(Ordering::Relaxed),
                self.index.bytes.load(Ordering::Relaxed),
            ),
        };
        Some(idx)
    }

    #[cfg(test)]
    pub(crate) async fn hold_for_test(&self) -> impl Sized + '_ {
        self.index.hold().await
    }

    pub async fn stats_json(&self) -> serde_json::Value {
        let (entries, bytes) = {
            let idx = self.index.lock().await;
            (idx.map.len() as u64, idx.bytes)
        };
        self.stats_values(entries, bytes)
    }

    pub(crate) fn stats_values(&self, entries: u64, bytes: u64) -> serde_json::Value {
        let hits = self.hits.load(Ordering::Relaxed);
        let misses = self.misses.load(Ordering::Relaxed);
        serde_json::json!({
            "enabled": self.enabled(),
            "hits": hits,
            "misses": misses,
            "hitRate": if hits + misses > 0 { hits as f64 / (hits + misses) as f64 } else { 0.0 },
            "bytesServed": self.bytes_served.load(Ordering::Relaxed),
            "segmentsStored": self.stored.load(Ordering::Relaxed),
            "evictions": self.evicted.load(Ordering::Relaxed),
            "entries": entries,
            "bytes": bytes,
            "maxBytes": self.max_bytes,
            "ttlSec": self.ttl.as_secs(),
        })
    }

    #[cfg(test)]
    pub async fn set_used_for_test(&self, key: &str, seg: usize, used: u64) {
        let mut idx = self.index.lock().await;
        if let Some(e) = idx.map.get_mut(&entry_name(key, seg)) {
            e.used = used;
        }
    }

    #[cfg(test)]
    pub async fn remove_for_test(&self, key: &str, seg: usize) {
        let mut idx = self.index.lock().await;
        if let Some(e) = idx.map.remove(&entry_name(key, seg)) {
            idx.bytes = idx.bytes.saturating_sub(e.size);
        }
        let _ = tokio::fs::remove_file(self.path(key, seg)).await;
    }

    #[cfg(test)]
    pub async fn len_for_test(&self) -> usize {
        self.index.lock().await.map.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmpdir() -> PathBuf {
        let d = std::env::temp_dir().join(format!("segcache-test-{}", crate::random_token()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn key_stability() {
        let a = source_identity("https://cdn.example.com/file.mkv?token=abc&expires=1&q=2");
        let b = source_identity("https://cdn.example.com/file.mkv?q=2&token=zzz&expires=99");
        assert_eq!(a, b);
        let c = source_identity("https://cdn.example.com/file.mkv?q=3");
        assert_ne!(a, c);
        let t1 = source_identity(
            "http://127.0.0.1:11470/dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c/1/movie.mp4",
        );
        let t2 =
            source_identity("http://media.local:8080/DD8255ECDC7CA55FB0BBF81323D87062DB1F6D1C/1");
        assert_eq!(t1, t2);
        assert!(t1.starts_with("torrent:"));
        let k1 = cache_key(&a, "len=10", "libx264");
        assert_eq!(k1, cache_key(&b, "len=10", "libx264"));
        assert_ne!(k1, cache_key(&a, "len=11", "libx264"));
        assert_ne!(k1, cache_key(&a, "len=10", "h264_vaapi"));
        assert!(!k1.contains("example"));
        assert_eq!(parse_size("5G"), Some(5 * 1024 * 1024 * 1024));
        assert_eq!(parse_size("0"), Some(0));
        assert_eq!(parse_duration("24h"), Some(Duration::from_secs(86400)));
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
    }

    #[tokio::test]
    async fn eviction_lru_by_size() {
        let d = tmpdir();
        let c = SegCache::open(&d, 3500, Duration::from_secs(3600));
        let k = cache_key("s", "", "p");
        for i in 0..3 {
            c.put(&k, i, &vec![i as u8; 1000]).await;
        }
        // touch seg0 so seg1 is the LRU
        assert!(c.get(&k, 0).await.is_some());
        c.put(&k, 3, &vec![3u8; 1000]).await;
        assert!(c.contains(&k, 0).await);
        assert!(!c.contains(&k, 1).await);
        assert!(c.contains(&k, 2).await);
        assert!(c.contains(&k, 3).await);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[tokio::test]
    async fn ttl_expiry_and_restart() {
        let d = tmpdir();
        let k = cache_key("s", "", "p");
        {
            let c = SegCache::open(&d, 1 << 20, Duration::from_secs(60));
            c.put(&k, 0, b"aaaa").await;
            c.put(&k, 1, b"bbbb").await;
            c.save_index().await;
        }
        // survives restart
        let c = SegCache::open(&d, 1 << 20, Duration::from_secs(60));
        assert_eq!(c.len_for_test().await, 2);
        assert_eq!(c.get(&k, 0).await.as_deref(), Some(&b"aaaa"[..]));
        c.set_used_for_test(&k, 1, now_secs() - 120).await;
        c.sweep().await;
        assert!(!c.contains(&k, 1).await);
        assert!(c.contains(&k, 0).await);
        // corruption is detected on read
        std::fs::write(d.join(CACHE_DIR_NAME).join(format!("{}_0.ts", k)), b"zzzz").unwrap();
        assert!(c.get(&k, 0).await.is_none());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[tokio::test]
    async fn disabled_when_zero() {
        let d = tmpdir();
        let c = SegCache::open(&d, 0, Duration::from_secs(60));
        let k = cache_key("s", "", "p");
        c.put(&k, 0, b"x").await;
        assert!(c.get(&k, 0).await.is_none());
        let _ = std::fs::remove_dir_all(&d);
    }
}
