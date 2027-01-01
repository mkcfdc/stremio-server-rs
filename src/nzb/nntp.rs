//! Pooled async NNTP / NNTPS (TLS) client for on-demand Usenet segment streaming
//! with per-provider priority lanes, bounded drain on cancel, LIFO reuse, circuit
//! breaker for transport failures, and per-release provider affinity.

use super::cache::{CachedSegment, CancelToken, CANCELLED_ERR};
use super::parser::decode_yenc_part;
use super::stats::{ConnTracker, FetchedBytes, NntpStats, NntpSummary, ProviderSummary};
use super::NntpServerCfg;
use crate::Shared;
use axum::body::Bytes;
use rustls::{ClientConfig, RootCertStore};
use std::cmp::Ordering as CmpOrdering;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{oneshot, Mutex};
use tokio_rustls::TlsConnector;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(12);
const IO_TIMEOUT: Duration = Duration::from_secs(20);
const IDLE_TTL: Duration = Duration::from_secs(60);

/// Maximum remaining bytes to drain on a cancelled in-flight BODY so the
/// article can be cached and the NNTP connection returned cleanly to the pool.
const DRAIN_MAX_BYTES: u64 = 1024 * 1024; // 1 MiB
const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Maximum unread STAT responses to drain when a pipelined /nzb/check stops early.
const STAT_DRAIN_MAX_REPLIES: usize = 16;
const STAT_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

/// Circuit breaker threshold for consecutive transport/connection failures (never 430).
const CIRCUIT_FAILURE_THRESHOLD: u32 = 3;
const CIRCUIT_BASE_BACKOFF_SECS: u64 = 15;
const CIRCUIT_MAX_BACKOFF_SECS: u64 = 60;

/// Request priority lane within each provider's connection pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Priority {
    /// Direct player demand read (highest priority).
    Demand,
    /// Read-ahead for an active stream; smaller `distance` (segments ahead) goes first.
    Readahead(usize),
    /// Background work: /nzb/check and /nzb/prewarm (lowest priority, with guaranteed share).
    Background,
}

impl Priority {
    fn is_background(self) -> bool {
        matches!(self, Priority::Background)
    }
}

struct Waiter {
    tx: oneshot::Sender<PriorityPermit>,
}

struct ReadaheadWaiter {
    distance: usize,
    seq: u64,
    tx: oneshot::Sender<PriorityPermit>,
}

impl PartialEq for ReadaheadWaiter {
    fn eq(&self, other: &Self) -> bool {
        self.distance == other.distance && self.seq == other.seq
    }
}
impl Eq for ReadaheadWaiter {}

impl PartialOrd for ReadaheadWaiter {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for ReadaheadWaiter {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        // BinaryHeap is a max-heap; reverse so smallest distance (then earliest seq) pops first.
        other
            .distance
            .cmp(&self.distance)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

struct SchedState {
    in_use: usize,
    bg_in_use: usize,
    seq: u64,
    demand: VecDeque<Waiter>,
    readahead: BinaryHeap<ReadaheadWaiter>,
    background: VecDeque<Waiter>,
}

/// Per-provider priority connection scheduler replacing a FIFO semaphore.
/// Serves Demand -> nearest Readahead -> Background, while reserving a small
/// guaranteed share for Background whenever background work is queued so it cannot starve.
pub(super) struct PriorityScheduler {
    max_conns: usize,
    bg_guaranteed: usize,
    state: StdMutex<SchedState>,
}

pub(super) struct PriorityPermit {
    sched: Arc<PriorityScheduler>,
    is_bg: bool,
    released: bool,
}

impl Drop for PriorityPermit {
    fn drop(&mut self) {
        if !self.released {
            self.released = true;
            self.sched.release(self.is_bg);
        }
    }
}

impl PriorityScheduler {
    pub(super) fn new(max_conns: usize) -> Arc<Self> {
        let max_conns = max_conns.clamp(1, 32);
        let bg_guaranteed = if max_conns >= 2 {
            (max_conns / 16).clamp(1, 2)
        } else {
            0
        };
        Arc::new(Self {
            max_conns,
            bg_guaranteed,
            state: StdMutex::new(SchedState {
                in_use: 0,
                bg_in_use: 0,
                seq: 0,
                demand: VecDeque::new(),
                readahead: BinaryHeap::new(),
                background: VecDeque::new(),
            }),
        })
    }

    pub(super) fn available_permits(&self) -> usize {
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        self.max_conns.saturating_sub(s.in_use)
    }

    pub(super) async fn acquire(
        self: &Arc<Self>,
        priority: Priority,
        cancel: Option<&Arc<CancelToken>>,
    ) -> Result<PriorityPermit, String> {
        if cancel.is_some_and(|c| c.is_cancelled()) {
            return Err(CANCELLED_ERR.into());
        }
        let rx = {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if s.in_use < self.max_conns {
                s.in_use += 1;
                if priority.is_background() {
                    s.bg_in_use += 1;
                }
                return Ok(PriorityPermit {
                    sched: self.clone(),
                    is_bg: priority.is_background(),
                    released: false,
                });
            }
            let (tx, rx) = oneshot::channel();
            match priority {
                Priority::Demand => s.demand.push_back(Waiter { tx }),
                Priority::Readahead(distance) => {
                    s.seq = s.seq.wrapping_add(1);
                    let seq = s.seq;
                    s.readahead.push(ReadaheadWaiter { distance, seq, tx });
                }
                Priority::Background => s.background.push_back(Waiter { tx }),
            }
            rx
        };

        if let Some(c) = cancel {
            tokio::select! {
                biased;
                _ = c.cancelled() => Err(CANCELLED_ERR.into()),
                res = rx => res.map_err(|_| "nntp pool closed".to_string()),
            }
        } else {
            rx.await.map_err(|_| "nntp pool closed".to_string())
        }
    }

    fn release(self: &Arc<Self>, was_bg: bool) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        s.in_use = s.in_use.saturating_sub(1);
        if was_bg {
            s.bg_in_use = s.bg_in_use.saturating_sub(1);
        }

        // Helper to pop the next live waiter from a queue and hand it a permit.
        let try_bg = |s: &mut SchedState, sched: &Arc<PriorityScheduler>| -> bool {
            while let Some(w) = s.background.pop_front() {
                let permit = PriorityPermit {
                    sched: sched.clone(),
                    is_bg: true,
                    released: false,
                };
                match w.tx.send(permit) {
                    Ok(()) => {
                        s.in_use += 1;
                        s.bg_in_use += 1;
                        return true;
                    }
                    Err(mut p) => {
                        // Waiter already dropped; mark released so Drop doesn't re-enter release().
                        p.released = true;
                    }
                }
            }
            false
        };

        let try_demand = |s: &mut SchedState, sched: &Arc<PriorityScheduler>| -> bool {
            while let Some(w) = s.demand.pop_front() {
                let permit = PriorityPermit {
                    sched: sched.clone(),
                    is_bg: false,
                    released: false,
                };
                match w.tx.send(permit) {
                    Ok(()) => {
                        s.in_use += 1;
                        return true;
                    }
                    Err(mut p) => {
                        p.released = true;
                    }
                }
            }
            false
        };

        let try_readahead = |s: &mut SchedState, sched: &Arc<PriorityScheduler>| -> bool {
            while let Some(w) = s.readahead.pop() {
                let permit = PriorityPermit {
                    sched: sched.clone(),
                    is_bg: false,
                    released: false,
                };
                match w.tx.send(permit) {
                    Ok(()) => {
                        s.in_use += 1;
                        return true;
                    }
                    Err(mut p) => {
                        p.released = true;
                    }
                }
            }
            false
        };

        // 1. Honor guaranteed background share when background is waiting and below share.
        if s.bg_in_use < self.bg_guaranteed && !s.background.is_empty() && try_bg(&mut s, self) {
            return;
        }
        // 2. Demand reads strictly beat read-ahead and extra background.
        if try_demand(&mut s, self) {
            return;
        }
        // 3. Nearest read-ahead next.
        if try_readahead(&mut s, self) {
            return;
        }
        // 4. Remaining background work uses spare capacity.
        let _ = try_bg(&mut s, self);
    }
}

#[derive(Default)]
struct CircuitState {
    consecutive_failures: u32,
    open_until: Option<Instant>,
}

/// Per-provider circuit breaker that trips only on connection/transport failures
/// and timeouts — never on NNTP 430 (missing article).
struct CircuitBreaker {
    state: StdMutex<CircuitState>,
}

impl CircuitBreaker {
    fn new() -> Self {
        Self {
            state: StdMutex::new(CircuitState::default()),
        }
    }

    fn is_open(&self) -> bool {
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        s.open_until.is_some_and(|t| t > Instant::now())
    }

    fn record_success(&self) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        s.consecutive_failures = 0;
        s.open_until = None;
    }

    fn record_transport_failure(&self) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        s.consecutive_failures = s.consecutive_failures.saturating_add(1);
        if s.consecutive_failures >= CIRCUIT_FAILURE_THRESHOLD {
            let shift = (s.consecutive_failures - CIRCUIT_FAILURE_THRESHOLD).min(2);
            let secs = (CIRCUIT_BASE_BACKOFF_SECS << shift).min(CIRCUIT_MAX_BACKOFF_SECS);
            s.open_until = Some(Instant::now() + Duration::from_secs(secs));
        }
    }
}

fn shared_tls_connector() -> TlsConnector {
    static CONNECTOR: OnceLock<TlsConnector> = OnceLock::new();
    CONNECTOR
        .get_or_init(|| {
            let mut roots = RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            #[allow(deprecated)]
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let cfg = ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .expect("default TLS protocol versions")
                .with_root_certificates(roots)
                .with_no_client_auth();
            TlsConnector::from(Arc::new(cfg))
        })
        .clone()
}

trait AsyncRw: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncRw for T {}

struct PooledConn {
    reader: BufReader<Box<dyn AsyncRw>>,
    last_used: Instant,
    tracker: Option<ConnTracker>,
}

impl PooledConn {
    fn set_idle(&mut self, idle: bool) {
        if let Some(t) = self.tracker.as_mut() {
            t.set_idle(idle);
        }
    }
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct PoolKey {
    host: String,
    port: u16,
    user: String,
    tls: bool,
}

struct ServerPool {
    sched: Arc<PriorityScheduler>,
    idle: Mutex<VecDeque<PooledConn>>,
    stats: Arc<NntpStats>,
    circuit: CircuitBreaker,
}

pub struct NntpPool {
    pools: Mutex<HashMap<PoolKey, Arc<ServerPool>>>,
    provider_stats: StdMutex<HashMap<(String, u16), Arc<NntpStats>>>,
    pub(crate) stats: Arc<NntpStats>,
}

#[derive(Debug)]
enum BodyErr {
    /// Article missing (430); the connection is still usable and provider is healthy.
    NotFound(String),
    /// Transport/protocol error; drop the connection and count toward circuit breaker.
    Broken(String),
    /// Aborted due to caller cancellation when remaining bytes exceeded the drain budget.
    Cancelled,
}

impl NntpPool {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            pools: Mutex::new(HashMap::new()),
            provider_stats: StdMutex::new(HashMap::new()),
            stats: Arc::new(NntpStats::default()),
        })
    }

    pub(crate) fn monitor_summary(&self) -> NntpSummary {
        self.stats.summary()
    }

    pub(crate) fn provider_summaries(&self) -> Vec<ProviderSummary> {
        let map = self
            .provider_stats
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<ProviderSummary> = map
            .iter()
            .map(|((host, port), s)| ProviderSummary {
                host: host.clone(),
                port: *port,
                summary: s.summary(),
            })
            .collect();
        out.sort_by(|a, b| a.host.cmp(&b.host).then_with(|| a.port.cmp(&b.port)));
        out
    }

    fn provider_stats_for(&self, host: &str, port: u16) -> Arc<NntpStats> {
        let mut map = self
            .provider_stats
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.entry((host.to_string(), port))
            .or_insert_with(|| Arc::new(NntpStats::default()))
            .clone()
    }

    async fn server_pool(&self, srv: &NntpServerCfg) -> Arc<ServerPool> {
        let key = PoolKey {
            host: srv.host.clone(),
            port: srv.port,
            user: srv.user.clone(),
            tls: srv.tls,
        };
        let mut map = self.pools.lock().await;
        map.entry(key)
            .or_insert_with(|| {
                let pstats = self.provider_stats_for(&srv.host, srv.port);
                Arc::new(ServerPool {
                    sched: PriorityScheduler::new(srv.max_conns),
                    idle: Mutex::new(VecDeque::new()),
                    stats: pstats,
                    circuit: CircuitBreaker::new(),
                })
            })
            .clone()
    }

    pub(super) async fn is_circuit_open(&self, srv: &NntpServerCfg) -> bool {
        let sp = self.server_pool(srv).await;
        sp.circuit.is_open()
    }

    /// Prewarming only starts when at least half of the connection pool is free.
    pub(super) async fn has_spare_capacity(&self, srv: &NntpServerCfg) -> bool {
        let sp = self.server_pool(srv).await;
        let total = srv.max_conns.clamp(1, 32);
        let free = sp.sched.available_permits();
        free > 0 && free * 2 >= total
    }

    /// LIFO pop: reuse the most recently used warm connection and prune expired ones.
    async fn pop_idle(sp: &ServerPool) -> Option<PooledConn> {
        let mut q = sp.idle.lock().await;
        while let Some(front) = q.front() {
            if front.last_used.elapsed() >= IDLE_TTL {
                q.pop_front();
            } else {
                break;
            }
        }
        while let Some(mut conn) = q.pop_back() {
            if conn.last_used.elapsed() < IDLE_TTL {
                conn.set_idle(false);
                return Some(conn);
            }
        }
        None
    }

    async fn push_idle(sp: &ServerPool, mut conn: PooledConn, max_conns: usize) {
        conn.last_used = Instant::now();
        let mut q = sp.idle.lock().await;
        if q.len() < max_conns.clamp(1, 32) {
            conn.set_idle(true);
            q.push_back(conn);
        }
    }

    pub async fn fetch_body(
        &self,
        srv: &NntpServerCfg,
        message_id: &str,
    ) -> Result<Vec<u8>, String> {
        self.fetch_body_with_opts(srv, message_id, Priority::Demand, None, None)
            .await
    }

    pub(super) async fn fetch_body_with_opts(
        &self,
        srv: &NntpServerCfg,
        message_id: &str,
        priority: Priority,
        expected_bytes: Option<u64>,
        cancel: Option<&Arc<CancelToken>>,
    ) -> Result<Vec<u8>, String> {
        if cancel.is_some_and(|c| c.is_cancelled()) {
            return Err(CANCELLED_ERR.into());
        }
        let sp = self.server_pool(srv).await;
        let _permit = sp.sched.acquire(priority, cancel).await?;
        if cancel.is_some_and(|c| c.is_cancelled()) {
            return Err(CANCELLED_ERR.into());
        }

        // Try a reused idle connection first (LIFO); if it fails with a transport error,
        // transparently retry once on a fresh connection.
        if let Some(mut conn) = Self::pop_idle(&sp).await {
            match send_body(
                &mut conn.reader,
                message_id,
                Some(&self.stats),
                Some(&sp.stats),
                expected_bytes,
                cancel,
            )
            .await
            {
                Ok(raw) => {
                    sp.circuit.record_success();
                    Self::push_idle(&sp, conn, srv.max_conns).await;
                    return Ok(raw);
                }
                Err(BodyErr::NotFound(msg)) => {
                    sp.circuit.record_success();
                    Self::push_idle(&sp, conn, srv.max_conns).await;
                    return Err(msg);
                }
                Err(BodyErr::Cancelled) => {
                    return Err(CANCELLED_ERR.into());
                }
                Err(BodyErr::Broken(_)) => {
                    // Drop broken idle connection and fall through to open a fresh one.
                }
            }
        }

        if cancel.is_some_and(|c| c.is_cancelled()) {
            return Err(CANCELLED_ERR.into());
        }

        let mut conn = match open_conn(srv).await {
            Ok(c) => c,
            Err(e) => {
                self.stats.connection_errors.fetch_add(1, Relaxed);
                sp.stats.connection_errors.fetch_add(1, Relaxed);
                sp.circuit.record_transport_failure();
                return Err(e);
            }
        };
        conn.tracker = Some(ConnTracker::new(self.stats.clone(), Some(sp.stats.clone())));
        match send_body(
            &mut conn.reader,
            message_id,
            Some(&self.stats),
            Some(&sp.stats),
            expected_bytes,
            cancel,
        )
        .await
        {
            Ok(raw) => {
                sp.circuit.record_success();
                Self::push_idle(&sp, conn, srv.max_conns).await;
                Ok(raw)
            }
            Err(BodyErr::NotFound(msg)) => {
                sp.circuit.record_success();
                Self::push_idle(&sp, conn, srv.max_conns).await;
                Err(msg)
            }
            Err(BodyErr::Cancelled) => Err(CANCELLED_ERR.into()),
            Err(BodyErr::Broken(msg)) => {
                sp.circuit.record_transport_failure();
                Err(msg)
            }
        }
    }

    /// Send several STAT commands together over one pooled connection.
    /// Responses arrive in command order (RFC 3977 pipelining).
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) async fn stat_pipeline<F>(&self, srv: &NntpServerCfg, ids: &[String], report: &mut F)
    where
        F: FnMut(usize, Result<bool, String>) + Send,
    {
        self.stat_pipeline_cancellable(srv, ids, None, report).await;
    }

    /// Send several STAT commands together over one pooled connection in the Background lane.
    /// If `stop` is set mid-pipeline and only a small number of replies remain, drains them
    /// within a short timeout so the connection returns cleanly to the pool.
    pub(super) async fn stat_pipeline_cancellable<F>(
        &self,
        srv: &NntpServerCfg,
        ids: &[String],
        stop: Option<&Arc<AtomicBool>>,
        report: &mut F,
    ) where
        F: FnMut(usize, Result<bool, String>) + Send,
    {
        if ids.is_empty() || stop.is_some_and(|s| s.load(Acquire)) {
            return;
        }
        let sp = self.server_pool(srv).await;
        let Ok(_permit) = sp.sched.acquire(Priority::Background, None).await else {
            for i in 0..ids.len() {
                report(i, Err("nntp pool closed".into()));
            }
            return;
        };
        if stop.is_some_and(|s| s.load(Acquire)) {
            return;
        }
        let mut done = 0usize;
        if let Some(mut conn) = Self::pop_idle(&sp).await {
            if send_stat_pipeline(&mut conn.reader, ids, &mut done, stop, report)
                .await
                .is_none()
            {
                sp.circuit.record_success();
                Self::push_idle(&sp, conn, srv.max_conns).await;
                return;
            }
            if stop.is_some_and(|s| s.load(Acquire)) {
                return;
            }
            // Retry unanswered commands on a fresh connection.
        }
        if stop.is_some_and(|s| s.load(Acquire)) {
            return;
        }
        let mut conn = match open_conn(srv).await {
            Ok(c) => c,
            Err(e) => {
                self.stats.connection_errors.fetch_add(1, Relaxed);
                sp.stats.connection_errors.fetch_add(1, Relaxed);
                sp.circuit.record_transport_failure();
                for i in done..ids.len() {
                    report(i, Err(e.clone()));
                }
                return;
            }
        };
        conn.tracker = Some(ConnTracker::new(self.stats.clone(), Some(sp.stats.clone())));
        match send_stat_pipeline(&mut conn.reader, ids, &mut done, stop, report).await {
            None => {
                sp.circuit.record_success();
                Self::push_idle(&sp, conn, srv.max_conns).await;
            }
            Some(e) => {
                if !stop.is_some_and(|s| s.load(Acquire)) {
                    sp.circuit.record_transport_failure();
                    for j in done..ids.len() {
                        report(j, Err(e.clone()));
                    }
                }
            }
        }
    }

    /// Check whether an article exists on `srv` using NNTP `STAT`.
    /// Returns `Ok(true)` on 223, `Ok(false)` on 430, or `Err` on transport/auth error.
    #[allow(dead_code)]
    pub async fn stat_article(
        &self,
        srv: &NntpServerCfg,
        message_id: &str,
    ) -> Result<bool, String> {
        let sp = self.server_pool(srv).await;
        let _permit = sp.sched.acquire(Priority::Background, None).await?;

        if let Some(mut conn) = Self::pop_idle(&sp).await {
            match send_stat(&mut conn.reader, message_id).await {
                Ok(present) => {
                    sp.circuit.record_success();
                    Self::push_idle(&sp, conn, srv.max_conns).await;
                    return Ok(present);
                }
                Err(_) => {
                    // Drop broken idle connection and open a fresh one.
                }
            }
        }

        let mut conn = match open_conn(srv).await {
            Ok(c) => c,
            Err(e) => {
                self.stats.connection_errors.fetch_add(1, Relaxed);
                sp.stats.connection_errors.fetch_add(1, Relaxed);
                sp.circuit.record_transport_failure();
                return Err(e);
            }
        };
        conn.tracker = Some(ConnTracker::new(self.stats.clone(), Some(sp.stats.clone())));
        match send_stat(&mut conn.reader, message_id).await {
            Ok(present) => {
                sp.circuit.record_success();
                Self::push_idle(&sp, conn, srv.max_conns).await;
                Ok(present)
            }
            Err(e) => {
                sp.circuit.record_transport_failure();
                Err(e)
            }
        }
    }

    #[cfg(test)]
    pub(super) async fn expire_idle_for_test(&self) {
        let pools: Vec<_> = self.pools.lock().await.values().cloned().collect();
        for sp in pools {
            for c in sp.idle.lock().await.iter_mut() {
                c.last_used = Instant::now() - IDLE_TTL - Duration::from_secs(1);
            }
        }
        self.evict_idle().await;
    }

    pub async fn evict_idle(&self) {
        let pools: Vec<Arc<ServerPool>> = {
            let map = self.pools.lock().await;
            map.values().cloned().collect()
        };
        for sp in pools {
            let mut q = sp.idle.lock().await;
            q.retain(|c| c.last_used.elapsed() < IDLE_TTL);
        }
    }
}

async fn read_line_with_timeout(
    reader: &mut BufReader<Box<dyn AsyncRw>>,
    line: &mut String,
    timeout: Duration,
) -> Result<usize, String> {
    line.clear();
    tokio::time::timeout(timeout, reader.read_line(line))
        .await
        .map_err(|_| "nntp read timeout".to_string())?
        .map_err(|e| format!("nntp read: {}", e))
}

async fn read_line_timeout(
    reader: &mut BufReader<Box<dyn AsyncRw>>,
    line: &mut String,
) -> Result<usize, String> {
    read_line_with_timeout(reader, line, IO_TIMEOUT).await
}

async fn write_all_timeout(
    reader: &mut BufReader<Box<dyn AsyncRw>>,
    bytes: &[u8],
) -> Result<(), String> {
    tokio::time::timeout(IO_TIMEOUT, reader.get_mut().write_all(bytes))
        .await
        .map_err(|_| "nntp write timeout".to_string())?
        .map_err(|e| format!("nntp write: {}", e))
}

async fn open_conn(srv: &NntpServerCfg) -> Result<PooledConn, String> {
    let addr = format!("{}:{}", srv.host, srv.port);
    let tcp = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&addr))
        .await
        .map_err(|_| "nntp connect timeout".to_string())?
        .map_err(|e| format!("nntp connect: {}", e))?;
    let _ = tcp.set_nodelay(true);

    let stream: Box<dyn AsyncRw> = if srv.tls {
        let connector = shared_tls_connector();
        let sni = rustls::pki_types::ServerName::try_from(srv.host.clone())
            .map_err(|_| "invalid nntp hostname".to_string())?;
        let tls = tokio::time::timeout(CONNECT_TIMEOUT, connector.connect(sni, tcp))
            .await
            .map_err(|_| "nntp tls timeout".to_string())?
            .map_err(|e| format!("nntp tls: {}", e))?;
        Box::new(tls)
    } else {
        Box::new(tcp)
    };

    let mut reader = BufReader::with_capacity(64 * 1024, stream);
    let mut line = String::new();
    read_line_timeout(&mut reader, &mut line).await?;
    if !line.starts_with("200") && !line.starts_with("201") {
        return Err("nntp bad greeting".into());
    }

    if !srv.user.is_empty() {
        let cmd = format!("AUTHINFO USER {}\r\n", srv.user);
        write_all_timeout(&mut reader, cmd.as_bytes()).await?;
        read_line_timeout(&mut reader, &mut line).await?;
        if line.starts_with("381") {
            let pcmd = format!("AUTHINFO PASS {}\r\n", srv.pass);
            write_all_timeout(&mut reader, pcmd.as_bytes()).await?;
            read_line_timeout(&mut reader, &mut line).await?;
            if !line.starts_with("281") {
                return Err("nntp auth failed".into());
            }
        } else if !line.starts_with("281") {
            return Err("nntp auth user rejected".into());
        }
    }

    Ok(PooledConn {
        reader,
        last_used: Instant::now(),
        tracker: None,
    })
}

async fn send_stat(
    reader: &mut BufReader<Box<dyn AsyncRw>>,
    message_id: &str,
) -> Result<bool, String> {
    let mid = if message_id.starts_with('<') {
        message_id.to_string()
    } else {
        format!("<{}>", message_id)
    };
    let cmd = format!("STAT {}\r\n", mid);
    write_all_timeout(reader, cmd.as_bytes()).await?;
    let mut line = String::new();
    let n = read_line_timeout(reader, &mut line).await?;
    if n == 0 {
        return Err("nntp connection closed".into());
    }
    if line.starts_with("223") {
        Ok(true)
    } else if line.starts_with("430") {
        Ok(false)
    } else {
        Err(format!("nntp unexpected stat reply ({})", line.trim()))
    }
}

async fn send_stat_pipeline<F>(
    reader: &mut BufReader<Box<dyn AsyncRw>>,
    ids: &[String],
    done: &mut usize,
    stop: Option<&Arc<AtomicBool>>,
    report: &mut F,
) -> Option<String>
where
    F: FnMut(usize, Result<bool, String>) + Send,
{
    let start = *done;
    let mut cmd = String::new();
    for id in &ids[start..] {
        if id.contains(['\r', '\n']) {
            return Some("invalid nntp message id".into());
        }
        cmd.push_str("STAT ");
        if id.starts_with('<') {
            cmd.push_str(id);
        } else {
            cmd.push('<');
            cmd.push_str(id);
            cmd.push('>');
        }
        cmd.push_str("\r\n");
    }
    if let Err(e) = write_all_timeout(reader, cmd.as_bytes()).await {
        return Some(e);
    }
    let mut line = String::new();
    for i in start..ids.len() {
        if stop.is_some_and(|s| s.load(Acquire)) {
            let remaining = ids.len() - i;
            if remaining > STAT_DRAIN_MAX_REPLIES {
                return Some("stat pipeline stopped".into());
            }
            // Drain the few remaining unread STAT replies quickly so this connection
            // can return cleanly to the pool.
            let deadline = Instant::now() + STAT_DRAIN_TIMEOUT;
            for _ in 0..remaining {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Some("stat drain timeout".into());
                }
                match read_line_with_timeout(reader, &mut line, left).await {
                    Ok(0) => return Some("nntp connection closed".into()),
                    Ok(_) if line.starts_with("223") || line.starts_with("430") => {}
                    Ok(_) => return Some("nntp unexpected stat reply".into()),
                    Err(e) => return Some(e),
                }
            }
            return None;
        }
        match read_line_timeout(reader, &mut line).await {
            Ok(0) => return Some("nntp connection closed".into()),
            Ok(_) => {
                if line.starts_with("223") {
                    report(i, Ok(true));
                } else if line.starts_with("430") {
                    report(i, Ok(false));
                } else {
                    return Some(format!("nntp unexpected stat reply ({})", line.trim()));
                }
                *done = i + 1;
            }
            Err(e) => return Some(e),
        }
    }
    None
}

async fn send_body(
    reader: &mut BufReader<Box<dyn AsyncRw>>,
    message_id: &str,
    stats: Option<&NntpStats>,
    provider: Option<&NntpStats>,
    expected_bytes: Option<u64>,
    cancel: Option<&Arc<CancelToken>>,
) -> Result<Vec<u8>, BodyErr> {
    let mut fetched = FetchedBytes {
        stats,
        provider,
        bytes: 0,
    };
    let result = send_body_inner(reader, message_id, &mut fetched, expected_bytes, cancel).await;
    match &result {
        Ok(_) => {
            if let Some(s) = stats {
                s.articles_fetched.fetch_add(1, Relaxed);
            }
            if let Some(p) = provider {
                p.articles_fetched.fetch_add(1, Relaxed);
            }
        }
        Err(BodyErr::NotFound(_)) => {
            if let Some(s) = stats {
                s.missing_articles.fetch_add(1, Relaxed);
            }
            if let Some(p) = provider {
                p.missing_articles.fetch_add(1, Relaxed);
            }
        }
        Err(BodyErr::Broken(_)) => {
            if let Some(s) = stats {
                s.other_article_errors.fetch_add(1, Relaxed);
            }
            if let Some(p) = provider {
                p.other_article_errors.fetch_add(1, Relaxed);
            }
        }
        Err(BodyErr::Cancelled) => {}
    }
    result
}

async fn send_body_inner(
    reader: &mut BufReader<Box<dyn AsyncRw>>,
    message_id: &str,
    fetched: &mut FetchedBytes<'_>,
    expected_bytes: Option<u64>,
    cancel: Option<&Arc<CancelToken>>,
) -> Result<Vec<u8>, BodyErr> {
    let mid = if message_id.starts_with('<') {
        message_id.to_string()
    } else {
        format!("<{}>", message_id)
    };
    let bcmd = format!("BODY {}\r\n", mid);
    write_all_timeout(reader, bcmd.as_bytes())
        .await
        .map_err(BodyErr::Broken)?;
    let mut line = String::new();
    let n = read_line_timeout(reader, &mut line)
        .await
        .map_err(BodyErr::Broken)?;
    if n == 0 {
        return Err(BodyErr::Broken("nntp connection closed".into()));
    }
    if line.starts_with("430") {
        return Err(BodyErr::NotFound(format!(
            "nntp article not found ({})",
            line.trim()
        )));
    }
    if !line.starts_with("222") {
        return Err(BodyErr::Broken(format!(
            "nntp unexpected reply ({})",
            line.trim()
        )));
    }

    let mut raw = Vec::with_capacity(512 * 1024);
    let mut buf = Vec::with_capacity(256);
    let mut drain_state: Option<(Instant, u64)> = None;
    loop {
        if let Some(c) = cancel {
            if c.is_cancelled() {
                if let Some((deadline, start_bytes)) = drain_state {
                    if fetched.bytes.saturating_sub(start_bytes) > DRAIN_MAX_BYTES
                        || Instant::now() >= deadline
                    {
                        return Err(BodyErr::Cancelled);
                    }
                } else {
                    // First observation of cancellation: if we know more than DRAIN_MAX_BYTES
                    // remains, close the connection immediately; otherwise let the article
                    // finish within the bounded drain budget.
                    if let Some(exp) = expected_bytes {
                        if exp.saturating_sub(fetched.bytes) > DRAIN_MAX_BYTES {
                            return Err(BodyErr::Cancelled);
                        }
                    }
                    drain_state = Some((Instant::now() + DRAIN_TIMEOUT, fetched.bytes));
                }
            }
        }

        let read_timeout = match drain_state {
            Some((deadline, _)) => {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(BodyErr::Cancelled);
                }
                left.min(IO_TIMEOUT)
            }
            None => IO_TIMEOUT,
        };

        buf.clear();
        let n = match tokio::time::timeout(read_timeout, reader.read_until(b'\n', &mut buf)).await {
            Ok(Ok(n)) => n,
            Ok(Err(e)) => {
                return Err(if drain_state.is_some() {
                    BodyErr::Cancelled
                } else {
                    BodyErr::Broken(format!("nntp body read: {}", e))
                });
            }
            Err(_) => {
                return Err(if drain_state.is_some() {
                    BodyErr::Cancelled
                } else {
                    BodyErr::Broken("nntp body read timeout".into())
                });
            }
        };
        if n == 0 {
            return Err(BodyErr::Broken("nntp unexpected EOF in body".into()));
        }
        if buf == b".\r\n" || buf == b".\n" {
            break;
        }
        fetched.bytes += n as u64;
        let slice = if buf.starts_with(b"..") {
            &buf[1..]
        } else {
            &buf[..]
        };
        raw.extend_from_slice(slice);
    }
    Ok(raw)
}

/// Standalone single-shot fetch (kept for unit tests).
#[cfg(test)]
pub(super) async fn nntp_fetch_body(
    srv: &NntpServerCfg,
    message_id: &str,
) -> Result<Vec<u8>, String> {
    let mut conn = open_conn(srv).await?;
    let res = send_body(&mut conn.reader, message_id, None, None, None, None).await;
    let _ = conn.reader.get_mut().write_all(b"QUIT\r\n").await;
    res.map_err(|e| match e {
        BodyErr::NotFound(s) | BodyErr::Broken(s) => s,
        BodyErr::Cancelled => CANCELLED_ERR.into(),
    })
}

/// Fetch and yEnc-decode a single NZB segment, using L1/L2 cache, cancellation-safe
/// single-flight coalescing, priority lanes, circuit breaker, and per-release provider affinity.
pub(super) async fn fetch_segment_with_opts(
    app: &Shared,
    servers: &[NntpServerCfg],
    message_id: &str,
    priority: Priority,
    expected_bytes: Option<u64>,
    affinity: Option<Arc<AtomicUsize>>,
    caller_cancel: Option<Arc<CancelToken>>,
) -> Result<CachedSegment, String> {
    if servers.is_empty() {
        return Err("no NNTP servers configured for this NZB".into());
    }
    let servers_owned = servers.to_vec();
    let mid = message_id.to_string();
    let pool = app.nzb.pool.clone();
    let cache_dir = app.cfg.cache.clone();
    app.nzb
        .cache
        .get_or_fetch(message_id, Some(&cache_dir), caller_cancel, move |cancel| {
            let servers_owned = servers_owned.clone();
            let mid = mid.clone();
            let pool = pool.clone();
            let affinity = affinity.clone();
            async move {
                let n = servers_owned.len();
                let start = affinity
                    .as_ref()
                    .map(|a| a.load(Relaxed) % n)
                    .unwrap_or(0);
                let ordered: Vec<usize> = (0..n).map(|off| (start + off) % n).collect();

                // Skip providers with open circuit breakers unless every provider is open.
                let mut candidates = Vec::with_capacity(n);
                for &idx in &ordered {
                    if !pool.is_circuit_open(&servers_owned[idx]).await {
                        candidates.push(idx);
                    }
                }
                if candidates.is_empty() {
                    candidates = ordered;
                }

                let mut errors = Vec::new();
                for idx in candidates {
                    if cancel.is_cancelled() {
                        return Err(CANCELLED_ERR.into());
                    }
                    let srv = &servers_owned[idx];
                    match pool
                        .fetch_body_with_opts(srv, &mid, priority, expected_bytes, Some(&cancel))
                        .await
                    {
                        Ok(raw) => {
                            let seg = match decode_yenc_part(&raw) {
                                Ok(part) => {
                                    if let Some(name) = part.name.as_deref() {
                                        super::volumes::remember_yenc_name(&mid, name);
                                    }
                                    CachedSegment {
                                        data: Bytes::from(part.data),
                                        file_size: part.file_size,
                                        offset: part.offset,
                                    }
                                }
                                Err(e) if e == "not yEnc payload" => {
                                    crate::util::log_warn(
                                        "NZB: NNTP 222 returned a non-yEnc article; using raw payload",
                                    );
                                    CachedSegment {
                                        data: Bytes::from(raw),
                                        file_size: None,
                                        offset: None,
                                    }
                                }
                                Err(e) => {
                                    pool.stats.other_article_errors.fetch_add(1, Relaxed);
                                    let msg = format!("provider {}: NNTP 222, {}", idx + 1, e);
                                    crate::util::log_warn(&format!("NZB: {}", msg));
                                    errors.push(msg);
                                    continue;
                                }
                            };
                            if let Some(ref aff) = affinity {
                                aff.store(idx, Release);
                            }
                            return Ok(seg);
                        }
                        Err(e) if e == CANCELLED_ERR => {
                            return Err(CANCELLED_ERR.into());
                        }
                        Err(e) => {
                            let msg = format!(
                                "provider {}: {}",
                                idx + 1,
                                super::diag::safe_text(&e)
                            );
                            crate::util::log_warn(&format!("NZB: NNTP fetch failed: {}", msg));
                            errors.push(msg);
                        }
                    }
                }
                let last_err = errors.join("; ");
                Err(last_err)
            }
        })
        .await
}
