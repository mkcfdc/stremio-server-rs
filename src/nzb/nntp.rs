//! Pooled async NNTP / NNTPS (TLS) client for on-demand Usenet segment streaming.

use super::cache::CachedSegment;
use super::parser::decode_yenc_part;
use super::stats::{ConnTracker, FetchedBytes, NntpStats, NntpSummary, ProviderSummary};
use super::NntpServerCfg;
use crate::Shared;
use axum::body::Bytes;
use rustls::{ClientConfig, RootCertStore};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, Semaphore};
use tokio_rustls::TlsConnector;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(12);
const IO_TIMEOUT: Duration = Duration::from_secs(20);
const IDLE_TTL: Duration = Duration::from_secs(60);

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
    sem: Arc<Semaphore>,
    idle: Mutex<VecDeque<PooledConn>>,
    stats: Arc<NntpStats>,
}

pub struct NntpPool {
    pools: Mutex<HashMap<PoolKey, Arc<ServerPool>>>,
    provider_stats: std::sync::Mutex<HashMap<(String, u16), Arc<NntpStats>>>,
    pub(crate) stats: Arc<NntpStats>,
}

#[derive(Debug)]
enum BodyErr {
    /// Article missing (430); the connection is still usable.
    NotFound(String),
    /// Transport/protocol error; drop the connection.
    Broken(String),
}

impl NntpPool {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            pools: Mutex::new(HashMap::new()),
            provider_stats: std::sync::Mutex::new(HashMap::new()),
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
                let permits = srv.max_conns.clamp(1, 32);
                let pstats = self.provider_stats_for(&srv.host, srv.port);
                Arc::new(ServerPool {
                    sem: Arc::new(Semaphore::new(permits)),
                    idle: Mutex::new(VecDeque::new()),
                    stats: pstats,
                })
            })
            .clone()
    }

    /// Prewarming only starts when at least half of the connection pool is free.
    pub(super) async fn has_spare_capacity(&self, srv: &NntpServerCfg) -> bool {
        let sp = self.server_pool(srv).await;
        let total = srv.max_conns.clamp(1, 32);
        let free = sp.sem.available_permits();
        free > 0 && free * 2 >= total
    }

    async fn pop_idle(sp: &ServerPool) -> Option<PooledConn> {
        let mut q = sp.idle.lock().await;
        while let Some(conn) = q.pop_front() {
            if conn.last_used.elapsed() < IDLE_TTL {
                let mut conn = conn;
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
        let sp = self.server_pool(srv).await;
        let _permit = sp
            .sem
            .acquire()
            .await
            .map_err(|_| "nntp pool closed".to_string())?;

        // Try a reused idle connection first; if it fails with a transport error,
        // transparently retry once on a fresh connection.
        if let Some(mut conn) = Self::pop_idle(&sp).await {
            match send_body(
                &mut conn.reader,
                message_id,
                Some(&self.stats),
                Some(&sp.stats),
            )
            .await
            {
                Ok(raw) => {
                    Self::push_idle(&sp, conn, srv.max_conns).await;
                    return Ok(raw);
                }
                Err(BodyErr::NotFound(msg)) => {
                    Self::push_idle(&sp, conn, srv.max_conns).await;
                    return Err(msg);
                }
                Err(BodyErr::Broken(_)) => {
                    // Drop broken idle connection and fall through to open a fresh one.
                }
            }
        }

        let mut conn = match open_conn(srv).await {
            Ok(c) => c,
            Err(e) => {
                self.stats.connection_errors.fetch_add(1, Relaxed);
                sp.stats.connection_errors.fetch_add(1, Relaxed);
                return Err(e);
            }
        };
        conn.tracker = Some(ConnTracker::new(self.stats.clone(), Some(sp.stats.clone())));
        match send_body(
            &mut conn.reader,
            message_id,
            Some(&self.stats),
            Some(&sp.stats),
        )
        .await
        {
            Ok(raw) => {
                Self::push_idle(&sp, conn, srv.max_conns).await;
                Ok(raw)
            }
            Err(BodyErr::NotFound(msg)) => {
                Self::push_idle(&sp, conn, srv.max_conns).await;
                Err(msg)
            }
            Err(BodyErr::Broken(msg)) => Err(msg),
        }
    }

    /// Send several STAT commands together over one pooled connection.
    /// Responses arrive in command order (RFC 3977 pipelining).
    pub(super) async fn stat_pipeline<F>(&self, srv: &NntpServerCfg, ids: &[String], report: &mut F)
    where
        F: FnMut(usize, Result<bool, String>) + Send,
    {
        if ids.is_empty() {
            return;
        }
        let sp = self.server_pool(srv).await;
        let Ok(_permit) = sp.sem.acquire().await else {
            for i in 0..ids.len() {
                report(i, Err("nntp pool closed".into()));
            }
            return;
        };
        let mut done = 0usize;
        if let Some(mut conn) = Self::pop_idle(&sp).await {
            if send_stat_pipeline(&mut conn.reader, ids, &mut done, report)
                .await
                .is_none()
            {
                Self::push_idle(&sp, conn, srv.max_conns).await;
                return;
            }
            // Retry unanswered commands on a fresh connection.
        }
        let mut conn = match open_conn(srv).await {
            Ok(c) => c,
            Err(e) => {
                self.stats.connection_errors.fetch_add(1, Relaxed);
                sp.stats.connection_errors.fetch_add(1, Relaxed);
                for i in done..ids.len() {
                    report(i, Err(e.clone()));
                }
                return;
            }
        };
        conn.tracker = Some(ConnTracker::new(self.stats.clone(), Some(sp.stats.clone())));
        match send_stat_pipeline(&mut conn.reader, ids, &mut done, report).await {
            None => Self::push_idle(&sp, conn, srv.max_conns).await,
            Some(e) => {
                for j in done..ids.len() {
                    report(j, Err(e.clone()));
                }
            }
        }
    }

    /// Check whether an article exists on `srv` using NNTP `STAT`.
    /// Returns `Ok(true)` on 223, `Ok(false)` on 430, or `Err` on transport/auth error.
    pub async fn stat_article(
        &self,
        srv: &NntpServerCfg,
        message_id: &str,
    ) -> Result<bool, String> {
        let sp = self.server_pool(srv).await;
        let _permit = sp
            .sem
            .acquire()
            .await
            .map_err(|_| "nntp pool closed".to_string())?;

        if let Some(mut conn) = Self::pop_idle(&sp).await {
            match send_stat(&mut conn.reader, message_id).await {
                Ok(present) => {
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
                return Err(e);
            }
        };
        conn.tracker = Some(ConnTracker::new(self.stats.clone(), Some(sp.stats.clone())));
        match send_stat(&mut conn.reader, message_id).await {
            Ok(present) => {
                Self::push_idle(&sp, conn, srv.max_conns).await;
                Ok(present)
            }
            Err(e) => Err(e),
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

async fn read_line_timeout(
    reader: &mut BufReader<Box<dyn AsyncRw>>,
    line: &mut String,
) -> Result<usize, String> {
    line.clear();
    tokio::time::timeout(IO_TIMEOUT, reader.read_line(line))
        .await
        .map_err(|_| "nntp read timeout".to_string())?
        .map_err(|e| format!("nntp read: {}", e))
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
) -> Result<Vec<u8>, BodyErr> {
    let mut fetched = FetchedBytes {
        stats,
        provider,
        bytes: 0,
    };
    let result = send_body_inner(reader, message_id, &mut fetched).await;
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
    }
    result
}

async fn send_body_inner(
    reader: &mut BufReader<Box<dyn AsyncRw>>,
    message_id: &str,
    fetched: &mut FetchedBytes<'_>,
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
    loop {
        buf.clear();
        let n = tokio::time::timeout(IO_TIMEOUT, reader.read_until(b'\n', &mut buf))
            .await
            .map_err(|_| BodyErr::Broken("nntp body read timeout".into()))?
            .map_err(|e| BodyErr::Broken(format!("nntp body read: {}", e)))?;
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
    let res = send_body(&mut conn.reader, message_id, None, None).await;
    let _ = conn.reader.get_mut().write_all(b"QUIT\r\n").await;
    res.map_err(|e| match e {
        BodyErr::NotFound(s) | BodyErr::Broken(s) => s,
    })
}

/// Fetch and yEnc-decode a single NZB segment, using L1/L2 cache, single-flight
/// coalescing, and the NNTP connection pool across configured servers.
pub(super) async fn fetch_segment(
    app: &Shared,
    servers: &[NntpServerCfg],
    message_id: &str,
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
        .get_or_fetch(message_id, Some(&cache_dir), || async move {
            let mut errors = Vec::new();
            for (i, srv) in servers_owned.iter().enumerate() {
                match pool.fetch_body(srv, &mid).await {
                    Ok(raw) => {
                        let seg = match decode_yenc_part(&raw) {
                            Ok(part) => CachedSegment {
                                data: Bytes::from(part.data),
                                file_size: part.file_size,
                                offset: part.offset,
                            },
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
                                let msg = format!("provider {}: NNTP 222, {}", i + 1, e);
                                crate::util::log_warn(&format!("NZB: {}", msg));
                                errors.push(msg);
                                continue;
                            }
                        };
                        return Ok(seg);
                    }
                    Err(e) => {
                        let msg = format!("provider {}: {}", i + 1, super::diag::safe_text(&e));
                        crate::util::log_warn(&format!("NZB: NNTP fetch failed: {}", msg));
                        errors.push(msg);
                    }
                }
            }
            let last_err = errors.join("; ");
            Err(last_err)
        })
        .await
}
