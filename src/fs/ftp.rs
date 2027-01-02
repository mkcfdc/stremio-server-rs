//! Pooled FTP / explicit FTPS backend using `suppaftp` (tokio + rustls/ring).
//!
//! - Reuses authenticated control connections across seeks (idle expiry 90 s).
//! - Uses EPSV (IPv4 + IPv6) with automatic fallback to PASV.
//! - Continuous `RETR` per HTTP range with `REST <offset>` and 256 KiB read buffers.
//! - Clean completion/abort with a 1.5 s timeout before returning connections to the pool.
//! - Also exposes `FtpPool` so legacy `/ftp/*` routes reuse the same pooled engine.

use super::config::{SecretString, SourceConfig, SourceKind};
use super::path::{join_posix_root, reject_control_chars};
use super::{
    BoxByteStream, BoxFuture, DirEntry, FileStat, FsError, ListPage, OpenHandle, RemoteBackend,
    StreamFile,
};
use bytes::Bytes;
use futures_util::Stream;
use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use suppaftp::tokio::{AsyncRustlsConnector, AsyncRustlsFtpStream};
use suppaftp::types::{FileType, Mode};
use suppaftp::FtpError;
use tokio::io::AsyncReadExt;
use tokio::sync::{mpsc, Mutex, OwnedSemaphorePermit, Semaphore};

const FTP_IDLE_TTL: Duration = Duration::from_secs(90);
const FTP_IO_TIMEOUT: Duration = Duration::from_secs(15);
const FTP_CLEANUP_TIMEOUT: Duration = Duration::from_millis(1500);
const FTP_READ_BUF: usize = 256 * 1024;

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct FtpEndpoint {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub pass: SecretString,
    pub ftps: bool,
    pub tls_insecure: bool,
}

struct PooledConn {
    stream: AsyncRustlsFtpStream,
    supports_seek: bool,
    last_used: Instant,
}

pub struct FtpPool {
    endpoint: FtpEndpoint,
    idle: Mutex<VecDeque<PooledConn>>,
    permits: Arc<Semaphore>,
}

/// Opt-in certificate verifier for self-signed LAN/test FTPS servers (`tls_insecure: true`).
#[derive(Debug)]
struct InsecureCertVerifier;

impl rustls::client::danger::ServerCertVerifier for InsecureCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls_pki_types::CertificateDer<'_>,
        _intermediates: &[rustls_pki_types::CertificateDer<'_>],
        _server_name: &rustls_pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls_pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls_pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls_pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        vec![
            rustls::SignatureScheme::RSA_PKCS1_SHA256,
            rustls::SignatureScheme::RSA_PKCS1_SHA384,
            rustls::SignatureScheme::RSA_PKCS1_SHA512,
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
            rustls::SignatureScheme::RSA_PSS_SHA256,
            rustls::SignatureScheme::RSA_PSS_SHA384,
            rustls::SignatureScheme::RSA_PSS_SHA512,
            rustls::SignatureScheme::ED25519,
        ]
    }
}

#[allow(deprecated)]
fn build_rustls_connector(insecure: bool) -> AsyncRustlsConnector {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = if insecure {
        rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("rustls versions")
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(InsecureCertVerifier))
            .with_no_client_auth()
    } else {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("rustls versions")
            .with_root_certificates(roots)
            .with_no_client_auth()
    };
    AsyncRustlsConnector::from(tokio_rustls::TlsConnector::from(Arc::new(cfg)))
}

fn map_ftp_err(e: FtpError) -> FsError {
    match e {
        FtpError::UnexpectedResponse(ref resp) if resp.status.code() == 550 => {
            FsError::NotFound("remote FTP file not found".into())
        }
        other => FsError::Io(format!("ftp error: {}", other)),
    }
}

impl FtpPool {
    pub fn new(endpoint: FtpEndpoint, max_connections: usize) -> Arc<Self> {
        Arc::new(Self {
            endpoint,
            idle: Mutex::new(VecDeque::new()),
            permits: Arc::new(Semaphore::new(max_connections.clamp(1, 16))),
        })
    }

    async fn connect_fresh(&self) -> Result<PooledConn, FsError> {
        reject_control_chars(&self.endpoint.host, "ftp host").map_err(FsError::InvalidPath)?;
        reject_control_chars(&self.endpoint.user, "ftp user").map_err(FsError::InvalidPath)?;
        reject_control_chars(self.endpoint.pass.expose(), "ftp pass")
            .map_err(FsError::InvalidPath)?;

        let addr = format!("{}:{}", self.endpoint.host, self.endpoint.port);
        let mut stream = tokio::time::timeout(FTP_IO_TIMEOUT, AsyncRustlsFtpStream::connect(&addr))
            .await
            .map_err(|_| FsError::Io("ftp connect timeout".into()))?
            .map_err(map_ftp_err)?;

        if self.endpoint.ftps {
            let connector = build_rustls_connector(self.endpoint.tls_insecure);
            stream = tokio::time::timeout(
                FTP_IO_TIMEOUT,
                stream.into_secure(connector, &self.endpoint.host),
            )
            .await
            .map_err(|_| FsError::Io("ftps handshake timeout".into()))?
            .map_err(map_ftp_err)?;
        }

        tokio::time::timeout(
            FTP_IO_TIMEOUT,
            stream.login(self.endpoint.user.as_str(), self.endpoint.pass.expose()),
        )
        .await
        .map_err(|_| FsError::Io("ftp login timeout".into()))?
        .map_err(map_ftp_err)?;

        let _ = tokio::time::timeout(FTP_IO_TIMEOUT, stream.transfer_type(FileType::Binary)).await;

        // Prefer EPSV (supports IPv4 + IPv6); we fall back to PASV on transfer if needed.
        stream.set_mode(Mode::ExtendedPassive);

        let supports_seek = match tokio::time::timeout(FTP_IO_TIMEOUT, stream.feat()).await {
            Ok(Ok(feats)) => feats.keys().any(|k| k.eq_ignore_ascii_case("REST")),
            _ => false,
        };

        Ok(PooledConn {
            stream,
            supports_seek,
            last_used: Instant::now(),
        })
    }

    async fn checkout(self: &Arc<Self>) -> Result<(PooledConn, OwnedSemaphorePermit), FsError> {
        let permit = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| FsError::Io("ftp pool closed".into()))?;

        while let Some(mut conn) = {
            let mut g = self.idle.lock().await;
            g.pop_front()
        } {
            if conn.last_used.elapsed() > FTP_IDLE_TTL {
                tokio::spawn(async move {
                    let _ = tokio::time::timeout(FTP_CLEANUP_TIMEOUT, conn.stream.quit()).await;
                });
                continue;
            }
            // Fast liveness check if idle > 10s
            if conn.last_used.elapsed() > Duration::from_secs(10) {
                match tokio::time::timeout(Duration::from_secs(3), conn.stream.noop()).await {
                    Ok(Ok(())) => {}
                    _ => continue,
                }
            }
            return Ok((conn, permit));
        }

        let conn = self.connect_fresh().await?;
        Ok((conn, permit))
    }

    async fn checkin(&self, mut conn: PooledConn) {
        conn.last_used = Instant::now();
        let mut g = self.idle.lock().await;
        g.push_back(conn);
    }

    pub async fn stat_path(self: &Arc<Self>, full_path: &str) -> Result<FileStat, FsError> {
        reject_control_chars(full_path, "ftp path").map_err(FsError::InvalidPath)?;
        let (mut conn, _permit) = self.checkout().await?;
        let size_res = tokio::time::timeout(FTP_IO_TIMEOUT, conn.stream.size(full_path)).await;
        let size = match size_res {
            Ok(Ok(sz)) => sz as u64,
            Ok(Err(e)) => {
                // Retry once on a fresh connection if this was a pooled conn that went stale
                if conn.last_used.elapsed() > Duration::from_millis(10) {
                    let mut fresh = self.connect_fresh().await?;
                    let sz = tokio::time::timeout(FTP_IO_TIMEOUT, fresh.stream.size(full_path))
                        .await
                        .map_err(|_| FsError::Io("ftp SIZE timeout".into()))?
                        .map_err(map_ftp_err)? as u64;
                    let supports_seek = fresh.supports_seek;
                    self.checkin(fresh).await;
                    return Ok(FileStat {
                        size: sz,
                        mtime: None,
                        file_id: None,
                        is_dir: false,
                        supports_seek,
                    });
                }
                return Err(map_ftp_err(e));
            }
            Err(_) => return Err(FsError::Io("ftp SIZE timeout".into())),
        };
        let mtime =
            match tokio::time::timeout(Duration::from_secs(3), conn.stream.mdtm(full_path)).await {
                Ok(Ok(dt)) => Some(civil_to_unix(
                    dt.year() as i32,
                    dt.month() as u8,
                    dt.day() as u8,
                    dt.hour() as u8,
                    dt.minute() as u8,
                    dt.second() as u8,
                )),
                _ => None,
            };
        let supports_seek = conn.supports_seek;
        self.checkin(conn).await;
        Ok(FileStat {
            size,
            mtime,
            file_id: None,
            is_dir: false,
            supports_seek,
        })
    }

    pub async fn open_range_stream(
        self: &Arc<Self>,
        full_path: String,
        file_size: u64,
        start: u64,
        end_inclusive: u64,
    ) -> Result<BoxByteStream, FsError> {
        reject_control_chars(&full_path, "ftp path").map_err(FsError::InvalidPath)?;
        let (mut conn, permit) = self.checkout().await?;

        let want_len = if file_size == 0 {
            0
        } else {
            end_inclusive.saturating_sub(start).saturating_add(1)
        };
        let reads_to_eof = start.saturating_add(want_len) >= file_size;

        // Open data stream with EPSV first, falling back to PASV if server rejects EPSV
        let attempt_stream = async |c: &mut PooledConn| {
            if start > 0 {
                tokio::time::timeout(FTP_IO_TIMEOUT, c.stream.resume_transfer(start as usize))
                    .await
                    .map_err(|_| FsError::Io("ftp REST timeout".into()))?
                    .map_err(map_ftp_err)?;
            }
            tokio::time::timeout(FTP_IO_TIMEOUT, c.stream.retr_as_stream(&full_path))
                .await
                .map_err(|_| FsError::Io("ftp RETR timeout".into()))?
                .map_err(map_ftp_err)
        };

        let data_stream = match attempt_stream(&mut conn).await {
            Ok(ds) => ds,
            Err(_) => {
                // Fallback to IPv4 PASV on a fresh connection if EPSV failed or conn was stale
                let mut fresh = self.connect_fresh().await?;
                fresh.stream.set_mode(Mode::Passive);
                let ds = attempt_stream(&mut fresh).await?;
                conn = fresh;
                ds
            }
        };

        let (tx, rx) = mpsc::channel::<Result<Bytes, io::Error>>(8);
        let pool = self.clone();

        tokio::spawn(async move {
            let _permit = permit;
            let mut ds = data_stream;
            let mut remaining = want_len;
            let mut buf = vec![0u8; FTP_READ_BUF];
            let mut finished_cleanly = true;

            while remaining > 0 {
                let to_read = (remaining as usize).min(buf.len());
                match tokio::time::timeout(FTP_IO_TIMEOUT, ds.read(&mut buf[..to_read])).await {
                    Ok(Ok(0)) => {
                        let _ = tx
                            .send(Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "ftp unexpected EOF",
                            )))
                            .await;
                        finished_cleanly = false;
                        break;
                    }
                    Ok(Ok(n)) => {
                        remaining -= n as u64;
                        if tx
                            .send(Ok(Bytes::copy_from_slice(&buf[..n])))
                            .await
                            .is_err()
                        {
                            finished_cleanly = false;
                            break;
                        }
                    }
                    Ok(Err(e)) => {
                        let _ = tx.send(Err(e)).await;
                        finished_cleanly = false;
                        break;
                    }
                    Err(_) => {
                        let _ = tx
                            .send(Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "ftp data read timeout",
                            )))
                            .await;
                        finished_cleanly = false;
                        break;
                    }
                }
            }

            // Return control connection to pool if we can cleanly finalize or abort within 1.5s
            if finished_cleanly && reads_to_eof {
                // Drain any trailing EOF byte so finalize_retr_stream sees clean close
                let mut eof_buf = [0u8; 16];
                let _ =
                    tokio::time::timeout(Duration::from_millis(200), ds.read(&mut eof_buf)).await;
                if let Ok(Ok(())) = tokio::time::timeout(FTP_CLEANUP_TIMEOUT, ds.finish()).await {
                    pool.checkin(conn).await;
                }
            } else {
                // Bounded range or client disconnected mid-transfer: send ABOR with short timeout
                // and discard the control connection rather than risking out-of-sync 426/226
                // replies (especially over FTPS/TLS).
                if !pool.endpoint.ftps {
                    let _ = tokio::time::timeout(FTP_CLEANUP_TIMEOUT, conn.stream.abort(ds)).await;
                } else {
                    drop(ds);
                }
            }
        });

        Ok(Box::pin(ChannelStream(rx)))
    }

    pub async fn list_dir(
        self: &Arc<Self>,
        full_path: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<ListPage, FsError> {
        reject_control_chars(full_path, "ftp path").map_err(FsError::InvalidPath)?;
        let (mut conn, _permit) = self.checkout().await?;
        let lines =
            match tokio::time::timeout(FTP_IO_TIMEOUT, conn.stream.mlsd(Some(full_path))).await {
                Ok(Ok(v)) => v,
                _ => tokio::time::timeout(FTP_IO_TIMEOUT, conn.stream.list(Some(full_path)))
                    .await
                    .map_err(|_| FsError::Io("ftp LIST timeout".into()))?
                    .map_err(map_ftp_err)?,
            };
        self.checkin(conn).await;

        let mut entries: Vec<DirEntry> = lines
            .into_iter()
            .filter_map(|line| parse_ftp_list_line(&line))
            .collect();
        entries.sort_by(|a, b| a.name.cmp(&b.name));

        let start_idx = cursor
            .and_then(|c| c.parse::<usize>().ok())
            .unwrap_or(0)
            .min(entries.len());
        let end_idx = (start_idx + limit).min(entries.len());
        let next_cursor = if end_idx < entries.len() {
            Some(end_idx.to_string())
        } else {
            None
        };
        Ok(ListPage {
            entries: entries[start_idx..end_idx].to_vec(),
            next_cursor,
        })
    }
}

fn parse_ftp_list_line(line: &str) -> Option<DirEntry> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return None;
    }
    // MLSD format: "type=file;size=1234;modify=20260101000000; filename"
    if let Some((facts, name)) = trimmed.split_once("; ") {
        let name = name.trim();
        if name.is_empty() || name == "." || name == ".." {
            return None;
        }
        let mut is_dir = false;
        let mut size = 0u64;
        for f in facts.split(';') {
            if let Some((k, v)) = f.split_once('=') {
                match k.to_ascii_lowercase().as_str() {
                    "type" => {
                        is_dir = v.eq_ignore_ascii_case("dir")
                            || v.eq_ignore_ascii_case("cdir")
                            || v.eq_ignore_ascii_case("pdir")
                    }
                    "size" => size = v.parse().unwrap_or(0),
                    _ => {}
                }
            }
        }
        return Some(DirEntry {
            name: name.to_string(),
            is_dir,
            size,
            mtime: None,
        });
    }
    // Unix LIST fallback: "-rw-r--r-- 1 user group 1234 Jan 1 00:00 filename"
    let parts: Vec<&str> = trimmed.split_whitespace().collect();
    if parts.len() >= 9 {
        let name = parts[8..].join(" ");
        if name == "." || name == ".." {
            return None;
        }
        let is_dir = parts[0].starts_with('d');
        let size = parts[4].parse().unwrap_or(0);
        return Some(DirEntry {
            name,
            is_dir,
            size,
            mtime: None,
        });
    }
    None
}

struct ChannelStream(mpsc::Receiver<Result<Bytes, io::Error>>);

impl Stream for ChannelStream {
    type Item = Result<Bytes, io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

pub struct FtpBackend {
    cfg: SourceConfig,
    pool: Arc<FtpPool>,
}

impl FtpBackend {
    #[cfg_attr(not(feature = "fs-ftp"), allow(dead_code))]
    pub fn new(cfg: SourceConfig) -> Self {
        let endpoint = FtpEndpoint {
            host: cfg.host.clone(),
            port: cfg.port,
            user: cfg
                .username
                .clone()
                .unwrap_or_else(|| "anonymous".to_string()),
            pass: cfg
                .password
                .clone()
                .unwrap_or_else(|| SecretString::new("anonymous@")),
            ftps: cfg.kind == SourceKind::Ftps,
            tls_insecure: cfg.tls_insecure,
        };
        let pool = FtpPool::new(endpoint, cfg.max_connections);
        Self { cfg, pool }
    }
}

struct FtpStreamFile {
    pool: Arc<FtpPool>,
    full_path: String,
    stat: FileStat,
}

impl StreamFile for FtpStreamFile {
    fn stat(&self) -> FileStat {
        self.stat.clone()
    }

    fn open_stream(
        &self,
        offset: u64,
        end_inclusive: u64,
    ) -> BoxFuture<'_, Result<BoxByteStream, FsError>> {
        let pool = self.pool.clone();
        let full_path = self.full_path.clone();
        let size = self.stat.size;
        Box::pin(async move {
            pool.open_range_stream(full_path, size, offset, end_inclusive)
                .await
        })
    }
}

impl RemoteBackend for FtpBackend {
    fn kind(&self) -> SourceKind {
        self.cfg.kind
    }

    fn stat(&self, rel_path: &str) -> BoxFuture<'_, Result<FileStat, FsError>> {
        let full = join_posix_root(&self.cfg.root, rel_path);
        let pool = self.pool.clone();
        Box::pin(async move { pool.stat_path(&full).await })
    }

    fn open(&self, rel_path: &str) -> BoxFuture<'_, Result<OpenHandle, FsError>> {
        let full = join_posix_root(&self.cfg.root, rel_path);
        let pool = self.pool.clone();
        Box::pin(async move {
            let stat = pool.stat_path(&full).await?;
            Ok(OpenHandle::Stream(Arc::new(FtpStreamFile {
                pool,
                full_path: full,
                stat,
            })))
        })
    }

    fn list(
        &self,
        rel_path: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> BoxFuture<'_, Result<ListPage, FsError>> {
        let full = join_posix_root(&self.cfg.root, rel_path);
        let pool = self.pool.clone();
        let cursor = cursor.map(|s| s.to_string());
        Box::pin(async move { pool.list_dir(&full, cursor.as_deref(), limit).await })
    }
}

fn civil_to_unix(year: i32, month: u8, day: u8, hour: u8, min: u8, sec: u8) -> i64 {
    let y = year as i64 - if month <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = month as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + day as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe as i64 - 719468;
    days * 86400 + hour as i64 * 3600 + min as i64 * 60 + sec as i64
}
