//! Pooled multiplexed SFTP backend using `russh` (ring) + `russh-sftp`.
//!
//! - Reuses a single multiplexed `RawSftpSession` per source (pipelined concurrent `read_at`).
//! - Supports password and public-key auth (with optional passphrase).
//! - Verifies `SHA256:...` host key fingerprint when configured.
//! - Prevents symlink escapes outside the configured source root via `realpath`.

use super::config::{SourceConfig, SourceKind};
use super::path::{ensure_within_posix_root, join_posix_root};
use super::{
    BoxFuture, DirEntry, FileStat, FsError, ListPage, OpenHandle, PositionalFile, RemoteBackend,
};
use bytes::Bytes;
use russh::client::{self, Handle};
use russh::keys::{decode_secret_key, HashAlg, PrivateKeyWithHashAlg};
use russh_sftp::client::rawsession::RawSftpSession;
use russh_sftp::client::Config as SftpConfig;
use russh_sftp::protocol::{FileAttributes, OpenFlags, SftpHandle, StatusCode as SftpStatusCode};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

const SFTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const SFTP_DEFAULT_READ_CHUNK: usize = 64 * 1024;
const SFTP_MAX_READ_CHUNK: usize = 128 * 1024;

struct SshClientHandler {
    expected_host_key: Option<String>,
    source_name: String,
}

impl client::Handler for SshClientHandler {
    type Error = russh::Error;

    fn check_server_key(
        &mut self,
        server_public_key: &russh::keys::PublicKeyOrCertificate,
    ) -> impl std::future::Future<Output = Result<bool, Self::Error>> + Send {
        let expected = self.expected_host_key.clone();
        let src = self.source_name.clone();
        let fp = match server_public_key {
            russh::keys::PublicKeyOrCertificate::PublicKey { key, .. } => {
                key.fingerprint(HashAlg::Sha256).to_string()
            }
            russh::keys::PublicKeyOrCertificate::Certificate(cert) => {
                cert.public_key().fingerprint(HashAlg::Sha256).to_string()
            }
        };
        async move {
            match expected {
                Some(exp) => {
                    let norm_exp = exp.trim();
                    let matches = fp == norm_exp
                        || fp.strip_prefix("SHA256:").unwrap_or(&fp)
                            == norm_exp.strip_prefix("SHA256:").unwrap_or(norm_exp);
                    if !matches {
                        crate::util::log_warn(&format!(
                            "sftp[{}]: host key mismatch (got {}, expected {})",
                            src, fp, norm_exp
                        ));
                    }
                    Ok(matches)
                }
                None => Ok(true),
            }
        }
    }
}

struct SftpSessionState {
    _ssh: Handle<SshClientHandler>,
    raw: Arc<RawSftpSession>,
    canonical_root: String,
    max_read_size: usize,
}

pub struct SftpBackend {
    cfg: SourceConfig,
    session: Mutex<Option<Arc<SftpSessionState>>>,
}

impl SftpBackend {
    pub fn new(cfg: SourceConfig) -> Self {
        Self {
            cfg,
            session: Mutex::new(None),
        }
    }

    async fn get_session(&self) -> Result<Arc<SftpSessionState>, FsError> {
        let mut guard = self.session.lock().await;
        if let Some(ref s) = *guard {
            return Ok(s.clone());
        }
        let s = Arc::new(self.connect_fresh().await?);
        *guard = Some(s.clone());
        Ok(s)
    }

    async fn invalidate_session(&self, failed: &Arc<SftpSessionState>) {
        let mut guard = self.session.lock().await;
        if let Some(ref cur) = *guard {
            if Arc::ptr_eq(cur, failed) {
                *guard = None;
            }
        }
    }

    async fn connect_fresh(&self) -> Result<SftpSessionState, FsError> {
        let mut ssh_cfg = client::Config::default();
        ssh_cfg.inactivity_timeout = Some(Duration::from_secs(120));
        ssh_cfg.keepalive_interval = Some(Duration::from_secs(30));
        let ssh_cfg = Arc::new(ssh_cfg);
        let handler = SshClientHandler {
            expected_host_key: self.cfg.host_key.clone(),
            source_name: self.cfg.name.clone(),
        };
        let addr = (self.cfg.host.as_str(), self.cfg.port);
        let mut handle = tokio::time::timeout(
            SFTP_CONNECT_TIMEOUT,
            client::connect(ssh_cfg, addr, handler),
        )
        .await
        .map_err(|_| FsError::Io("sftp connect timeout".into()))?
        .map_err(|e| FsError::Io(format!("sftp connect failed: {}", e)))?;

        let user = self
            .cfg
            .username
            .clone()
            .ok_or_else(|| FsError::Forbidden("sftp source missing username".into()))?;

        let mut authed = false;
        if let Some(ref key_pem) = self.cfg.private_key {
            let pass = self.cfg.private_key_passphrase.as_ref().map(|s| s.expose());
            let key = decode_secret_key(key_pem.expose(), pass)
                .map_err(|e| FsError::Forbidden(format!("sftp invalid private key: {}", e)))?;
            let hash_alg = handle
                .best_supported_rsa_hash()
                .await
                .ok()
                .flatten()
                .flatten();
            let res = handle
                .authenticate_publickey(
                    user.clone(),
                    PrivateKeyWithHashAlg::new(Arc::new(key), hash_alg),
                )
                .await
                .map_err(|e| FsError::Io(format!("sftp publickey auth error: {}", e)))?;
            authed = res.success();
        }
        if !authed {
            if let Some(ref pw) = self.cfg.password {
                let res = handle
                    .authenticate_password(user, pw.expose())
                    .await
                    .map_err(|e| FsError::Io(format!("sftp password auth error: {}", e)))?;
                authed = res.success();
            }
        }
        if !authed {
            return Err(FsError::Forbidden("sftp authentication failed".into()));
        }

        let channel = handle
            .channel_open_session()
            .await
            .map_err(|e| FsError::Io(format!("sftp channel open failed: {}", e)))?;
        channel
            .request_subsystem(true, "sftp")
            .await
            .map_err(|e| FsError::Io(format!("sftp subsystem request failed: {}", e)))?;

        let sftp_cfg = SftpConfig {
            max_packet_len: 262_144,
            max_concurrent_reads: 16,
            request_timeout_secs: 15,
            ..Default::default()
        };
        let raw = Arc::new(RawSftpSession::new_with_config(
            channel.into_stream(),
            sftp_cfg,
        ));
        raw.init()
            .await
            .map_err(|e| FsError::Io(format!("sftp init failed: {}", e)))?;

        let root_query = if self.cfg.root.is_empty() {
            ".".to_string()
        } else {
            self.cfg.root.clone()
        };
        let canonical_root = raw
            .realpath(&root_query)
            .await
            .ok()
            .and_then(|n| n.files.into_iter().next().map(|f| f.filename))
            .unwrap_or_else(|| join_posix_root(&self.cfg.root, ""));

        let max_read_size = match raw.limits().await {
            Ok(lim) if lim.max_read_len > 0 => {
                (lim.max_read_len as usize).clamp(32 * 1024, SFTP_MAX_READ_CHUNK)
            }
            _ => SFTP_DEFAULT_READ_CHUNK,
        };

        Ok(SftpSessionState {
            _ssh: handle,
            raw,
            canonical_root,
            max_read_size,
        })
    }

    async fn resolve_safe_path(
        &self,
        sess: &SftpSessionState,
        rel_path: &str,
    ) -> Result<String, FsError> {
        let joined = join_posix_root(&sess.canonical_root, rel_path);
        let real = sess
            .raw
            .realpath(&joined)
            .await
            .map_err(map_sftp_err)?
            .files
            .into_iter()
            .next()
            .map(|f| f.filename)
            .ok_or_else(|| FsError::NotFound("sftp realpath returned no entry".into()))?;
        ensure_within_posix_root(&real, &sess.canonical_root).map_err(FsError::Forbidden)?;
        Ok(real)
    }
}

fn map_sftp_err(e: russh_sftp::client::error::Error) -> FsError {
    match e {
        russh_sftp::client::error::Error::Status(ref st)
            if st.status_code == SftpStatusCode::NoSuchFile =>
        {
            FsError::NotFound("remote SFTP file not found".into())
        }
        russh_sftp::client::error::Error::Status(ref st)
            if st.status_code == SftpStatusCode::PermissionDenied =>
        {
            FsError::Forbidden("SFTP permission denied".into())
        }
        other => FsError::Io(format!("sftp error: {}", other)),
    }
}

fn attrs_to_stat(attrs: &FileAttributes) -> FileStat {
    FileStat {
        size: attrs.size.unwrap_or(0),
        mtime: attrs.mtime.map(|m| m as i64),
        file_id: None,
        is_dir: attrs.is_dir(),
        supports_seek: true,
    }
}

struct SftpOpenFile {
    sess: Arc<SftpSessionState>,
    handle: SftpHandle,
    stat: FileStat,
}

impl Drop for SftpOpenFile {
    fn drop(&mut self) {
        let raw = self.sess.raw.clone();
        let h = self.handle.clone();
        tokio::spawn(async move {
            let _ = raw.close(h).await;
        });
    }
}

impl PositionalFile for SftpOpenFile {
    fn stat(&self) -> FileStat {
        self.stat.clone()
    }

    fn max_read_size(&self) -> usize {
        self.sess.max_read_size
    }

    fn read_at(&self, offset: u64, len: usize) -> BoxFuture<'_, Result<Bytes, FsError>> {
        let raw = self.sess.raw.clone();
        let handle = self.handle.clone();
        Box::pin(async move {
            match raw.read(handle, offset, len as u32).await {
                Ok(data) => Ok(Bytes::from(data.data)),
                Err(russh_sftp::client::error::Error::Status(st))
                    if st.status_code == SftpStatusCode::Eof =>
                {
                    Ok(Bytes::new())
                }
                Err(e) => Err(map_sftp_err(e)),
            }
        })
    }
}

impl RemoteBackend for SftpBackend {
    fn kind(&self) -> SourceKind {
        SourceKind::Sftp
    }

    fn stat(&self, rel_path: &str) -> BoxFuture<'_, Result<FileStat, FsError>> {
        let rel = rel_path.to_string();
        Box::pin(async move {
            let sess = self.get_session().await?;
            match self.resolve_safe_path(&sess, &rel).await {
                Ok(real) => match sess.raw.stat(&real).await {
                    Ok(attrs) => Ok(attrs_to_stat(&attrs.attrs)),
                    Err(e) => {
                        let fe = map_sftp_err(e);
                        if fe.is_retryable() {
                            self.invalidate_session(&sess).await;
                        }
                        Err(fe)
                    }
                },
                Err(e) => {
                    if e.is_retryable() {
                        self.invalidate_session(&sess).await;
                    }
                    Err(e)
                }
            }
        })
    }

    fn open(&self, rel_path: &str) -> BoxFuture<'_, Result<OpenHandle, FsError>> {
        let rel = rel_path.to_string();
        Box::pin(async move {
            let sess = self.get_session().await?;
            let real = match self.resolve_safe_path(&sess, &rel).await {
                Ok(r) => r,
                Err(e) => {
                    if e.is_retryable() {
                        self.invalidate_session(&sess).await;
                    }
                    return Err(e);
                }
            };
            let opened = match sess
                .raw
                .open(&real, OpenFlags::READ, FileAttributes::empty())
                .await
            {
                Ok(h) => h,
                Err(e) => {
                    let fe = map_sftp_err(e);
                    if fe.is_retryable() {
                        self.invalidate_session(&sess).await;
                    }
                    return Err(fe);
                }
            };
            let attrs = sess.raw.fstat(&opened.handle).await.map_err(map_sftp_err)?;
            Ok(OpenHandle::Positional(Arc::new(SftpOpenFile {
                sess,
                handle: opened.handle,
                stat: attrs_to_stat(&attrs.attrs),
            })))
        })
    }

    fn list(
        &self,
        rel_path: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> BoxFuture<'_, Result<ListPage, FsError>> {
        let rel = rel_path.to_string();
        let cursor = cursor.map(|s| s.to_string());
        Box::pin(async move {
            let sess = self.get_session().await?;
            let real = self.resolve_safe_path(&sess, &rel).await?;
            let dir = sess.raw.opendir(&real).await.map_err(map_sftp_err)?;
            let mut entries = Vec::new();
            loop {
                match sess.raw.readdir(&dir.handle).await {
                    Ok(batch) => {
                        for f in batch.files {
                            if f.filename == "." || f.filename == ".." {
                                continue;
                            }
                            entries.push(DirEntry {
                                name: f.filename,
                                is_dir: f.attrs.is_dir(),
                                size: f.attrs.size.unwrap_or(0),
                                mtime: f.attrs.mtime.map(|m| m as i64),
                            });
                        }
                    }
                    Err(russh_sftp::client::error::Error::Status(st))
                        if st.status_code == SftpStatusCode::Eof =>
                    {
                        break;
                    }
                    Err(e) => {
                        let _ = sess.raw.close(&dir.handle).await;
                        return Err(map_sftp_err(e));
                    }
                }
            }
            let _ = sess.raw.close(&dir.handle).await;
            entries.sort_by(|a, b| a.name.cmp(&b.name));
            let start = cursor
                .and_then(|c| c.parse::<usize>().ok())
                .unwrap_or(0)
                .min(entries.len());
            let end = (start + limit).min(entries.len());
            let next_cursor = if end < entries.len() {
                Some(end.to_string())
            } else {
                None
            };
            Ok(ListPage {
                entries: entries[start..end].to_vec(),
                next_cursor,
            })
        })
    }
}
