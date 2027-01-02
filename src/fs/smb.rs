//! Pooled SMB2/SMB3 backend using `vdavid/smb2` (benchmark winner vs `afiffon/smb-rs`).
//!
//! - Reuses an authenticated `(SmbClient, Tree)` session per source across requests.
//! - Uses `FileReader::read_at(&self, offset, len)` for concurrent pipelined positional reads.
//! - Refuses reparse-point symlinks that could escape the configured share root.

use super::config::{SourceConfig, SourceKind};
use super::path::join_smb_root;
use super::{
    BoxFuture, DirEntry, FileStat, FsError, ListPage, OpenHandle, PositionalFile, RemoteBackend,
};
use bytes::Bytes;
use smb2::client::stream::FileReader;
use smb2::client::tree::{FileInfo, Tree};
use smb2::SmbClient;
use std::sync::Arc;
use tokio::sync::Mutex;

const SMB_MAX_READ_CHUNK: usize = 256 * 1024;

struct SmbSessionState {
    client: SmbClient,
    tree: Tree,
}

pub struct SmbBackend {
    cfg: SourceConfig,
    session: Mutex<Option<SmbSessionState>>,
}

impl SmbBackend {
    pub fn new(cfg: SourceConfig) -> Self {
        Self {
            cfg,
            session: Mutex::new(None),
        }
    }

    async fn connect_fresh(&self) -> Result<SmbSessionState, FsError> {
        let addr = format!("{}:{}", self.cfg.host, self.cfg.port);
        let user = self.cfg.username.as_deref().unwrap_or("");
        let pass = self.cfg.password.as_ref().map(|p| p.expose()).unwrap_or("");
        let share = self
            .cfg
            .share
            .as_deref()
            .ok_or_else(|| FsError::InvalidPath("SMB source missing share".into()))?;
        let mut client = smb2::connect(&addr, user, pass)
            .await
            .map_err(map_smb_err)?;
        let tree = client.connect_share(share).await.map_err(map_smb_err)?;
        Ok(SmbSessionState { client, tree })
    }
}

fn map_smb_err(e: smb2::Error) -> FsError {
    let msg = e.to_string();
    let lower = msg.to_ascii_lowercase();
    if lower.contains("not found")
        || lower.contains("object_name_not_found")
        || lower.contains("object_path_not_found")
        || lower.contains("no such file")
    {
        FsError::NotFound(format!("smb not found: {}", msg))
    } else if lower.contains("access_denied") || lower.contains("logon_failure") {
        FsError::Forbidden(format!("smb access denied: {}", msg))
    } else {
        FsError::Io(format!("smb error: {}", msg))
    }
}

fn info_to_stat(info: &FileInfo) -> FileStat {
    // Windows FILETIME (100ns since 1601-01-01) -> Unix seconds
    let ft = info.modified.0;
    let mtime = if ft > 116_444_736_000_000_000 {
        Some(((ft - 116_444_736_000_000_000) / 10_000_000) as i64)
    } else {
        None
    };
    FileStat {
        size: info.size,
        mtime,
        file_id: None,
        is_dir: info.is_directory,
        supports_seek: true,
    }
}

struct SmbOpenFile {
    reader: Arc<FileReader>,
    stat: FileStat,
}

impl PositionalFile for SmbOpenFile {
    fn stat(&self) -> FileStat {
        self.stat.clone()
    }

    fn max_read_size(&self) -> usize {
        SMB_MAX_READ_CHUNK
    }

    fn read_at(&self, offset: u64, len: usize) -> BoxFuture<'_, Result<Bytes, FsError>> {
        let reader = self.reader.clone();
        Box::pin(async move {
            let data = reader
                .read_at(offset, len as u64)
                .await
                .map_err(map_smb_err)?;
            Ok(Bytes::from(data))
        })
    }
}

impl RemoteBackend for SmbBackend {
    fn kind(&self) -> SourceKind {
        SourceKind::Smb
    }

    fn stat(&self, rel_path: &str) -> BoxFuture<'_, Result<FileStat, FsError>> {
        let smb_path = join_smb_root(&self.cfg.root, rel_path);
        Box::pin(async move {
            let mut guard = self.session.lock().await;
            if guard.is_none() || guard.as_ref().is_some_and(|s| s.client.is_disconnected()) {
                *guard = Some(self.connect_fresh().await?);
            }
            let sess = guard.as_mut().unwrap();
            let res = sess.client.stat(&mut sess.tree, &smb_path).await;
            let info = match res {
                Ok(i) => i,
                Err(e) => {
                    let fe = map_smb_err(e);
                    if fe.is_retryable() {
                        *guard = Some(self.connect_fresh().await?);
                        let sess = guard.as_mut().unwrap();
                        sess.client
                            .stat(&mut sess.tree, &smb_path)
                            .await
                            .map_err(map_smb_err)?
                    } else {
                        return Err(fe);
                    }
                }
            };
            if info.is_link() {
                return Err(FsError::Forbidden(
                    "following SMB symlinks/reparse points is disabled".into(),
                ));
            }
            Ok(info_to_stat(&info))
        })
    }

    fn open(&self, rel_path: &str) -> BoxFuture<'_, Result<OpenHandle, FsError>> {
        let smb_path = join_smb_root(&self.cfg.root, rel_path);
        Box::pin(async move {
            let mut guard = self.session.lock().await;
            if guard.is_none() || guard.as_ref().is_some_and(|s| s.client.is_disconnected()) {
                *guard = Some(self.connect_fresh().await?);
            }
            let sess = guard.as_mut().unwrap();
            let reader = match sess.client.open_file_reader(&sess.tree, &smb_path).await {
                Ok(r) => r,
                Err(e) => {
                    let fe = map_smb_err(e);
                    if fe.is_retryable() {
                        *guard = Some(self.connect_fresh().await?);
                        let sess = guard.as_mut().unwrap();
                        sess.client
                            .open_file_reader(&sess.tree, &smb_path)
                            .await
                            .map_err(map_smb_err)?
                    } else {
                        return Err(fe);
                    }
                }
            };
            let info = reader.info();
            if info.is_link() {
                return Err(FsError::Forbidden(
                    "following SMB symlinks/reparse points is disabled".into(),
                ));
            }
            let stat = info_to_stat(info);
            Ok(OpenHandle::Positional(Arc::new(SmbOpenFile {
                reader: Arc::new(reader),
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
        let smb_path = join_smb_root(&self.cfg.root, rel_path);
        let cursor = cursor.map(|s| s.to_string());
        Box::pin(async move {
            let mut guard = self.session.lock().await;
            if guard.is_none() || guard.as_ref().is_some_and(|s| s.client.is_disconnected()) {
                *guard = Some(self.connect_fresh().await?);
            }
            let sess = guard.as_mut().unwrap();
            let raw_entries = sess
                .client
                .list_directory(&mut sess.tree, &smb_path)
                .await
                .map_err(map_smb_err)?;
            let mut entries: Vec<DirEntry> = raw_entries
                .into_iter()
                .filter(|e| e.name != "." && e.name != ".." && !e.is_link())
                .map(|e| {
                    let ft = e.modified.0;
                    let mtime = if ft > 116_444_736_000_000_000 {
                        Some(((ft - 116_444_736_000_000_000) / 10_000_000) as i64)
                    } else {
                        None
                    };
                    DirEntry {
                        name: e.name,
                        is_dir: e.is_directory,
                        size: e.size,
                        mtime,
                    }
                })
                .collect();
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
