//! Pooled multiplexed NFSv3 / NFSv4.1 backend using `JayTsu-sh/nfs-rs`.
//!
//! - Reuses a single multiplexed `Arc<Box<dyn Mount>>` per source (all RPCs share one TCP conn).
//! - Defaults to `noresvport=true` so unprivileged Docker containers work without extra caps.
//! - Rejects symlinks (NFS file type 5) to prevent escaping the configured export root.

use super::config::{SourceConfig, SourceKind};
use super::{
    BoxFuture, DirEntry, FileStat, FsError, ListPage, OpenHandle, PositionalFile, RemoteBackend,
};
use bytes::Bytes;
use futures_util::StreamExt;
use nfs_rs::{parse_url_and_mount, Attr, Mount, OPEN_READ};
use std::sync::Arc;
use tokio::sync::Mutex;

const NFS_MAX_READ_CHUNK: usize = 256 * 1024;
const NFS_FTYPE_DIR: u32 = 2;
const NFS_FTYPE_LNK: u32 = 5;

pub struct NfsBackend {
    cfg: SourceConfig,
    mount: Mutex<Option<Arc<Box<dyn Mount>>>>,
}

impl NfsBackend {
    pub fn new(cfg: SourceConfig) -> Self {
        Self {
            cfg,
            mount: Mutex::new(None),
        }
    }

    fn export_rel_path(&self, rel_path: &str) -> String {
        let r = self.cfg.root.trim_matches('/');
        let p = rel_path.trim_matches('/');
        match (r.is_empty(), p.is_empty()) {
            (true, true) => String::new(),
            (true, false) => p.to_string(),
            (false, true) => r.to_string(),
            (false, false) => format!("{}/{}", r, p),
        }
    }

    async fn get_mount(&self) -> Result<Arc<Box<dyn Mount>>, FsError> {
        let mut guard = self.mount.lock().await;
        if let Some(ref m) = *guard {
            return Ok(m.clone());
        }
        let export = self
            .cfg
            .export
            .as_deref()
            .ok_or_else(|| FsError::InvalidPath("NFS source missing export".into()))?;
        let export_clean = if export.starts_with('/') {
            export.to_string()
        } else {
            format!("/{}", export)
        };
        let mut url = format!(
            "nfs://{}:{}{}?version={}&uid={}&gid={}&noresvport={}",
            self.cfg.host,
            self.cfg.port,
            export_clean,
            self.cfg.nfs_version,
            self.cfg.uid,
            self.cfg.gid,
            self.cfg.noresvport
        );
        if let Some(mp) = self.cfg.mountport {
            url.push_str(&format!("&mountport={}", mp));
        }
        let m = parse_url_and_mount(&url).await.map_err(map_nfs_err)?;
        let arc = Arc::new(m);
        *guard = Some(arc.clone());
        Ok(arc)
    }

    async fn invalidate(&self, failed: &Arc<Box<dyn Mount>>) {
        let mut guard = self.mount.lock().await;
        if let Some(ref cur) = *guard {
            if Arc::ptr_eq(cur, failed) {
                *guard = None;
            }
        }
    }
}

fn map_nfs_err(e: impl std::fmt::Display) -> FsError {
    let msg = e.to_string();
    let lower = msg.to_ascii_lowercase();
    if lower.contains("noent") || lower.contains("not found") || lower.contains("no such file") {
        FsError::NotFound(format!("nfs not found: {}", msg))
    } else if lower.contains("acces") || lower.contains("perm") {
        FsError::Forbidden(format!("nfs permission denied: {}", msg))
    } else {
        FsError::Io(format!("nfs error: {}", msg))
    }
}

fn attr_to_stat(attr: &Attr) -> Result<FileStat, FsError> {
    if attr.type_ == NFS_FTYPE_LNK {
        return Err(FsError::Forbidden(
            "following NFS symlinks is disabled".into(),
        ));
    }
    Ok(FileStat {
        size: attr.filesize,
        mtime: Some(attr.mtime.seconds as i64),
        file_id: Some(attr.fileid.to_string()),
        is_dir: attr.type_ == NFS_FTYPE_DIR,
        supports_seek: true,
    })
}

struct NfsOpenFile {
    mount: Arc<Box<dyn Mount>>,
    fh: Bytes,
    stat: FileStat,
}

impl Drop for NfsOpenFile {
    fn drop(&mut self) {
        let mount = self.mount.clone();
        let fh = self.fh.clone();
        tokio::spawn(async move {
            let _ = mount.close(fh).await;
        });
    }
}

impl PositionalFile for NfsOpenFile {
    fn stat(&self) -> FileStat {
        self.stat.clone()
    }

    fn max_read_size(&self) -> usize {
        NFS_MAX_READ_CHUNK
    }

    fn read_at(&self, offset: u64, len: usize) -> BoxFuture<'_, Result<Bytes, FsError>> {
        let mount = self.mount.clone();
        let fh = self.fh.clone();
        Box::pin(async move {
            mount
                .read(fh, offset, len as u32)
                .await
                .map_err(map_nfs_err)
        })
    }
}

impl RemoteBackend for NfsBackend {
    fn kind(&self) -> SourceKind {
        SourceKind::Nfs
    }

    fn stat(&self, rel_path: &str) -> BoxFuture<'_, Result<FileStat, FsError>> {
        let p = self.export_rel_path(rel_path);
        Box::pin(async move {
            let mount = self.get_mount().await?;
            match mount.getattr_path(p.as_bytes()).await {
                Ok(attr) => attr_to_stat(&attr),
                Err(e) => {
                    let fe = map_nfs_err(e);
                    if fe.is_retryable() {
                        self.invalidate(&mount).await;
                    }
                    Err(fe)
                }
            }
        })
    }

    fn open(&self, rel_path: &str) -> BoxFuture<'_, Result<OpenHandle, FsError>> {
        let p = self.export_rel_path(rel_path);
        Box::pin(async move {
            let mount = self.get_mount().await?;
            let obj = match mount.open_path(p.as_bytes(), OPEN_READ).await {
                Ok(o) => o,
                Err(e) => {
                    let fe = map_nfs_err(e);
                    if fe.is_retryable() {
                        self.invalidate(&mount).await;
                    }
                    return Err(fe);
                }
            };
            let attr = match obj.attr {
                Some(a) => a,
                None => mount.getattr(obj.fh.clone()).await.map_err(map_nfs_err)?,
            };
            let stat = attr_to_stat(&attr)?;
            Ok(OpenHandle::Positional(Arc::new(NfsOpenFile {
                mount,
                fh: obj.fh,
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
        let p = self.export_rel_path(rel_path);
        let cursor = cursor.map(|s| s.to_string());
        Box::pin(async move {
            let mount = self.get_mount().await?;
            let mut stream = mount
                .readdirplus_path(p.as_bytes())
                .await
                .map_err(map_nfs_err)?;
            let mut entries = Vec::new();
            while let Some(item) = stream.next().await {
                let entry = item.map_err(map_nfs_err)?;
                let name = String::from_utf8_lossy(&entry.file_name).into_owned();
                if name == "." || name == ".." {
                    continue;
                }
                if let Some(ref attr) = entry.attr {
                    if attr.type_ == NFS_FTYPE_LNK {
                        continue;
                    }
                    entries.push(DirEntry {
                        name,
                        is_dir: attr.type_ == NFS_FTYPE_DIR,
                        size: attr.filesize,
                        mtime: Some(attr.mtime.seconds as i64),
                    });
                } else {
                    entries.push(DirEntry {
                        name,
                        is_dir: false,
                        size: 0,
                        mtime: None,
                    });
                }
            }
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
