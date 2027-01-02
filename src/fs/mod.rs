//! Unified read-only remote-file streaming layer (FTP/FTPS, SFTP, SMB, NFS).
//!
//! Exposes named sources configured in a private JSON file at `/fs/:source/*path`
//! with full HTTP Range (206/416), HEAD, pooled sessions, a dedicated 64 MiB
//! single-flight memory block cache, and pipelined adaptive readahead.
//!
//! FFmpeg/HLS reads from `/fs/:source/*path` over loopback HTTP using the same
//! token/loopback pattern as other routes, so the bundled ffmpeg needs no extra protocols.

pub mod cache;
pub mod config;
pub mod ftp;
#[cfg(feature = "fs-nfs")]
pub mod nfs;
pub mod path;
pub mod readahead;
#[cfg(feature = "fs-sftp")]
pub mod sftp;
#[cfg(feature = "fs-smb")]
pub mod smb;

use crate::{archives::parse_byte_range, Shared};
use axum::{
    body::Body,
    extract::{Path as AxPath, State},
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use cache::{FsBlockCache, DEFAULT_FS_CACHE_BYTES, FS_BLOCK_SIZE};
use config::{load_sources_file, SourceConfig, SourceKind};
use futures_util::Stream;
use path::{mime_for_path, normalize_rel_path, validate_source_name};
use readahead::spawn_positional_range_stream;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Semaphore};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type BoxByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, io::Error>> + Send + 'static>>;

const STAT_CACHE_TTL: Duration = Duration::from_secs(5);
const GLOBAL_READAHEAD_MAX_BLOCKS: usize = (64 * 1024 * 1024) / (FS_BLOCK_SIZE as usize);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileStat {
    pub size: u64,
    pub mtime: Option<i64>,
    pub file_id: Option<String>,
    pub is_dir: bool,
    pub supports_seek: bool,
}

#[derive(Clone, Debug)]
pub struct DirEntry {
    pub name: String,
    pub is_dir: bool,
    pub size: u64,
    pub mtime: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct ListPage {
    pub entries: Vec<DirEntry>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug)]
pub enum FsError {
    NotFound(String),
    InvalidPath(String),
    Forbidden(String),
    Unsupported(String),
    Io(String),
}

impl FsError {
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Io(_))
    }

    pub fn into_response(self) -> Response {
        match self {
            Self::NotFound(m) => (StatusCode::NOT_FOUND, m).into_response(),
            Self::InvalidPath(m) => (StatusCode::BAD_REQUEST, m).into_response(),
            Self::Forbidden(m) => (StatusCode::FORBIDDEN, m).into_response(),
            Self::Unsupported(m) => (StatusCode::NOT_IMPLEMENTED, m).into_response(),
            Self::Io(m) => (StatusCode::BAD_GATEWAY, m).into_response(),
        }
    }
}

impl fmt::Display for FsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(m)
            | Self::InvalidPath(m)
            | Self::Forbidden(m)
            | Self::Unsupported(m)
            | Self::Io(m) => f.write_str(m),
        }
    }
}

pub trait PositionalFile: Send + Sync {
    fn stat(&self) -> FileStat;
    fn max_read_size(&self) -> usize;
    fn read_at(&self, offset: u64, len: usize) -> BoxFuture<'_, Result<Bytes, FsError>>;
}

pub trait StreamFile: Send + Sync {
    fn stat(&self) -> FileStat;
    fn open_stream(
        &self,
        offset: u64,
        end_inclusive: u64,
    ) -> BoxFuture<'_, Result<BoxByteStream, FsError>>;
}

#[derive(Clone)]
pub enum OpenHandle {
    #[cfg_attr(
        not(any(feature = "fs-sftp", feature = "fs-smb", feature = "fs-nfs")),
        allow(dead_code)
    )]
    Positional(Arc<dyn PositionalFile>),
    Stream(Arc<dyn StreamFile>),
}

impl OpenHandle {
    pub fn stat(&self) -> FileStat {
        match self {
            Self::Positional(p) => p.stat(),
            Self::Stream(s) => s.stat(),
        }
    }
}

pub trait RemoteBackend: Send + Sync {
    #[allow(dead_code)]
    fn kind(&self) -> SourceKind;
    fn stat(&self, rel_path: &str) -> BoxFuture<'_, Result<FileStat, FsError>>;
    fn open(&self, rel_path: &str) -> BoxFuture<'_, Result<OpenHandle, FsError>>;
    fn list(
        &self,
        rel_path: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> BoxFuture<'_, Result<ListPage, FsError>>;
}

struct StatCacheEntry {
    stat: FileStat,
    fetched_at: Instant,
}

struct SourceEntry {
    cfg: SourceConfig,
    backend: Arc<dyn RemoteBackend>,
}

pub struct FsManager {
    sources: HashMap<String, SourceEntry>,
    cache: Arc<FsBlockCache>,
    stat_cache: Mutex<HashMap<(String, String), StatCacheEntry>>,
    global_readahead_budget: Arc<Semaphore>,
}

fn build_backend(cfg: &SourceConfig) -> Result<Arc<dyn RemoteBackend>, String> {
    match cfg.kind {
        SourceKind::Ftp | SourceKind::Ftps => {
            #[cfg(feature = "fs-ftp")]
            {
                Ok(Arc::new(ftp::FtpBackend::new(cfg.clone())))
            }
            #[cfg(not(feature = "fs-ftp"))]
            {
                Err("FTP/FTPS support disabled at compile time (feature fs-ftp)".into())
            }
        }
        SourceKind::Sftp => {
            #[cfg(feature = "fs-sftp")]
            {
                Ok(Arc::new(sftp::SftpBackend::new(cfg.clone())))
            }
            #[cfg(not(feature = "fs-sftp"))]
            {
                Err("SFTP support disabled at compile time (feature fs-sftp)".into())
            }
        }
        SourceKind::Smb => {
            #[cfg(feature = "fs-smb")]
            {
                Ok(Arc::new(smb::SmbBackend::new(cfg.clone())))
            }
            #[cfg(not(feature = "fs-smb"))]
            {
                Err("SMB support disabled at compile time (feature fs-smb)".into())
            }
        }
        SourceKind::Nfs => {
            #[cfg(feature = "fs-nfs")]
            {
                Ok(Arc::new(nfs::NfsBackend::new(cfg.clone())))
            }
            #[cfg(not(feature = "fs-nfs"))]
            {
                Err("NFS support disabled at compile time (feature fs-nfs)".into())
            }
        }
    }
}

impl FsManager {
    pub fn empty() -> Arc<Self> {
        Self::from_configs(HashMap::new(), DEFAULT_FS_CACHE_BYTES)
    }

    pub fn from_env() -> Arc<Self> {
        let cache_bytes = crate::config::env_or("STREMIO_RS_FS_CACHE_MB", "64")
            .parse::<usize>()
            .map(|mb| mb.saturating_mul(1024 * 1024))
            .unwrap_or(DEFAULT_FS_CACHE_BYTES);
        let file = crate::config::env_or("STREMIO_RS_FS_SOURCES_FILE", "");
        if file.is_empty() {
            return Self::from_configs(HashMap::new(), cache_bytes);
        }
        match load_sources_file(&PathBuf::from(&file)) {
            Ok(cfgs) => {
                crate::log(&format!(
                    "remote-fs: loaded {} named source(s) from {}",
                    cfgs.len(),
                    file
                ));
                Self::from_configs(cfgs, cache_bytes)
            }
            Err(e) => {
                crate::util::log_warn(&format!("remote-fs: {}", e));
                Self::from_configs(HashMap::new(), cache_bytes)
            }
        }
    }

    pub fn from_configs(configs: HashMap<String, SourceConfig>, cache_bytes: usize) -> Arc<Self> {
        let mut sources = HashMap::with_capacity(configs.len());
        for (name, cfg) in configs {
            match build_backend(&cfg) {
                Ok(backend) => {
                    sources.insert(name, SourceEntry { cfg, backend });
                }
                Err(e) => {
                    crate::util::log_warn(&format!("remote-fs: skipping source '{}': {}", name, e));
                }
            }
        }
        Arc::new(Self {
            sources,
            cache: FsBlockCache::new(cache_bytes),
            stat_cache: Mutex::new(HashMap::new()),
            global_readahead_budget: Arc::new(Semaphore::new(GLOBAL_READAHEAD_MAX_BLOCKS)),
        })
    }

    pub fn source_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.sources.keys().cloned().collect();
        names.sort();
        names
    }

    pub fn cache(&self) -> &Arc<FsBlockCache> {
        &self.cache
    }

    pub async fn stat(&self, source: &str, raw_path: &str) -> Result<(FileStat, String), FsError> {
        validate_source_name(source).map_err(FsError::InvalidPath)?;
        let entry = self
            .sources
            .get(source)
            .ok_or_else(|| FsError::NotFound(format!("unknown source '{}'", source)))?;
        let rel = normalize_rel_path(raw_path, entry.cfg.kind == SourceKind::Smb)
            .map_err(FsError::InvalidPath)?;
        let key = (source.to_string(), rel.clone());
        {
            let guard = self.stat_cache.lock().await;
            if let Some(cached) = guard.get(&key) {
                if cached.fetched_at.elapsed() < STAT_CACHE_TTL {
                    return Ok((cached.stat.clone(), rel));
                }
            }
        }
        let st = entry.backend.stat(&rel).await?;
        {
            let mut guard = self.stat_cache.lock().await;
            if guard.len() > 256 {
                guard.retain(|_, v| v.fetched_at.elapsed() < STAT_CACHE_TTL);
            }
            guard.insert(
                key,
                StatCacheEntry {
                    stat: st.clone(),
                    fetched_at: Instant::now(),
                },
            );
        }
        Ok((st, rel))
    }

    pub async fn list(
        &self,
        source: &str,
        raw_path: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<ListPage, FsError> {
        validate_source_name(source).map_err(FsError::InvalidPath)?;
        let entry = self
            .sources
            .get(source)
            .ok_or_else(|| FsError::NotFound(format!("unknown source '{}'", source)))?;
        let rel = path::normalize_dir_path(raw_path, entry.cfg.kind == SourceKind::Smb)
            .map_err(FsError::InvalidPath)?;
        entry.backend.list(&rel, cursor, limit.clamp(1, 500)).await
    }
}

/// HTTP handler for `GET/HEAD /fs/:source/*path`.
pub async fn fs_stream(
    State(app): State<Shared>,
    AxPath((source, raw_path)): AxPath<(String, String)>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = validate_source_name(&source) {
        return FsError::InvalidPath(e).into_response();
    }
    let Some(entry) = app.fs.sources.get(&source) else {
        return FsError::NotFound(format!("unknown fs source '{}'", source)).into_response();
    };
    let rel_path = match normalize_rel_path(&raw_path, entry.cfg.kind == SourceKind::Smb) {
        Ok(p) => p,
        Err(e) => return FsError::InvalidPath(e).into_response(),
    };
    let mime = mime_for_path(&rel_path);

    if method == Method::HEAD {
        let stat = match app.fs.stat(&source, &raw_path).await {
            Ok((st, _)) => st,
            Err(e) => return e.into_response(),
        };
        if stat.is_dir {
            return FsError::InvalidPath("cannot stream a directory".into()).into_response();
        }
        return Response::builder()
            .status(StatusCode::OK)
            .header(
                header::ACCEPT_RANGES,
                if stat.supports_seek { "bytes" } else { "none" },
            )
            .header(header::CONTENT_LENGTH, stat.size.to_string())
            .header(header::CONTENT_TYPE, mime)
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }

    let handle = match entry.backend.open(&rel_path).await {
        Ok(h) => h,
        Err(e) => return e.into_response(),
    };
    let stat = handle.stat();
    if stat.is_dir {
        return FsError::InvalidPath("cannot stream a directory".into()).into_response();
    }

    let range_hdr = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let (status, start, end, is_bounded_probe) = if let Some(rh) = range_hdr {
        if !stat.supports_seek
            && rh != "bytes=0-"
            && rh != format!("bytes=0-{}", stat.size.saturating_sub(1))
        {
            return (StatusCode::METHOD_NOT_ALLOWED, "").into_response();
        }
        match parse_byte_range(rh, stat.size) {
            Some((s, e)) => {
                let bounded = !rh.trim().ends_with('-');
                (StatusCode::PARTIAL_CONTENT, s, e, bounded)
            }
            None => {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::CONTENT_RANGE, format!("bytes */{}", stat.size))
                    .body(Body::empty())
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
            }
        }
    } else {
        (StatusCode::OK, 0, stat.size.saturating_sub(1), false)
    };

    let len = if stat.size == 0 {
        0
    } else {
        end.saturating_sub(start).saturating_add(1)
    };

    let body = if len == 0 {
        Body::empty()
    } else {
        match handle {
            OpenHandle::Positional(pos) => {
                let stream = spawn_positional_range_stream(
                    entry.backend.clone(),
                    source.clone(),
                    rel_path.clone(),
                    stat.clone(),
                    pos,
                    app.fs.cache.clone(),
                    app.fs.global_readahead_budget.clone(),
                    start,
                    end,
                    is_bounded_probe,
                );
                Body::from_stream(stream)
            }
            OpenHandle::Stream(sf) => match sf.open_stream(start, end).await {
                Ok(stream) => Body::from_stream(stream),
                Err(e) => return e.into_response(),
            },
        }
    };

    let mut b = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, mime)
        .header(header::CONTENT_LENGTH, len.to_string())
        .header(
            header::ACCEPT_RANGES,
            if stat.supports_seek { "bytes" } else { "none" },
        );
    if status == StatusCode::PARTIAL_CONTENT {
        b = b.header(
            header::CONTENT_RANGE,
            format!("bytes {}-{}/{}", start, end, stat.size),
        );
    }
    b.body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
