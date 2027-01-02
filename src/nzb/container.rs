//! On-demand streaming of stored entries inside 7z and zip archives backed by NZB files.
//!
//! 7z multi-volume sets are raw byte splits, so the volumes are treated as one
//! joined byte stream. Only entries stored with the Copy method (and not
//! encrypted) can be served by byte range; anything else keeps the existing
//! download-and-extract behaviour.

use super::nntp::Priority;
use super::stream::{probe_file, read_bytes_at_with_priority, NzbFileMeta};
use super::{NntpServerCfg, NzbFile};
use crate::Shared;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ContainerKind {
    SevenZ,
    Zip,
}

impl ContainerKind {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::SevenZ => "7z",
            Self::Zip => "zip",
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct ContainerEntry {
    pub name: String,
    /// Offset of the entry data in the joined archive.
    pub offset: u64,
    pub size: u64,
    pub stored: bool,
    pub encrypted: bool,
}

/// What an archive contains, used for streaming decisions and availability checks.
#[derive(Clone, Debug, Default)]
pub(super) struct ContainerInfo {
    pub entries: Vec<ContainerEntry>,
    pub solid: bool,
    pub header_encrypted: bool,
    pub nested: bool,
}

impl ContainerInfo {
    pub(super) fn encrypted(&self) -> bool {
        self.header_encrypted || self.entries.iter().any(|e| e.encrypted)
    }
}

fn is_archive_name(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    n.ends_with(".rar")
        || n.ends_with(".7z")
        || n.ends_with(".zip")
        || n.ends_with(".tar")
        || super::parser::archive_type_of(&n) == Some("rar")
}

fn describe_7z(archive: &sevenz_rust2::Archive) -> ContainerInfo {
    let mut info = ContainerInfo {
        solid: archive.is_solid,
        ..Default::default()
    };
    let sm = &archive.stream_map;
    for (i, f) in archive.files.iter().enumerate() {
        if f.is_directory || !f.has_stream {
            continue;
        }
        let Some(Some(folder_idx)) = sm.file_folder_index.get(i) else {
            continue;
        };
        let folder_idx = *folder_idx;
        let Some(folder) = archive.folders.get(folder_idx) else {
            continue;
        };
        let copy_only =
            folder.coders.len() == 1 && folder.coders[0].decompression_method_id() == [0x00];
        let encrypted = folder
            .coders
            .iter()
            .any(|c| c.decompression_method_id() == [0x06, 0xf1, 0x07, 0x01]);
        // Only a file that is the single sub-stream of its folder starts at the
        // folder's packed data.
        let first_file = sm.folder_first_file_index.get(folder_idx).copied();
        let single = folder.num_unpack_sub_streams <= 1 && first_file == Some(i);
        let pack_idx = sm
            .folder_first_pack_stream_index
            .get(folder_idx)
            .copied()
            .unwrap_or(0);
        let pack_off = sm.pack_stream_offsets.get(pack_idx).copied().unwrap_or(0);
        let pack_size = archive.pack_sizes.get(pack_idx).copied().unwrap_or(0);
        let stored = copy_only && single && pack_size == f.size;
        let name = f.name.replace('\\', "/");
        if is_archive_name(&name) {
            info.nested = true;
        }
        info.entries.push(ContainerEntry {
            name,
            offset: 32 + archive.pack_pos + pack_off,
            size: f.size,
            stored,
            encrypted,
        });
    }
    info
}

pub(super) fn parse_zip_reader<R: std::io::Read + std::io::Seek>(
    cur: R,
) -> Result<ContainerInfo, String> {
    let mut zip = zip::ZipArchive::new(cur).map_err(|e| format!("zip parse failed: {}", e))?;
    let mut info = ContainerInfo::default();
    for i in 0..zip.len() {
        let f = zip
            .by_index_raw(i)
            .map_err(|e| format!("zip entry read failed: {}", e))?;
        if f.is_dir() {
            continue;
        }
        let name = f.name().replace('\\', "/");
        if is_archive_name(&name) {
            info.nested = true;
        }
        let stored = f.compression() == zip::CompressionMethod::Stored;
        info.entries.push(ContainerEntry {
            name,
            offset: f.data_start(),
            size: f.size(),
            stored,
            encrypted: f.encrypted(),
        });
    }
    Ok(info)
}

/// Volumes of an NZB-backed archive joined into one byte stream.
#[derive(Clone)]
pub(super) struct Joined {
    pub volumes: Vec<NzbFile>,
    pub metas: Vec<Arc<NzbFileMeta>>,
    pub starts: Vec<u64>,
    pub total: u64,
}

impl Joined {
    pub(super) async fn open(
        app: &Shared,
        servers: &[NntpServerCfg],
        volumes: Vec<NzbFile>,
        affinity: Option<&Arc<std::sync::atomic::AtomicUsize>>,
    ) -> Result<Self, String> {
        let mut metas = Vec::new();
        let mut starts = Vec::new();
        let mut total = 0u64;
        for v in &volumes {
            let m = probe_file(app, servers, v, affinity).await?;
            starts.push(total);
            total += m.total_size;
            metas.push(m);
        }
        Ok(Self {
            volumes,
            metas,
            starts,
            total,
        })
    }

    pub(super) async fn read(
        &self,
        app: &Shared,
        servers: &[NntpServerCfg],
        offset: u64,
        len: usize,
        affinity: Option<&Arc<std::sync::atomic::AtomicUsize>>,
    ) -> Result<Vec<u8>, String> {
        let mut out = Vec::with_capacity(len);
        let mut pos = offset;
        let end = offset.saturating_add(len as u64).min(self.total);
        while pos < end {
            let Some(vi) = self.starts.iter().rposition(|s| *s <= pos) else {
                break;
            };
            let vol_end = self.starts[vi] + self.metas[vi].total_size;
            let chunk_end = end.min(vol_end);
            if chunk_end <= pos {
                break;
            }
            let want = (chunk_end - pos) as usize;
            let bytes = read_bytes_at_with_priority(
                app,
                servers,
                &self.volumes[vi],
                &self.metas[vi],
                pos - self.starts[vi],
                want,
                Priority::Demand,
                affinity,
            )
            .await?;
            if bytes.is_empty() {
                break;
            }
            pos += bytes.len() as u64;
            out.extend_from_slice(&bytes);
        }
        Ok(out)
    }
}

/// Pick the entry to play: fileIdx indexes the archive entries, then
/// fileMustInclude, else the largest non-sample video (else largest entry).
pub(super) fn pick_container_entry(
    entries: &[ContainerEntry],
    file_idx: Option<usize>,
    must_include: Option<&str>,
) -> Option<usize> {
    if let Some(i) = file_idx {
        if i < entries.len() {
            return Some(i);
        }
    }
    if let Some(needle) = must_include.filter(|s| !s.is_empty()) {
        let low = needle.to_ascii_lowercase();
        if let Some(p) = entries
            .iter()
            .position(|e| e.name.to_ascii_lowercase().contains(&low))
        {
            return Some(p);
        }
    }
    if let Some((p, _)) = entries
        .iter()
        .enumerate()
        .filter(|(_, e)| {
            super::parser::is_video(&e.name) && !super::parser::has_sample_token(&e.name)
        })
        .max_by_key(|(_, e)| e.size)
    {
        return Some(p);
    }
    if let Some((p, _)) = entries
        .iter()
        .enumerate()
        .filter(|(_, e)| {
            super::parser::is_disc_image(&e.name) && !super::parser::has_sample_token(&e.name)
        })
        .max_by_key(|(_, e)| e.size)
    {
        return Some(p);
    }
    entries
        .iter()
        .enumerate()
        .filter(|(_, e)| !super::parser::has_sample_token(&e.name))
        .max_by_key(|(_, e)| e.size)
        .map(|(p, _)| p)
}

/// Blocking Read+Seek view of a joined archive for header parsing. Reads are
/// served from fetched chunks, so only the bytes the parser touches are fetched.
pub(super) struct BlockingJoined {
    joined: Joined,
    app: Shared,
    servers: Vec<NntpServerCfg>,
    affinity: Option<Arc<std::sync::atomic::AtomicUsize>>,
    handle: tokio::runtime::Handle,
    pos: u64,
    chunks: std::collections::HashMap<u64, Vec<u8>>,
}

const CHUNK: u64 = 256 * 1024;

impl BlockingJoined {
    pub(super) fn new(
        joined: Joined,
        app: Shared,
        servers: Vec<NntpServerCfg>,
        affinity: Option<Arc<std::sync::atomic::AtomicUsize>>,
    ) -> Self {
        Self {
            joined,
            app,
            servers,
            affinity,
            handle: tokio::runtime::Handle::current(),
            pos: 0,
            chunks: std::collections::HashMap::new(),
        }
    }
}

impl std::io::Read for BlockingJoined {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.pos >= self.joined.total || buf.is_empty() {
            return Ok(0);
        }
        let idx = self.pos / CHUNK;
        if !self.chunks.contains_key(&idx) {
            let start = idx * CHUNK;
            let len = CHUNK.min(self.joined.total - start) as usize;
            let data = self
                .handle
                .block_on(self.joined.read(
                    &self.app,
                    &self.servers,
                    start,
                    len,
                    self.affinity.as_ref(),
                ))
                .map_err(std::io::Error::other)?;
            self.chunks.insert(idx, data);
        }
        let chunk = &self.chunks[&idx];
        let off = (self.pos - idx * CHUNK) as usize;
        if off >= chunk.len() {
            return Ok(0);
        }
        let n = buf.len().min(chunk.len() - off);
        buf[..n].copy_from_slice(&chunk[off..off + n]);
        self.pos += n as u64;
        Ok(n)
    }
}

impl std::io::Seek for BlockingJoined {
    fn seek(&mut self, from: std::io::SeekFrom) -> std::io::Result<u64> {
        use std::io::SeekFrom;
        let new = match from {
            SeekFrom::Start(p) => p as i128,
            SeekFrom::End(d) => self.joined.total as i128 + d as i128,
            SeekFrom::Current(d) => self.pos as i128 + d as i128,
        };
        if new < 0 {
            return Err(std::io::Error::other("seek before start"));
        }
        self.pos = new as u64;
        Ok(self.pos)
    }
}

pub(super) fn parse_7z_reader<R: std::io::Read + std::io::Seek>(
    cur: &mut R,
) -> Result<ContainerInfo, String> {
    let archive = sevenz_rust2::Archive::read(cur, &[]).map_err(|e| match e {
        sevenz_rust2::Error::PasswordRequired => "encrypted 7z headers".to_string(),
        other => format!("7z header parse failed: {}", other),
    })?;
    Ok(describe_7z(&archive))
}
