//! Pure-Rust on-demand streamer for stored (uncompressed, unencrypted)
//! single- and multi-volume RAR4 and RAR5 archives over NZB/NNTP.

use super::nntp::Priority;
use super::parser::{has_sample_token, is_disc_image, is_video};
use super::stream::{
    probe_file, probe_file_with_priority, read_bytes_at, read_bytes_at_with_priority,
    read_chunk_at, NzbFileMeta,
};
use super::{NntpServerCfg, NzbFile};
use crate::Shared;
use axum::body::{Body, Bytes};
use futures_util::future::FutureExt;
use futures_util::stream;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use tokio::sync::RwLock;

const RAR4_SIG: &[u8; 7] = b"Rar!\x1a\x07\x00";
const RAR5_SIG: &[u8; 8] = b"Rar!\x1a\x07\x01\x00";
const HEADER_PROBE_BYTES: usize = 64 * 1024;
/// Pre-fetch the next RAR volume header once within this distance of the boundary.
const NEXT_VOL_PREFETCH_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RarFormat {
    Rar4,
    Rar5,
}

#[derive(Clone, Debug)]
pub(super) struct RarFileEntry {
    pub(super) name: String,
    pub(super) data_offset: u64,
    pub(super) pack_size: u64,
    pub(super) unp_size: u64,
    pub(super) stored: bool,
    pub(super) encrypted: bool,
    #[allow(dead_code)]
    pub(super) split_before: bool,
    pub(super) split_after: bool,
}

#[derive(Clone, Debug)]
struct VolumeSlice {
    meta: Arc<NzbFileMeta>,
    data_offset: u64,
    pack_size: u64,
}

pub struct RarArchive {
    pub inner_name: String,
    pub total_size: u64,
    format: RarFormat,
    volumes: Vec<NzbFile>,
    slices: RwLock<Vec<Option<VolumeSlice>>>,
    vol1_pack: RwLock<Option<u64>>,
    /// Header facts per volume, filled as volumes are read.
    infos: RwLock<Vec<Option<VolumeInfo>>>,
    /// Full-set completeness check, run once before data past volume 0 is served.
    verified: tokio::sync::Mutex<Option<Result<(), String>>>,
    /// Set names/order came from headers rather than file names.
    pub obfuscated: std::sync::atomic::AtomicBool,
}

#[derive(Debug)]
pub enum RarProbeError {
    NotRar(String),
    Unsupported(String),
    CompressedDisc(String),
    /// The volume set is missing volumes or out of order.
    Incomplete(String),
    Io(String),
}

impl std::fmt::Display for RarProbeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotRar(s)
            | Self::Unsupported(s)
            | Self::CompressedDisc(s)
            | Self::Incomplete(s)
            | Self::Io(s) => {
                write!(f, "{}", s)
            }
        }
    }
}

fn read_u16_le(b: &[u8], off: usize) -> Option<u16> {
    Some(u16::from_le_bytes(b.get(off..off + 2)?.try_into().ok()?))
}

fn read_u32_le(b: &[u8], off: usize) -> Option<u32> {
    Some(u32::from_le_bytes(b.get(off..off + 4)?.try_into().ok()?))
}

fn read_vint(b: &[u8], pos: &mut usize) -> Option<u64> {
    let mut val = 0u64;
    let mut shift = 0u32;
    for _ in 0..10 {
        let byte = *b.get(*pos)?;
        *pos += 1;
        val |= ((byte & 0x7f) as u64).checked_shl(shift)?;
        if byte & 0x80 == 0 {
            return Some(val);
        }
        shift += 7;
    }
    None
}

fn parse_rar4_headers(buf: &[u8]) -> Result<Vec<RarFileEntry>, RarProbeError> {
    if buf.len() < RAR4_SIG.len() || &buf[..7] != RAR4_SIG {
        return Err(RarProbeError::NotRar("missing RAR4 signature".into()));
    }
    let mut pos = 7usize;
    let mut entries = Vec::new();
    while pos + 7 <= buf.len() {
        let head_type = buf[pos + 2];
        let head_flags = read_u16_le(buf, pos + 3).unwrap_or(0);
        let head_size = read_u16_le(buf, pos + 5).unwrap_or(0) as usize;
        if head_size < 7 {
            break;
        }
        let add_size = if (head_flags & 0x8000 != 0) || head_type == 0x74 {
            read_u32_le(buf, pos + 7).unwrap_or(0) as u64
        } else {
            0
        };
        if head_type == 0x73 && (head_flags & 0x0080 != 0) {
            return Err(RarProbeError::Unsupported(
                "encrypted RAR4 headers cannot be streamed on demand".into(),
            ));
        }
        if head_type == 0x74 {
            if pos + 32 > buf.len() || pos + head_size > buf.len() {
                break;
            }
            let pack_lo = read_u32_le(buf, pos + 7).unwrap_or(0) as u64;
            let unp_lo = read_u32_le(buf, pos + 11).unwrap_or(0) as u64;
            let method = buf[pos + 25];
            let name_len = read_u16_le(buf, pos + 26).unwrap_or(0) as usize;
            let is_large = (head_flags & 0x0100) != 0;
            let (pack_size, unp_size, name_off) = if is_large {
                if pos + 40 > buf.len() {
                    break;
                }
                let pack_hi = read_u32_le(buf, pos + 32).unwrap_or(0) as u64;
                let unp_hi = read_u32_le(buf, pos + 36).unwrap_or(0) as u64;
                (pack_lo | (pack_hi << 32), unp_lo | (unp_hi << 32), pos + 40)
            } else {
                (pack_lo, unp_lo, pos + 32)
            };
            let name_end = (name_off + name_len).min(pos + head_size).min(buf.len());
            let raw_name = &buf[name_off..name_end];
            // Strip optional UTF-8 tail after NUL if LHD_UNICODE is set.
            let name_bytes = raw_name.split(|&c| c == 0).next().unwrap_or(raw_name);
            let name = String::from_utf8_lossy(name_bytes)
                .replace('\\', "/")
                .rsplit('/')
                .next()
                .unwrap_or("video.mkv")
                .to_string();
            let is_dir = (head_flags & 0x00e0) == 0x00e0;
            if !is_dir {
                entries.push(RarFileEntry {
                    name,
                    data_offset: (pos + head_size) as u64,
                    pack_size,
                    unp_size,
                    stored: method == 0x30,
                    encrypted: (head_flags & 0x0004) != 0,
                    split_before: (head_flags & 0x0001) != 0,
                    split_after: (head_flags & 0x0002) != 0,
                });
            }
            let next = (pos as u64)
                .saturating_add(head_size as u64)
                .saturating_add(pack_size);
            if next >= buf.len() as u64 {
                break;
            }
            pos = next as usize;
            continue;
        }
        if head_type == 0x7b {
            break;
        }
        let next = (pos as u64)
            .saturating_add(head_size as u64)
            .saturating_add(add_size);
        if next >= buf.len() as u64 {
            break;
        }
        pos = next as usize;
    }
    Ok(entries)
}

fn parse_rar5_headers(buf: &[u8]) -> Result<Vec<RarFileEntry>, RarProbeError> {
    if buf.len() < RAR5_SIG.len() || &buf[..8] != RAR5_SIG {
        return Err(RarProbeError::NotRar("missing RAR5 signature".into()));
    }
    let mut pos = 8usize;
    let mut entries = Vec::new();
    while pos + 6 <= buf.len() {
        let _crc = read_u32_le(buf, pos);
        let mut p = pos + 4;
        let Some(head_size) = read_vint(buf, &mut p) else {
            break;
        };
        let header_body_start = p;
        let header_end = header_body_start.saturating_add(head_size as usize);
        if header_end > buf.len() {
            break;
        }
        let Some(head_type) = read_vint(buf, &mut p) else {
            break;
        };
        let Some(head_flags) = read_vint(buf, &mut p) else {
            break;
        };
        let extra_size = if head_flags & 0x01 != 0 {
            read_vint(buf, &mut p).unwrap_or(0) as usize
        } else {
            0
        };
        let data_size = if head_flags & 0x02 != 0 {
            read_vint(buf, &mut p).unwrap_or(0)
        } else {
            0
        };

        if head_type == 4 {
            return Err(RarProbeError::Unsupported(
                "encrypted RAR5 archive cannot be streamed on demand".into(),
            ));
        }
        if head_type == 5 {
            break;
        }
        if head_type == 2 {
            let Some(file_flags) = read_vint(buf, &mut p) else {
                break;
            };
            let Some(unp_size) = read_vint(buf, &mut p) else {
                break;
            };
            let _attrs = read_vint(buf, &mut p);
            if file_flags & 0x02 != 0 {
                p = p.saturating_add(4); // mtime
            }
            if file_flags & 0x04 != 0 {
                p = p.saturating_add(4); // data crc32
            }
            let Some(comp_info) = read_vint(buf, &mut p) else {
                break;
            };
            let _host_os = read_vint(buf, &mut p);
            let Some(name_len) = read_vint(buf, &mut p) else {
                break;
            };
            let name_end = p.saturating_add(name_len as usize).min(header_end);
            let name = String::from_utf8_lossy(&buf[p..name_end])
                .replace('\\', "/")
                .rsplit('/')
                .next()
                .unwrap_or("video.mkv")
                .to_string();

            // Check extra area for encryption record (type 0x01).
            let mut encrypted = false;
            if extra_size > 0 && header_end >= extra_size {
                let mut ep = header_end - extra_size;
                while ep < header_end {
                    let Some(rec_size) = read_vint(buf, &mut ep) else {
                        break;
                    };
                    let rec_end = ep.saturating_add(rec_size as usize).min(header_end);
                    if let Some(rec_type) = read_vint(buf, &mut ep) {
                        if rec_type == 0x01 {
                            encrypted = true;
                        }
                    }
                    ep = rec_end;
                }
            }

            let method = (comp_info >> 7) & 0x07;
            let is_dir = (file_flags & 0x01) != 0;
            if !is_dir {
                entries.push(RarFileEntry {
                    name,
                    data_offset: header_end as u64,
                    pack_size: data_size,
                    unp_size,
                    stored: method == 0,
                    encrypted,
                    split_before: (head_flags & 0x08) != 0,
                    split_after: (head_flags & 0x10) != 0,
                });
            }
        }
        let next = (header_end as u64).saturating_add(data_size);
        if next >= buf.len() as u64 {
            break;
        }
        pos = next as usize;
    }
    Ok(entries)
}

/// Archive-level facts read from one volume's leading headers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct VolumeInfo {
    /// 0-based volume number from the RAR5 main header (None for the first volume).
    pub number: Option<u64>,
    /// True when the header marks this as the first volume of a set.
    pub first: bool,
    /// True when the archive is marked solid.
    pub solid: bool,
    /// True when the main header marks the archive as a volume.
    pub is_volume: bool,
}

#[derive(Clone, Debug)]
pub(super) struct VolumeHeaders {
    pub format: RarFormat,
    pub entries: Vec<RarFileEntry>,
    pub info: VolumeInfo,
}

fn rar4_volume_info(buf: &[u8]) -> VolumeInfo {
    let mut info = VolumeInfo {
        first: true,
        ..Default::default()
    };
    let mut pos = 7usize;
    while pos + 7 <= buf.len() {
        let head_type = buf[pos + 2];
        let head_flags = read_u16_le(buf, pos + 3).unwrap_or(0);
        let head_size = read_u16_le(buf, pos + 5).unwrap_or(0) as usize;
        if head_size < 7 {
            break;
        }
        if head_type == 0x73 {
            info.is_volume = head_flags & 0x0001 != 0;
            info.solid = head_flags & 0x0008 != 0;
            // RAR4 stores no volume number; only the first-volume flag (0x0100).
            info.first = !info.is_volume || head_flags & 0x0100 != 0;
            return info;
        }
        let add_size = if head_flags & 0x8000 != 0 {
            read_u32_le(buf, pos + 7).unwrap_or(0) as u64
        } else {
            0
        };
        pos = (pos as u64 + head_size as u64 + add_size) as usize;
    }
    info
}

fn rar5_volume_info(buf: &[u8]) -> VolumeInfo {
    let mut info = VolumeInfo {
        first: true,
        ..Default::default()
    };
    let mut pos = 8usize;
    while pos + 6 <= buf.len() {
        let mut p = pos + 4;
        let Some(head_size) = read_vint(buf, &mut p) else {
            break;
        };
        let header_end = p.saturating_add(head_size as usize);
        if header_end > buf.len() {
            break;
        }
        let Some(head_type) = read_vint(buf, &mut p) else {
            break;
        };
        let Some(head_flags) = read_vint(buf, &mut p) else {
            break;
        };
        if head_flags & 0x01 != 0 {
            let _ = read_vint(buf, &mut p);
        }
        let data_size = if head_flags & 0x02 != 0 {
            read_vint(buf, &mut p).unwrap_or(0)
        } else {
            0
        };
        if head_type == 1 {
            let archive_flags = read_vint(buf, &mut p).unwrap_or(0);
            info.is_volume = archive_flags & 0x0001 != 0;
            info.solid = archive_flags & 0x0004 != 0;
            if archive_flags & 0x0002 != 0 {
                info.number = read_vint(buf, &mut p);
                info.first = info.number == Some(0);
            } else {
                info.number = None;
                info.first = true;
            }
            return info;
        }
        if head_type == 4 || head_type == 5 {
            break;
        }
        pos = (header_end as u64).saturating_add(data_size) as usize;
    }
    info
}

pub(super) fn parse_volume(buf: &[u8]) -> Result<VolumeHeaders, RarProbeError> {
    if buf.len() >= RAR5_SIG.len() && &buf[..8] == RAR5_SIG {
        Ok(VolumeHeaders {
            format: RarFormat::Rar5,
            entries: parse_rar5_headers(buf)?,
            info: rar5_volume_info(buf),
        })
    } else if buf.len() >= RAR4_SIG.len() && &buf[..7] == RAR4_SIG {
        Ok(VolumeHeaders {
            format: RarFormat::Rar4,
            entries: parse_rar4_headers(buf)?,
            info: rar4_volume_info(buf),
        })
    } else {
        Err(RarProbeError::NotRar("not a RAR4 or RAR5 volume".into()))
    }
}

fn pick_target_entry(entries: &[RarFileEntry]) -> Option<&RarFileEntry> {
    let videos: Vec<&RarFileEntry> = entries
        .iter()
        .filter(|e| is_video(&e.name) && !has_sample_token(&e.name))
        .collect();
    if let Some(best) = videos.into_iter().max_by_key(|e| e.unp_size) {
        return Some(best);
    }
    if let Some(best) = entries
        .iter()
        .filter(|e| is_disc_image(&e.name) && !has_sample_token(&e.name))
        .max_by_key(|e| e.unp_size)
    {
        return Some(best);
    }
    // No real video or disc image inside: do not fall back to a sample clip.
    entries
        .iter()
        .filter(|e| !has_sample_token(&e.name))
        .max_by_key(|e| e.unp_size)
}

/// Probe volume 0 of a RAR set to construct a lazy on-demand `RarArchive`.
pub(super) async fn probe_rar_archive(
    app: &Shared,
    servers: &[NntpServerCfg],
    volumes: Vec<NzbFile>,
    affinity: Option<&Arc<AtomicUsize>>,
) -> Result<Arc<RarArchive>, RarProbeError> {
    if volumes.is_empty() {
        return Err(RarProbeError::NotRar("no RAR volumes".into()));
    }
    let meta0 = probe_file(app, servers, &volumes[0], affinity)
        .await
        .map_err(RarProbeError::Io)?;
    let hdr_bytes = read_bytes_at(
        app,
        servers,
        &volumes[0],
        &meta0,
        0,
        HEADER_PROBE_BYTES,
        affinity,
    )
    .await
    .map_err(RarProbeError::Io)?;
    let VolumeHeaders {
        format,
        entries,
        info,
    } = parse_volume(hdr_bytes_ref(&hdr_bytes))?;
    if volumes.len() > 1 && !info.first {
        return Err(RarProbeError::Incomplete(
            "incomplete RAR set: the first volume is missing or the volumes are out of order"
                .into(),
        ));
    }
    // The first volume may hold only a sample or metadata; look ahead for the
    // main file in that case.
    let mut lookahead: Vec<RarFileEntry> = entries.clone();
    let mut found_video = lookahead
        .iter()
        .any(|e| is_video(&e.name) && !has_sample_token(&e.name));
    let mut vi = 1;
    while !found_video && vi < volumes.len() && vi < 8 {
        let Ok(meta) = probe_file(app, servers, &volumes[vi], affinity).await else {
            break;
        };
        let Ok(hdr) = read_bytes_at(
            app,
            servers,
            &volumes[vi],
            &meta,
            0,
            HEADER_PROBE_BYTES,
            affinity,
        )
        .await
        else {
            break;
        };
        if let Ok(p) = parse_volume(&hdr) {
            for e in p.entries {
                if is_video(&e.name) && !has_sample_token(&e.name) {
                    found_video = true;
                }
                if !lookahead
                    .iter()
                    .any(|x| x.name.eq_ignore_ascii_case(&e.name))
                {
                    lookahead.push(e);
                }
            }
        }
        vi += 1;
    }
    let target = pick_target_entry(&lookahead)
        .ok_or_else(|| RarProbeError::NotRar("no file entries found in RAR volume 0".into()))?
        .clone();
    let target = &target;
    if target.encrypted {
        return Err(RarProbeError::Unsupported(
            "encrypted RAR archive cannot be streamed on demand".into(),
        ));
    }
    if !target.stored {
        if is_disc_image(&target.name) {
            return Err(RarProbeError::CompressedDisc(
                "disc image is inside a compressed RAR archive and cannot be streamed on demand"
                    .into(),
            ));
        }
        return Err(RarProbeError::Unsupported(
            "compressed RAR archive cannot be streamed on demand (only store-mode RAR is supported)"
                .into(),
        ));
    }

    // A single listed volume that holds only part of the file means the other
    // volumes are missing (or were not recognised).
    if volumes.len() == 1 && target.split_after {
        return Err(RarProbeError::Incomplete(
            "incomplete RAR set: the file continues in volumes that are missing".into(),
        ));
    }

    let mut slices = vec![None; volumes.len()];
    if let Some(e0) = entries
        .iter()
        .find(|e| e.name.eq_ignore_ascii_case(&target.name))
    {
        slices[0] = Some(VolumeSlice {
            meta: meta0,
            data_offset: e0.data_offset,
            pack_size: e0.pack_size,
        });
    } else {
        // The selected file starts in a later volume; volume 0 holds none of it.
        slices[0] = Some(VolumeSlice {
            meta: meta0,
            data_offset: 0,
            pack_size: 0,
        });
    }
    let mut infos = vec![None; volumes.len()];
    infos[0] = Some(info);

    Ok(Arc::new(RarArchive {
        inner_name: target.name.clone(),
        total_size: target.unp_size,
        format,
        volumes,
        slices: RwLock::new(slices),
        vol1_pack: RwLock::new(None),
        infos: RwLock::new(infos),
        verified: tokio::sync::Mutex::new(None),
        obfuscated: std::sync::atomic::AtomicBool::new(false),
    }))
}

fn hdr_bytes_ref(b: &[u8]) -> &[u8] {
    b
}

impl RarArchive {
    async fn volume_slice(
        &self,
        app: &Shared,
        servers: &[NntpServerCfg],
        vol_idx: usize,
        priority: Priority,
        affinity: Option<&Arc<AtomicUsize>>,
    ) -> Result<VolumeSlice, String> {
        if let Some(existing) = self
            .slices
            .read()
            .await
            .get(vol_idx)
            .and_then(|s| s.clone())
        {
            return Ok(existing);
        }
        let file = self
            .volumes
            .get(vol_idx)
            .ok_or_else(|| format!("RAR volume {} out of range", vol_idx))?;
        let meta = probe_file_with_priority(app, servers, file, priority, affinity).await?;
        let hdr = read_bytes_at_with_priority(
            app,
            servers,
            file,
            &meta,
            0,
            HEADER_PROBE_BYTES,
            priority,
            affinity,
        )
        .await?;
        let parsed = parse_volume(&hdr).map_err(|e| e.to_string())?;
        if parsed.format != self.format {
            return Err(format!("RAR volume {} has a different RAR format", vol_idx));
        }
        if let Some(slot) = self.infos.write().await.get_mut(vol_idx) {
            *slot = Some(parsed.info);
        }
        let entries = parsed.entries;
        // Volumes before the selected file starts hold none of it.
        if !entries.is_empty()
            && !entries
                .iter()
                .any(|e| e.name.eq_ignore_ascii_case(&self.inner_name))
            && self
                .slices
                .read()
                .await
                .iter()
                .take(vol_idx)
                .all(|s| s.as_ref().is_none_or(|s| s.pack_size == 0))
        {
            let slice = VolumeSlice {
                meta,
                data_offset: 0,
                pack_size: 0,
            };
            if let Some(slot) = self.slices.write().await.get_mut(vol_idx) {
                *slot = Some(slice.clone());
            }
            return Ok(slice);
        }
        // Strict match: a later volume must carry the same inner file. Falling
        // back to the first entry could serve a different file's bytes.
        let entry = match entries
            .iter()
            .find(|e| e.name.eq_ignore_ascii_case(&self.inner_name))
        {
            Some(e) => e,
            None => {
                return Err(format!(
                    "RAR volume {} does not contain the selected file",
                    vol_idx
                ))
            }
        };
        if entry.encrypted || !entry.stored {
            return Err(format!("RAR volume {} is compressed or encrypted", vol_idx));
        }
        let slice = VolumeSlice {
            meta,
            data_offset: entry.data_offset,
            pack_size: entry.pack_size,
        };
        if let Some(slot) = self.slices.write().await.get_mut(vol_idx) {
            *slot = Some(slice.clone());
        }
        if vol_idx == 1 {
            *self.vol1_pack.write().await = Some(slice.pack_size.max(1));
        }
        Ok(slice)
    }

    /// Read one volume's header and return the slice of the selected file in it.
    async fn read_volume_header(
        &self,
        app: &Shared,
        servers: &[NntpServerCfg],
        vol_idx: usize,
        affinity: Option<&Arc<AtomicUsize>>,
    ) -> Result<(VolumeSlice, VolumeHeaders), String> {
        let file = self
            .volumes
            .get(vol_idx)
            .ok_or_else(|| format!("RAR volume {} out of range", vol_idx))?;
        let meta =
            probe_file_with_priority(app, servers, file, Priority::Readahead(2), affinity).await?;
        let hdr = read_bytes_at_with_priority(
            app,
            servers,
            file,
            &meta,
            0,
            HEADER_PROBE_BYTES,
            Priority::Readahead(2),
            affinity,
        )
        .await?;
        let parsed = parse_volume(&hdr).map_err(|e| e.to_string())?;
        if !parsed.entries.is_empty()
            && !parsed
                .entries
                .iter()
                .any(|e| e.name.eq_ignore_ascii_case(&self.inner_name))
            && self
                .slices
                .read()
                .await
                .iter()
                .take(vol_idx)
                .all(|s| s.as_ref().is_none_or(|s| s.pack_size == 0))
        {
            return Ok((
                VolumeSlice {
                    meta,
                    data_offset: 0,
                    pack_size: 0,
                },
                parsed,
            ));
        }
        let entry = parsed
            .entries
            .iter()
            .find(|e| e.name.eq_ignore_ascii_case(&self.inner_name))
            .ok_or_else(|| format!("RAR volume {} does not contain the selected file", vol_idx))?;
        Ok((
            VolumeSlice {
                meta,
                data_offset: entry.data_offset,
                pack_size: entry.pack_size,
            },
            parsed,
        ))
    }

    /// Check that the volume list is complete and in order: volume numbers (RAR5
    /// headers) are contiguous, and the packed parts of the selected file add up
    /// to its unpacked size. Runs once per archive, before any byte past the
    /// first volume is served, so the first byte of playback is not delayed.
    async fn ensure_verified(
        &self,
        app: &Shared,
        servers: &[NntpServerCfg],
        affinity: Option<&Arc<AtomicUsize>>,
    ) -> Result<(), String> {
        let mut guard = self.verified.lock().await;
        if let Some(done) = guard.as_ref() {
            return done.clone();
        }
        let result = self.verify_set(app, servers, affinity).await;
        *guard = Some(result.clone());
        result
    }

    async fn verify_set(
        &self,
        app: &Shared,
        servers: &[NntpServerCfg],
        affinity: Option<&Arc<AtomicUsize>>,
    ) -> Result<(), String> {
        let n = self.volumes.len();
        if n <= 1 {
            return Ok(());
        }
        let mut reads = Vec::new();
        for i in 0..n {
            let cached = self.slices.read().await.get(i).and_then(|s| s.clone());
            let info = self.infos.read().await.get(i).and_then(|s| *s);
            if let (Some(slice), Some(info)) = (cached, info) {
                reads.push(async move { Ok::<_, String>((slice, info)) }.boxed());
            } else {
                reads.push(
                    async move {
                        let (slice, parsed) =
                            self.read_volume_header(app, servers, i, affinity).await?;
                        Ok((slice, parsed.info))
                    }
                    .boxed(),
                );
            }
        }
        let results = futures_util::future::join_all(reads).await;
        let mut sum = 0u64;
        for (i, r) in results.into_iter().enumerate() {
            let (slice, info) = r.map_err(|e| format!("incomplete RAR set: {}", e))?;
            if self.format == RarFormat::Rar5 {
                let num = info.number.unwrap_or(0);
                if num != i as u64 {
                    return Err(format!(
                        "incomplete RAR set: volume {} in playback order reports volume number {}",
                        i + 1,
                        num + 1
                    ));
                }
            } else if i == 0 && !info.first {
                return Err("incomplete RAR set: the first volume is missing".into());
            } else if i > 0 && info.first {
                return Err(format!(
                    "incomplete RAR set: volume {} is marked as a first volume",
                    i + 1
                ));
            }
            if let Some(slot) = self.slices.write().await.get_mut(i) {
                if slot.is_none() {
                    *slot = Some(slice.clone());
                }
            }
            if let Some(slot) = self.infos.write().await.get_mut(i) {
                *slot = Some(info);
            }
            sum = sum.saturating_add(slice.pack_size);
        }
        // Stored data is not padded, so the parts must add up exactly.
        if sum != self.total_size {
            return Err(format!(
                "incomplete RAR set: volumes hold {} bytes of the file but it is {} bytes (missing volume?)",
                sum, self.total_size
            ));
        }
        Ok(())
    }

    /// Map a logical offset inside the inner video file to `(vol_idx, offset_in_vol_payload, slice)`.
    async fn locate(
        &self,
        app: &Shared,
        servers: &[NntpServerCfg],
        offset: u64,
        affinity: Option<&Arc<AtomicUsize>>,
    ) -> Result<(usize, u64, VolumeSlice), String> {
        let s0 = self
            .volume_slice(app, servers, 0, Priority::Demand, affinity)
            .await?;
        if offset < s0.pack_size || self.volumes.len() == 1 {
            return Ok((0, offset, s0));
        }
        self.ensure_verified(app, servers, affinity).await?;
        let cached_v1 = *self.vol1_pack.read().await;
        let v1_pack = if let Some(p) = cached_v1 {
            p
        } else {
            let s1 = self
                .volume_slice(app, servers, 1, Priority::Demand, affinity)
                .await?;
            s1.pack_size.max(1)
        };
        let after0 = offset - s0.pack_size;
        let est_idx = (1 + (after0 / v1_pack) as usize).min(self.volumes.len() - 1);
        let est_in_vol = after0 - ((est_idx - 1) as u64).saturating_mul(v1_pack);
        let slice = self
            .volume_slice(app, servers, est_idx, Priority::Demand, affinity)
            .await?;
        if est_in_vol < slice.pack_size {
            return Ok((est_idx, est_in_vol, slice));
        }
        // Fallback linear walk for non-uniform volume sizes.
        let mut acc = s0.pack_size;
        for i in 1..self.volumes.len() {
            let s = self
                .volume_slice(app, servers, i, Priority::Demand, affinity)
                .await?;
            if offset < acc.saturating_add(s.pack_size) {
                return Ok((i, offset - acc, s));
            }
            acc = acc.saturating_add(s.pack_size);
        }
        Err(format!("offset {} past end of RAR volumes", offset))
    }

    /// Verify the set before responding when the request starts past the first
    /// volume, so an incomplete set gets a clean 422 instead of a broken body.
    pub(super) async fn preflight(
        &self,
        app: &Shared,
        servers: &[NntpServerCfg],
        start: u64,
        affinity: Option<&Arc<AtomicUsize>>,
    ) -> Result<(), String> {
        if start == 0 || self.volumes.len() <= 1 {
            return Ok(());
        }
        let s0 = self
            .volume_slice(app, servers, 0, Priority::Demand, affinity)
            .await?;
        if start < s0.pack_size {
            return Ok(());
        }
        self.ensure_verified(app, servers, affinity).await
    }

    pub(super) fn stream_range(
        self: Arc<Self>,
        app: Shared,
        servers: Vec<NntpServerCfg>,
        start: u64,
        end: u64,
        affinity: Arc<AtomicUsize>,
    ) -> Body {
        let total = if end >= start && self.total_size > 0 {
            end - start + 1
        } else {
            0
        };
        let s = stream::unfold(
            (
                self,
                app,
                servers,
                start,
                total,
                super::stream::Readahead::new(),
                affinity,
                None::<usize>,
            ),
            |(
                arc,
                app,
                servers,
                cursor,
                remaining,
                mut readahead,
                affinity,
                mut prefetched_vol,
            )| async move {
                if remaining == 0 {
                    return None;
                }
                let (vol_idx, in_vol, slice) =
                    match arc.locate(&app, &servers, cursor, Some(&affinity)).await {
                        Ok(v) => v,
                        Err(e) => {
                            crate::util::log_warn(&format!(
                                "NZB: RAR stream interrupted offset={} error={:?}",
                                cursor,
                                super::diag::safe_text(&e)
                            ));
                            return Some((
                                Err(std::io::Error::other(e)),
                                (
                                    arc,
                                    app,
                                    servers,
                                    cursor,
                                    0,
                                    readahead,
                                    affinity,
                                    prefetched_vol,
                                ),
                            ));
                        }
                    };
                let avail_in_vol = slice.pack_size.saturating_sub(in_vol);
                // Pre-fetch the next RAR volume header before reaching the boundary.
                let next_vol = vol_idx + 1;
                if next_vol < arc.volumes.len()
                    && remaining > avail_in_vol
                    && avail_in_vol <= NEXT_VOL_PREFETCH_BYTES
                    && prefetched_vol != Some(next_vol)
                {
                    let already = arc
                        .slices
                        .read()
                        .await
                        .get(next_vol)
                        .and_then(|s| s.as_ref())
                        .is_some();
                    if !already {
                        prefetched_vol = Some(next_vol);
                        let arc_c = arc.clone();
                        let app_c = app.clone();
                        let servers_c = servers.clone();
                        let aff_c = affinity.clone();
                        tokio::spawn(async move {
                            let _ = arc_c
                                .volume_slice(
                                    &app_c,
                                    &servers_c,
                                    next_vol,
                                    Priority::Readahead(1),
                                    Some(&aff_c),
                                )
                                .await;
                        });
                    }
                }
                let want = remaining.min(avail_in_vol).min(1024 * 1024) as usize;
                let vol_offset = slice.data_offset.saturating_add(in_vol);
                let vol_range_end = vol_offset
                    .saturating_add(remaining.min(avail_in_vol))
                    .saturating_sub(1);
                let vol_file = &arc.volumes[vol_idx];
                match read_chunk_at(
                    &app,
                    &servers,
                    vol_file,
                    &slice.meta,
                    vol_offset,
                    want,
                    Some(vol_range_end),
                    Some(&mut readahead),
                    Some(&affinity),
                )
                .await
                {
                    Ok(chunk) if chunk.is_empty() => None,
                    Ok(chunk) => {
                        let n = chunk.len() as u64;
                        Some((
                            Ok::<Bytes, std::io::Error>(chunk),
                            (
                                arc,
                                app,
                                servers,
                                cursor + n,
                                remaining - n,
                                readahead,
                                affinity,
                                prefetched_vol,
                            ),
                        ))
                    }
                    Err(e) => {
                        crate::util::log_warn(&format!(
                            "NZB: RAR stream interrupted volume={} file={:?} offset={} error={:?}",
                            vol_idx,
                            super::diag::safe_text(&vol_file.name),
                            cursor,
                            super::diag::safe_text(&e)
                        ));
                        Some((
                            Err(std::io::Error::other(e)),
                            (
                                arc,
                                app,
                                servers,
                                cursor,
                                0,
                                readahead,
                                affinity,
                                prefetched_vol,
                            ),
                        ))
                    }
                }
            },
        );
        Body::from_stream(s)
    }
}

#[cfg(test)]
pub(super) fn build_test_rar4_stored(
    name: &str,
    payload: &[u8],
    total_unp_size: u64,
    split_after: bool,
    split_before: bool,
) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(RAR4_SIG);
    // Main archive header (0x73), 13 bytes
    let mflags: u16 = if split_after || split_before {
        // Volume flag; the first volume also carries 0x0100.
        if split_before {
            0x0001
        } else {
            0x0101
        }
    } else {
        0
    };
    out.extend_from_slice(&0u16.to_le_bytes()); // crc
    out.push(0x73);
    out.extend_from_slice(&mflags.to_le_bytes());
    out.extend_from_slice(&13u16.to_le_bytes());
    out.extend_from_slice(&[0u8; 6]);
    // File header (0x74)
    let name_bytes = name.as_bytes();
    let head_size = (32 + name_bytes.len()) as u16;
    let mut fflags: u16 = 0x8000;
    if split_before {
        fflags |= 0x0001;
    }
    if split_after {
        fflags |= 0x0002;
    }
    out.extend_from_slice(&0u16.to_le_bytes()); // crc
    out.push(0x74);
    out.extend_from_slice(&fflags.to_le_bytes());
    out.extend_from_slice(&head_size.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes()); // pack_size
    out.extend_from_slice(&(total_unp_size as u32).to_le_bytes()); // unp_size
    out.push(2); // host_os
    out.extend_from_slice(&0u32.to_le_bytes()); // file_crc
    out.extend_from_slice(&0u32.to_le_bytes()); // ftime
    out.push(29); // unp_ver
    out.push(0x30); // method = Store
    out.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes()); // attr
    out.extend_from_slice(name_bytes);
    out.extend_from_slice(payload);
    out
}

#[cfg(test)]
pub(super) fn build_test_rar5_stored(
    name: &str,
    payload: &[u8],
    total_unp_size: u64,
    method: u64,
) -> Vec<u8> {
    fn push_vint(dst: &mut Vec<u8>, mut v: u64) {
        loop {
            let mut b = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                b |= 0x80;
            }
            dst.push(b);
            if v == 0 {
                break;
            }
        }
    }
    let mut out = Vec::new();
    out.extend_from_slice(RAR5_SIG);
    // Main header (type 1)
    let mut mh = Vec::new();
    push_vint(&mut mh, 1); // type = main
    push_vint(&mut mh, 0); // flags
    push_vint(&mut mh, 0); // archive flags
    out.extend_from_slice(&0u32.to_le_bytes());
    push_vint(&mut out, mh.len() as u64);
    out.extend_from_slice(&mh);
    // File header (type 2)
    let mut fh = Vec::new();
    push_vint(&mut fh, 2); // type = file
    push_vint(&mut fh, 0x02); // flags: has data_size
    push_vint(&mut fh, payload.len() as u64); // data_size
    push_vint(&mut fh, 0); // file_flags
    push_vint(&mut fh, total_unp_size); // unpacked_size
    push_vint(&mut fh, 0); // attributes
    push_vint(&mut fh, method << 7); // compression_info (method=0 => store)
    push_vint(&mut fh, 0); // host_os
    push_vint(&mut fh, name.len() as u64);
    fh.extend_from_slice(name.as_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    push_vint(&mut out, fh.len() as u64);
    out.extend_from_slice(&fh);
    out.extend_from_slice(payload);
    out
}

/// True when a RAR5 volume starts with an archive encryption header.
pub(super) fn rar5_headers_encrypted(buf: &[u8]) -> bool {
    if buf.len() < 14 || !buf.starts_with(b"Rar!\x1a\x07\x01\x00") {
        return false;
    }
    let mut p = 12usize;
    let Some(_) = read_vint(buf, &mut p) else {
        return false;
    };
    read_vint(buf, &mut p) == Some(4)
}
