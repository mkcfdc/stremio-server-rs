//! Disc-image streaming layer (Blu-ray UDF/MPLS, DVD ISO9660/UDF/IFO, 2352-byte BIN/CUE,
//! bare BDMV/VIDEO_TS folders, and stored-archive ISOs over HTTP Range).

pub mod bluray;
pub mod detect;
pub mod dvd;
pub mod iso9660;
pub mod stream;
pub mod udf;

#[cfg(test)]
mod tests;

use crate::util::{hash_id, log, query_str};
use crate::Shared;
use axum::{
    extract::{RawQuery, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use detect::{
    detect_folder, is_disc_extension, sniff_image, BinSectorMap, BinSectorReader, ByteRange,
    FolderKind, ImageFormat, LocalFolderFs,
};
use iso9660::Iso9660Fs;
use serde_json::json;
use std::collections::HashMap;
use std::io::{Read, Seek};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use stream::{HttpRangeSyncReader, VirtualBacking};
use tokio::sync::Mutex;
use udf::UdfFs;

const DISC_ENTRY_TTL: Duration = Duration::from_secs(6 * 3600);
pub const DISC_ERROR_HEADER: &str = "x-disc-error";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiscKind {
    BluRay,
    Dvd,
}

impl DiscKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BluRay => "bluray",
            Self::Dvd => "dvd",
        }
    }
}

#[derive(Clone, Debug)]
pub struct DiscTitleSummary {
    pub id: String,
    pub duration_secs: f64,
    pub size_bytes: u64,
    pub clips_or_cells: usize,
}

#[derive(Clone, Debug)]
pub struct VirtualPlan {
    pub kind: DiscKind,
    pub stream_ext: &'static str,
    pub title_id: String,
    pub duration_secs: f64,
    pub total_bytes: u64,
    pub extents: Vec<ByteRange>,
    pub folder_segments: Vec<(PathBuf, u64, u64)>,
    pub titles: Vec<DiscTitleSummary>,
}

#[derive(Clone, Debug)]
pub enum DiscError {
    Encrypted(String),
    CompressedArchive(String),
    Invalid(String),
}

impl DiscError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Encrypted(_) => "encrypted",
            Self::CompressedArchive(_) => "compressed-archive",
            Self::Invalid(_) => "invalid-disc",
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Self::Encrypted(s) | Self::CompressedArchive(s) | Self::Invalid(s) => s,
        }
    }

    pub fn into_response(self) -> Response {
        let code = self.code();
        let msg = self.message().to_string();
        let mut resp = (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "error": msg, "code": code })),
        )
            .into_response();
        if let Ok(hv) = header::HeaderValue::from_str(code) {
            resp.headers_mut().insert(DISC_ERROR_HEADER, hv);
        }
        resp
    }
}

#[derive(Clone, Debug)]
pub struct DiscEntry {
    pub kind: DiscKind,
    pub stream_ext: &'static str,
    pub title_id: String,
    pub duration_secs: f64,
    pub total_bytes: u64,
    pub titles: Vec<DiscTitleSummary>,
    pub backing: VirtualBacking,
    pub touched: Instant,
}

#[derive(Clone, Debug)]
pub struct DiscResolved {
    pub key: String,
    pub kind: DiscKind,
    pub title_id: String,
    pub duration_secs: f64,
    pub total_bytes: u64,
    pub virtual_url: String,
    pub titles: Vec<DiscTitleSummary>,
}

#[derive(Default)]
pub struct DiscManager {
    entries: Mutex<HashMap<String, DiscEntry>>,
}

/// Analyze an opened `Read + Seek` disc image (already unwrapped if BIN/2352).
fn plan_logical_reader<R: Read + Seek>(
    mut r: R,
    fmt: ImageFormat,
) -> Result<VirtualPlan, DiscError> {
    match fmt {
        ImageFormat::Iso9660 => {
            let mut iso = Iso9660Fs::open(r)
                .map_err(|e| DiscError::Invalid(format!("ISO 9660 open failed: {e}")))?;
            if let Ok(plan) = dvd::plan_dvd(&mut iso) {
                return Ok(plan);
            }
            bluray::plan_bluray(&mut iso)
        }
        ImageFormat::Udf => {
            let mut udf_fs =
                UdfFs::open(r).map_err(|e| DiscError::Invalid(format!("UDF open failed: {e}")))?;
            if let Ok(plan) = bluray::plan_bluray(&mut udf_fs) {
                return Ok(plan);
            }
            dvd::plan_dvd(&mut udf_fs)
        }
        ImageFormat::IsoUdfBridge => {
            // Try ISO 9660 bridge first for DVD-Video (fast, exact absolute LBAs);
            // fall back to UDF for Blu-ray or UDF-only trees.
            let mut iso = Iso9660Fs::open(&mut r);
            if let Ok(ref mut ifs) = iso {
                match dvd::plan_dvd(ifs) {
                    Ok(plan) => return Ok(plan),
                    Err(e @ DiscError::Encrypted(_)) => return Err(e),
                    Err(_) => {}
                }
            }
            drop(iso);
            let mut udf_fs =
                UdfFs::open(r).map_err(|e| DiscError::Invalid(format!("UDF open failed: {e}")))?;
            match bluray::plan_bluray(&mut udf_fs) {
                Ok(plan) => Ok(plan),
                Err(e @ DiscError::Encrypted(_)) => Err(e),
                Err(_) => dvd::plan_dvd(&mut udf_fs),
            }
        }
        ImageFormat::Bin2352(_) => Err(DiscError::Invalid("nested BIN image unsupported".into())),
    }
}

/// Analyze an opened `Read + Seek` disc image (unwrapping raw 2352-byte BIN if needed).
pub fn plan_image_reader<R: Read + Seek>(r: R, fmt: ImageFormat) -> Result<VirtualPlan, DiscError> {
    match fmt {
        ImageFormat::Bin2352(map) => {
            let mut bin_r = BinSectorReader::new(r, map)
                .map_err(|e| DiscError::Invalid(format!("BIN reader failed: {e}")))?;
            let inner_fmt = sniff_image(&mut bin_r)
                .map_err(|e| DiscError::Invalid(format!("BIN sniff failed: {e}")))?
                .ok_or_else(|| {
                    DiscError::Invalid("BIN image contains neither ISO 9660 nor UDF".into())
                })?;
            plan_logical_reader(bin_r, inner_fmt)
        }
        other => plan_logical_reader(r, other),
    }
}

/// Analyze a local file or directory path as a disc source.
pub fn plan_local_path(path: &Path) -> Result<(VirtualPlan, VirtualBacking), DiscError> {
    if let Some(fk) = detect_folder(path) {
        let mut fs = LocalFolderFs::new(path.to_path_buf());
        let plan = match fk {
            FolderKind::Bdmv => bluray::plan_bluray(&mut fs)?,
            FolderKind::VideoTs => dvd::plan_dvd(&mut fs)?,
        };
        let backing = VirtualBacking::LocalFolder {
            segments: plan.folder_segments.clone(),
        };
        return Ok((plan, backing));
    }
    let mut f = std::fs::File::open(path)
        .map_err(|e| DiscError::Invalid(format!("cannot open disc file: {e}")))?;
    let fmt = sniff_image(&mut f)
        .map_err(|e| DiscError::Invalid(format!("disc sniff failed: {e}")))?
        .ok_or_else(|| {
            DiscError::Invalid("not a recognized ISO 9660, UDF, or BIN disc image".into())
        })?;
    let bin_mode: Option<BinSectorMap> = match fmt {
        ImageFormat::Bin2352(m) => Some(m),
        _ => None,
    };
    let plan = plan_image_reader(f, fmt)?;
    let backing = VirtualBacking::LocalFile {
        path: path.to_path_buf(),
        extents: plan.extents.clone(),
        bin_mode,
    };
    Ok((plan, backing))
}

fn has_non_disc_video_ext(url: &str) -> bool {
    let lower = url.to_ascii_lowercase();
    let base = lower.split('?').next().unwrap_or(&lower);
    [
        ".mkv", ".mp4", ".avi", ".webm", ".mov", ".m4v", ".m2ts", ".ts", ".vob", ".mpg", ".mpeg",
        ".wmv", ".flv", ".m3u8",
    ]
    .iter()
    .any(|ext| base.ends_with(ext))
}

fn local_path_from_url(url: &str) -> Option<PathBuf> {
    if let Some(rest) = url.strip_prefix("file://") {
        return Some(PathBuf::from(crate::percent_decode(rest)));
    }
    if url.starts_with('/') {
        return Some(PathBuf::from(url));
    }
    None
}

impl DiscManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn get(&self, key: &str) -> Option<DiscEntry> {
        let mut map = self.entries.lock().await;
        let e = map.get_mut(key)?;
        e.touched = Instant::now();
        Some(e.clone())
    }

    #[allow(dead_code)]
    pub async fn sweep_expired(&self) {
        let mut map = self.entries.lock().await;
        map.retain(|_, e| e.touched.elapsed() <= DISC_ENTRY_TTL);
    }

    fn make_resolved(&self, app: &Shared, key: String, entry: &DiscEntry) -> DiscResolved {
        DiscResolved {
            virtual_url: format!(
                "http://127.0.0.1:{}/disc/{}/stream.{}",
                app.cfg.port, key, entry.stream_ext
            ),
            key,
            kind: entry.kind,
            title_id: entry.title_id.clone(),
            duration_secs: entry.duration_secs,
            total_bytes: entry.total_bytes,
            titles: entry.titles.clone(),
        }
    }

    /// Resolve `url` if it points to a disc image or bare BDMV/VIDEO_TS folder.
    /// Returns `Ok(None)` for normal video files so existing playback is unaffected.
    pub async fn resolve_if_disc(
        &self,
        app: &Shared,
        url: &str,
    ) -> Result<Option<DiscResolved>, DiscError> {
        let key = hash_id(url);
        if let Some(existing) = self.get(&key).await {
            return Ok(Some(self.make_resolved(app, key, &existing)));
        }

        // Local file or directory path.
        if let Some(path) = local_path_from_url(url) {
            if detect_folder(&path).is_some() {
                let p_clone = path.clone();
                let (plan, backing) =
                    tokio::task::spawn_blocking(move || plan_local_path(&p_clone))
                        .await
                        .map_err(|e| DiscError::Invalid(e.to_string()))??;
                return Ok(Some(self.store(app, key, plan, backing).await));
            }
            if has_non_disc_video_ext(url) {
                return Ok(None);
            }
            if path.is_file() {
                let p_clone = path.clone();
                let is_ext = is_disc_extension(url);
                let res = tokio::task::spawn_blocking(move || {
                    let mut f = std::fs::File::open(&p_clone)
                        .map_err(|e| DiscError::Invalid(e.to_string()))?;
                    let fmt = sniff_image(&mut f).map_err(|e| DiscError::Invalid(e.to_string()))?;
                    match fmt {
                        Some(_) => plan_local_path(&p_clone).map(Some),
                        None if is_ext => Err(DiscError::Invalid(
                            "file has a disc extension but is not a valid ISO/UDF/BIN image".into(),
                        )),
                        None => Ok(None),
                    }
                })
                .await
                .map_err(|e| DiscError::Invalid(e.to_string()))??;
                if let Some((plan, backing)) = res {
                    return Ok(Some(self.store(app, key, plan, backing).await));
                }
            }
            return Ok(None);
        }

        // HTTP/HTTPS URL: fast-skip known non-disc video extensions.
        if has_non_disc_video_ext(url) {
            return Ok(None);
        }
        if !url.starts_with("http://") && !url.starts_with("https://") {
            return Ok(None);
        }

        // Sniff the first 36 KiB via HTTP Range (covers BIN sync + ISO9660 PVD + UDF VRS).
        let is_ext = is_disc_extension(url);
        let resp = match app
            .relay_client
            .get(url)
            .header(header::RANGE, "bytes=0-36863")
            .send()
            .await
        {
            Ok(r) => r,
            Err(_) if !is_ext => return Ok(None),
            Err(e) => return Err(DiscError::Invalid(format!("failed to probe disc URL: {e}"))),
        };

        // Propagate upstream compressed-archive or disc errors cleanly.
        if let Some(code) = resp
            .headers()
            .get(DISC_ERROR_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string())
        {
            let msg = resp.text().await.unwrap_or_default();
            return match code.as_str() {
                "compressed-archive" => Err(DiscError::CompressedArchive(if msg.is_empty() {
                    "Disc image is inside a compressed archive and cannot be streamed on demand"
                        .into()
                } else {
                    msg
                })),
                "encrypted" => Err(DiscError::Encrypted(msg)),
                _ => Err(DiscError::Invalid(msg)),
            };
        }

        if !resp.status().is_success() {
            return if is_ext {
                Err(DiscError::Invalid(format!(
                    "disc URL returned HTTP {}",
                    resp.status()
                )))
            } else {
                Ok(None)
            };
        }

        let total_len = resp
            .headers()
            .get(header::CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(|cr| cr.rsplit('/').next())
            .and_then(|s| s.parse::<u64>().ok())
            .or_else(|| resp.content_length());

        let final_url = resp.url().to_string();
        let probe_bytes = resp.bytes().await.unwrap_or_default();
        let mut cursor = std::io::Cursor::new(probe_bytes.as_ref());
        let quick_fmt = sniff_image(&mut cursor).ok().flatten();

        // If quick 36 KiB sniff didn't find ISO/UDF/BIN and URL doesn't have a disc extension, skip.
        if quick_fmt.is_none() && !is_ext {
            return Ok(None);
        }

        // Open full HttpRangeSyncReader and parse the disc image in spawn_blocking.
        let client = app.relay_client.clone();
        let handle = tokio::runtime::Handle::current();
        let url_clone = final_url.clone();
        let (plan, bin_mode) = tokio::task::spawn_blocking(move || {
            let mut reader = HttpRangeSyncReader::open(client, handle, url_clone, total_len)
                .map_err(|e| DiscError::Invalid(format!("HTTP Range open failed: {e}")))?;
            let fmt = sniff_image(&mut reader)
                .map_err(|e| DiscError::Invalid(format!("disc sniff failed: {e}")))?
                .ok_or_else(|| {
                    DiscError::Invalid(
                        "source is not a valid ISO 9660, UDF, or BIN disc image".into(),
                    )
                })?;
            let bm = match fmt {
                ImageFormat::Bin2352(m) => Some(m),
                _ => None,
            };
            let plan = plan_image_reader(reader, fmt)?;
            Ok::<_, DiscError>((plan, bm))
        })
        .await
        .map_err(|e| DiscError::Invalid(e.to_string()))??;

        let backing = VirtualBacking::HttpRange {
            url: final_url,
            extents: plan.extents.clone(),
            bin_mode,
        };
        Ok(Some(self.store(app, key, plan, backing).await))
    }

    async fn store(
        &self,
        app: &Shared,
        key: String,
        plan: VirtualPlan,
        backing: VirtualBacking,
    ) -> DiscResolved {
        log(&format!(
            "disc {}: {} title={} dur={:.1}s size={} bytes extents={}",
            key,
            plan.kind.as_str(),
            plan.title_id,
            plan.duration_secs,
            plan.total_bytes,
            plan.extents.len().max(plan.folder_segments.len())
        ));
        let entry = DiscEntry {
            kind: plan.kind,
            stream_ext: plan.stream_ext,
            title_id: plan.title_id,
            duration_secs: plan.duration_secs,
            total_bytes: plan.total_bytes,
            titles: plan.titles,
            backing,
            touched: Instant::now(),
        };
        let resolved = self.make_resolved(app, key.clone(), &entry);
        self.entries.lock().await.insert(key, entry);
        resolved
    }
}

/// `GET /disc/open?url=...` — inspect and open a disc image or folder, returning main title metadata
/// and its virtual Range stream URL.
pub async fn disc_open(State(app): State<Shared>, RawQuery(q): RawQuery) -> Response {
    let q = q.unwrap_or_default();
    let Some(url) = query_str(&q, &["url", "mediaURL"]) else {
        return (StatusCode::BAD_REQUEST, "missing url").into_response();
    };
    match app.disc.resolve_if_disc(&app, &url).await {
        Ok(Some(r)) => Json(json!({
            "key": r.key,
            "kind": r.kind.as_str(),
            "titleId": r.title_id,
            "duration": r.duration_secs,
            "size": r.total_bytes,
            "streamUrl": r.virtual_url,
            "titles": r.titles.iter().map(|t| json!({
                "id": t.id,
                "duration": t.duration_secs,
                "size": t.size_bytes,
                "segments": t.clips_or_cells,
            })).collect::<Vec<_>>(),
        }))
        .into_response(),
        Ok(None) => DiscError::Invalid("source is not a recognized disc image or folder".into())
            .into_response(),
        Err(e) => e.into_response(),
    }
}
