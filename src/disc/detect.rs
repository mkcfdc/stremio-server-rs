//! Disc container detection (ISO 9660, UDF, 2352-byte BIN/CUE, bare BDMV/VIDEO_TS folders)
//! and sector-unwrapping reader for raw 2352-byte BIN images.

use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

pub const SECTOR_SIZE: u64 = 2048;
pub const RAW_SECTOR_SIZE: u64 = 2352;

/// Sync pattern at the start of every raw 2352-byte CD/DVD MODE1/MODE2 sector.
const BIN_SYNC: [u8; 12] = [
    0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x00,
];

/// A contiguous byte range `[offset, offset + len)` in the logical 2048-byte disc image.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ByteRange {
    pub offset: u64,
    pub len: u64,
}

impl ByteRange {
    pub fn end(self) -> u64 {
        self.offset.saturating_add(self.len)
    }
}

/// Merge adjacent contiguous byte ranges to minimize HTTP Range requests.
pub fn coalesce_ranges(ranges: Vec<ByteRange>) -> Vec<ByteRange> {
    let mut out: Vec<ByteRange> = Vec::with_capacity(ranges.len());
    for r in ranges {
        if r.len == 0 {
            continue;
        }
        if let Some(last) = out.last_mut() {
            if last.end() == r.offset {
                last.len = last.len.saturating_add(r.len);
                continue;
            }
        }
        out.push(r);
    }
    out
}

/// Sector layout for raw 2352-byte BIN images.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BinSectorMap {
    /// Offset of the 2048-byte user data inside each 2352-byte raw sector (16 for MODE1, 24 for MODE2/XA).
    pub data_offset: u64,
}

impl BinSectorMap {
    /// Convert a logical byte offset + length in the unwrapped 2048-byte ISO image
    /// into raw byte offset + length for a single sector slice (clamped to sector end).
    pub fn logical_to_raw_chunk(self, logical_off: u64, max_len: u64) -> (u64, u64) {
        let sector = logical_off / SECTOR_SIZE;
        let in_sector = logical_off % SECTOR_SIZE;
        let avail = SECTOR_SIZE - in_sector;
        let take = max_len.min(avail);
        let raw_off = sector * RAW_SECTOR_SIZE + self.data_offset + in_sector;
        (raw_off, take)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImageFormat {
    Iso9660,
    Udf,
    IsoUdfBridge,
    Bin2352(BinSectorMap),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FolderKind {
    Bdmv,
    VideoTs,
}

/// True for file extensions that represent disc images.
pub fn is_disc_extension(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    let base = lower.split('?').next().unwrap_or(&lower);
    base.ends_with(".iso") || base.ends_with(".img") || base.ends_with(".bin")
}

/// Check if a local directory path is a bare BDMV or VIDEO_TS disc folder.
pub fn detect_folder(path: &Path) -> Option<FolderKind> {
    if !path.is_dir() {
        return None;
    }
    if path.join("BDMV").join("PLAYLIST").is_dir()
        || (path.join("PLAYLIST").is_dir() && path.join("STREAM").is_dir())
    {
        return Some(FolderKind::Bdmv);
    }
    if path.join("VIDEO_TS").join("VIDEO_TS.IFO").is_file()
        || path.join("VIDEO_TS.IFO").is_file()
        || path.join("VIDEO_TS").join("video_ts.ifo").is_file()
        || path.join("video_ts.ifo").is_file()
    {
        return Some(FolderKind::VideoTs);
    }
    None
}

/// Read exactly up to `buf.len()` bytes at `offset`, returning how many bytes were read.
pub fn read_at<R: Read + Seek>(r: &mut R, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
    r.seek(SeekFrom::Start(offset))?;
    let mut got = 0;
    while got < buf.len() {
        let n = r.read(&mut buf[got..])?;
        if n == 0 {
            break;
        }
        got += n;
    }
    Ok(got)
}

fn has_iso_pvd(sector16: &[u8]) -> bool {
    sector16.len() >= 6 && sector16[0] == 1 && &sector16[1..6] == b"CD001"
}

fn has_udf_vrs(sectors_16_to_23: &[u8]) -> bool {
    let mut off = 0usize;
    while off + 6 <= sectors_16_to_23.len() {
        let id = &sectors_16_to_23[off + 1..off + 6];
        if id == b"BEA01" || id == b"NSR02" || id == b"NSR03" {
            return true;
        }
        off += SECTOR_SIZE as usize;
    }
    false
}

/// Sniff a `Read + Seek` stream for ISO 9660, UDF, ISO+UDF bridge, or raw 2352-byte BIN.
pub fn sniff_image<R: Read + Seek>(r: &mut R) -> io::Result<Option<ImageFormat>> {
    // 1. Check raw 2352-byte BIN sync pattern at sectors 0 and 1.
    let mut hdr = [0u8; 16];
    let n0 = read_at(r, 0, &mut hdr)?;
    if n0 >= 16 && hdr[..12] == BIN_SYNC {
        let mut hdr1 = [0u8; 12];
        let n1 = read_at(r, RAW_SECTOR_SIZE, &mut hdr1)?;
        if n1 == 12 && hdr1 == BIN_SYNC {
            // Byte 15 of sector 0 is CD mode: 1 = MODE1 (user data at +16), 2 = MODE2/XA (user data at +24).
            let mode = hdr[15];
            let candidates: &[u64] = if mode == 2 { &[24, 16] } else { &[16, 24] };
            for &data_offset in candidates {
                let mut sec16 = [0u8; 2048];
                let got = read_at(r, 16 * RAW_SECTOR_SIZE + data_offset, &mut sec16)?;
                if got >= 6 && (has_iso_pvd(&sec16) || has_udf_vrs(&sec16)) {
                    return Ok(Some(ImageFormat::Bin2352(BinSectorMap { data_offset })));
                }
            }
            // Even if sector 16 wasn't ISO/UDF, still recognize MODE1/MODE2 sync if sector 256 has AVDP.
            let data_offset = if mode == 2 { 24 } else { 16 };
            let mut avdp = [0u8; 16];
            if read_at(r, 256 * RAW_SECTOR_SIZE + data_offset, &mut avdp)? == 16
                && u16::from_le_bytes([avdp[0], avdp[1]]) == 2
            {
                return Ok(Some(ImageFormat::Bin2352(BinSectorMap { data_offset })));
            }
        }
    }

    // 2. Check standard 2048-byte sectors 16..24 (16 KiB single read).
    let mut vrs = vec![0u8; 8 * SECTOR_SIZE as usize];
    let got = read_at(r, 16 * SECTOR_SIZE, &mut vrs)?;
    if got < 6 {
        return Ok(None);
    }
    let iso = has_iso_pvd(&vrs[..got]);
    let mut udf = has_udf_vrs(&vrs[..got]);

    // Some UDF-only images omit BEA01/NSR0x in the first 8 sectors or place AVDP at sector 256.
    if !udf {
        let mut avdp = [0u8; 16];
        if read_at(r, 256 * SECTOR_SIZE, &mut avdp)? == 16
            && u16::from_le_bytes([avdp[0], avdp[1]]) == 2
        {
            let sum: u8 = avdp
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != 4)
                .fold(0u8, |acc, (_, &b)| acc.wrapping_add(b));
            if sum == avdp[4] {
                udf = true;
            }
        }
    }

    match (iso, udf) {
        (true, true) => Ok(Some(ImageFormat::IsoUdfBridge)),
        (true, false) => Ok(Some(ImageFormat::Iso9660)),
        (false, true) => Ok(Some(ImageFormat::Udf)),
        (false, false) => Ok(None),
    }
}

/// Wraps a raw 2352-byte BIN `Read + Seek` and presents a contiguous 2048-byte logical ISO stream.
pub struct BinSectorReader<R> {
    inner: R,
    map: BinSectorMap,
    logical_len: u64,
    pos: u64,
}

impl<R: Read + Seek> BinSectorReader<R> {
    pub fn new(mut inner: R, map: BinSectorMap) -> io::Result<Self> {
        let raw_len = inner.seek(SeekFrom::End(0))?;
        let sectors = raw_len / RAW_SECTOR_SIZE;
        Ok(Self {
            inner,
            map,
            logical_len: sectors * SECTOR_SIZE,
            pos: 0,
        })
    }
}

impl<R: Read + Seek> Read for BinSectorReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.logical_len || buf.is_empty() {
            return Ok(0);
        }
        let mut total = 0;
        while total < buf.len() && self.pos < self.logical_len {
            let rem = (self.logical_len - self.pos).min((buf.len() - total) as u64);
            let (raw_off, take) = self.map.logical_to_raw_chunk(self.pos, rem);
            let got = read_at(
                &mut self.inner,
                raw_off,
                &mut buf[total..total + take as usize],
            )?;
            if got == 0 {
                break;
            }
            total += got;
            self.pos += got as u64;
        }
        Ok(total)
    }
}

impl<R: Read + Seek> Seek for BinSectorReader<R> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let next = match pos {
            SeekFrom::Start(x) => x as i128,
            SeekFrom::Current(x) => self.pos as i128 + x as i128,
            SeekFrom::End(x) => self.logical_len as i128 + x as i128,
        };
        if next < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "seek before start of BIN image",
            ));
        }
        self.pos = next as u64;
        Ok(self.pos)
    }
}

/// Directory entry returned by `DiscFs::list_dir`.
#[derive(Clone, Debug)]
pub struct FsEntry {
    pub name: String,
    pub is_dir: bool,
    #[allow(dead_code)]
    pub size: u64,
}

/// Unified read-only filesystem interface over ISO 9660, UDF, or a local directory.
pub trait DiscFs {
    fn list_dir(&mut self, path: &str) -> io::Result<Vec<FsEntry>>;
    fn read_file(&mut self, path: &str, max_bytes: usize) -> io::Result<Vec<u8>>;
    /// Return logical byte ranges for a file inside an image.
    /// Not used for local folders (which use `folder_file_path`).
    fn file_extents(&mut self, path: &str) -> io::Result<Vec<ByteRange>>;
    /// For bare folder sources, resolve a disc-relative path to its on-disk path.
    fn folder_file_path(&self, _path: &str) -> Option<PathBuf> {
        None
    }
}

/// Local directory implementation of `DiscFs` for bare BDMV / VIDEO_TS folders.
pub struct LocalFolderFs {
    root: PathBuf,
}

impl LocalFolderFs {
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    fn resolve_case_insensitive(&self, rel: &str) -> Option<PathBuf> {
        let mut cur = self.root.clone();
        for comp in rel.split('/').filter(|s| !s.is_empty()) {
            let direct = cur.join(comp);
            if direct.exists() {
                cur = direct;
                continue;
            }
            let rd = std::fs::read_dir(&cur).ok()?;
            let mut found = None;
            for entry in rd.flatten() {
                if let Some(name) = entry.file_name().to_str() {
                    if name.eq_ignore_ascii_case(comp) {
                        found = Some(entry.path());
                        break;
                    }
                }
            }
            cur = found?;
        }
        Some(cur)
    }
}

impl DiscFs for LocalFolderFs {
    fn list_dir(&mut self, path: &str) -> io::Result<Vec<FsEntry>> {
        let dir = self.resolve_case_insensitive(path).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("dir not found: {path}"))
        })?;
        let mut out = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let meta = entry.metadata()?;
            if let Some(name) = entry.file_name().to_str() {
                out.push(FsEntry {
                    name: name.to_string(),
                    is_dir: meta.is_dir(),
                    size: if meta.is_file() { meta.len() } else { 0 },
                });
            }
        }
        Ok(out)
    }

    fn read_file(&mut self, path: &str, max_bytes: usize) -> io::Result<Vec<u8>> {
        let p = self.resolve_case_insensitive(path).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("file not found: {path}"))
        })?;
        let mut f = std::fs::File::open(p)?;
        let len = f.metadata()?.len().min(max_bytes as u64) as usize;
        let mut buf = vec![0u8; len];
        f.read_exact(&mut buf)?;
        Ok(buf)
    }

    fn file_extents(&mut self, path: &str) -> io::Result<Vec<ByteRange>> {
        let p = self.resolve_case_insensitive(path).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("file not found: {path}"))
        })?;
        let len = std::fs::metadata(p)?.len();
        Ok(vec![ByteRange { offset: 0, len }])
    }

    fn folder_file_path(&self, path: &str) -> Option<PathBuf> {
        self.resolve_case_insensitive(path)
    }
}
