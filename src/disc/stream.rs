//! Virtual disc title HTTP Range streaming and synchronous HTTP Range reader adapter.

use super::detect::{BinSectorMap, ByteRange};
use crate::Shared;
use axum::{
    body::Body,
    extract::{Path as AxPath, State},
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use futures_util::stream;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

const STREAM_CHUNK: usize = 256 * 1024;

/// Backing storage for a resolved virtual disc title.
#[derive(Clone, Debug)]
pub enum VirtualBacking {
    LocalFile {
        path: PathBuf,
        extents: Vec<ByteRange>,
        bin_mode: Option<BinSectorMap>,
    },
    LocalFolder {
        /// (file_path, offset_in_file, length)
        segments: Vec<(PathBuf, u64, u64)>,
    },
    HttpRange {
        url: String,
        extents: Vec<ByteRange>,
        bin_mode: Option<BinSectorMap>,
    },
}

/// Synchronous `Read + Seek` over an HTTP Range endpoint, used inside `spawn_blocking`
/// to parse ISO 9660 / UDF / MPLS / IFO metadata with minimal round trips.
pub struct HttpRangeSyncReader {
    client: reqwest::Client,
    handle: tokio::runtime::Handle,
    url: String,
    len: u64,
    pos: u64,
    /// Small read-ahead cache so sequential descriptor/IFO reads avoid tiny HTTP requests.
    cache_off: u64,
    cache: Vec<u8>,
}

impl HttpRangeSyncReader {
    pub fn open(
        client: reqwest::Client,
        handle: tokio::runtime::Handle,
        url: String,
        known_len: Option<u64>,
    ) -> io::Result<Self> {
        let len = if let Some(l) = known_len {
            l
        } else {
            let c = client.clone();
            let u = url.clone();
            handle.block_on(async move {
                let resp = c
                    .get(&u)
                    .header(header::RANGE, "bytes=0-0")
                    .send()
                    .await
                    .map_err(|e| io::Error::other(e.to_string()))?;
                if !resp.status().is_success() {
                    return Err(io::Error::other(format!(
                        "HTTP Range probe failed: {}",
                        resp.status()
                    )));
                }
                if let Some(cr) = resp
                    .headers()
                    .get(header::CONTENT_RANGE)
                    .and_then(|v| v.to_str().ok())
                {
                    if let Some(total) = cr.rsplit('/').next().and_then(|s| s.parse::<u64>().ok()) {
                        return Ok(total);
                    }
                }
                if let Some(cl) = resp.content_length() {
                    return Ok(cl);
                }
                Err(io::Error::other(
                    "HTTP source did not report total length for Range reads",
                ))
            })?
        };
        Ok(Self {
            client,
            handle,
            url,
            len,
            pos: 0,
            cache_off: 0,
            cache: Vec::new(),
        })
    }

    fn fetch_window(&mut self, offset: u64, min_len: usize) -> io::Result<()> {
        if offset >= self.len {
            self.cache.clear();
            self.cache_off = offset;
            return Ok(());
        }
        let want = (min_len.max(64 * 1024) as u64).min(self.len - offset);
        let end = offset + want - 1;
        let c = self.client.clone();
        let u = self.url.clone();
        let bytes = self.handle.block_on(async move {
            let resp = c
                .get(&u)
                .header(header::RANGE, format!("bytes={offset}-{end}"))
                .send()
                .await
                .map_err(|e| io::Error::other(e.to_string()))?;
            if !resp.status().is_success() {
                return Err(io::Error::other(format!(
                    "HTTP Range {offset}-{end} failed: {}",
                    resp.status()
                )));
            }
            resp.bytes()
                .await
                .map(|b| b.to_vec())
                .map_err(|e| io::Error::other(e.to_string()))
        })?;
        self.cache_off = offset;
        self.cache = bytes;
        Ok(())
    }
}

impl Read for HttpRangeSyncReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.len || buf.is_empty() {
            return Ok(0);
        }
        let cache_end = self.cache_off.saturating_add(self.cache.len() as u64);
        if self.pos < self.cache_off || self.pos >= cache_end {
            self.fetch_window(self.pos, buf.len())?;
        }
        let cache_end = self.cache_off.saturating_add(self.cache.len() as u64);
        if self.pos < self.cache_off || self.pos >= cache_end {
            return Ok(0);
        }
        let start = (self.pos - self.cache_off) as usize;
        let avail = self.cache.len() - start;
        let n = avail.min(buf.len());
        buf[..n].copy_from_slice(&self.cache[start..start + n]);
        self.pos += n as u64;
        Ok(n)
    }
}

impl Seek for HttpRangeSyncReader {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let next = match pos {
            SeekFrom::Start(x) => x as i128,
            SeekFrom::Current(x) => self.pos as i128 + x as i128,
            SeekFrom::End(x) => self.len as i128 + x as i128,
        };
        if next < 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "negative seek"));
        }
        self.pos = next as u64;
        Ok(self.pos)
    }
}

/// Parse an HTTP `Range: bytes=...` header against `total` bytes.
pub(crate) fn parse_byte_range(hdr: &str, total: u64) -> Option<(u64, u64)> {
    let spec = hdr.trim().strip_prefix("bytes=")?;
    let first = spec.split(',').next()?.trim();
    let (a, b) = first.split_once('-')?;
    if total == 0 {
        return None;
    }
    if a.is_empty() {
        let suffix: u64 = b.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total.saturating_sub(suffix);
        Some((start, total - 1))
    } else {
        let start: u64 = a.parse().ok()?;
        if start >= total {
            return None;
        }
        let end = if b.is_empty() {
            total - 1
        } else {
            b.parse::<u64>().ok()?.min(total - 1)
        };
        if end < start {
            return None;
        }
        Some((start, end))
    }
}

/// Map a virtual byte range `[vstart, vend_excl)` onto logical backing slices `(logical_off, len)`.
fn map_virtual_to_logical(extents: &[ByteRange], vstart: u64, vend_excl: u64) -> Vec<ByteRange> {
    let mut out = Vec::new();
    let mut cursor = 0u64;
    for &ext in extents {
        let ext_end = cursor.saturating_add(ext.len);
        if ext_end <= vstart {
            cursor = ext_end;
            continue;
        }
        if cursor >= vend_excl {
            break;
        }
        let s = vstart.max(cursor) - cursor;
        let e = vend_excl.min(ext_end) - cursor;
        if e > s {
            out.push(ByteRange {
                offset: ext.offset + s,
                len: e - s,
            });
        }
        cursor = ext_end;
    }
    out
}

/// Map a virtual byte range onto `LocalFolder` file segments `(path, file_off, len)`.
fn map_virtual_to_folder(
    segments: &[(PathBuf, u64, u64)],
    vstart: u64,
    vend_excl: u64,
) -> Vec<(PathBuf, u64, u64)> {
    let mut out = Vec::new();
    let mut cursor = 0u64;
    for (path, foff, flen) in segments {
        let ext_end = cursor.saturating_add(*flen);
        if ext_end <= vstart {
            cursor = ext_end;
            continue;
        }
        if cursor >= vend_excl {
            break;
        }
        let s = vstart.max(cursor) - cursor;
        let e = vend_excl.min(ext_end) - cursor;
        if e > s {
            out.push((path.clone(), foff + s, e - s));
        }
        cursor = ext_end;
    }
    out
}

/// Expand logical byte ranges into raw byte ranges when reading from a 2352-byte BIN image.
fn expand_bin_slices(logical: &[ByteRange], map: BinSectorMap) -> Vec<ByteRange> {
    let mut out = Vec::new();
    for &r in logical {
        let mut off = r.offset;
        let mut rem = r.len;
        while rem > 0 {
            let (raw_off, take) = map.logical_to_raw_chunk(off, rem);
            out.push(ByteRange {
                offset: raw_off,
                len: take,
            });
            off += take;
            rem -= take;
        }
    }
    out
}

fn stream_local_file_ranges(path: PathBuf, ranges: Vec<ByteRange>) -> Body {
    let s = stream::unfold(
        (path, ranges, 0usize, 0u64, None::<tokio::fs::File>),
        |(path, ranges, idx, sub_off, mut file)| async move {
            if idx >= ranges.len() {
                return None;
            }
            let r = ranges[idx];
            if sub_off >= r.len {
                return Some((
                    Ok::<Bytes, io::Error>(Bytes::new()),
                    (path, ranges, idx + 1, 0, file),
                ));
            }
            if file.is_none() {
                match tokio::fs::File::open(&path).await {
                    Ok(f) => file = Some(f),
                    Err(e) => return Some((Err(e), (path, Vec::new(), 0, 0, None))),
                }
            }
            let f = file.as_mut().expect("file");
            let abs_off = r.offset + sub_off;
            let want = ((r.len - sub_off) as usize).min(STREAM_CHUNK);
            if let Err(e) = f.seek(SeekFrom::Start(abs_off)).await {
                return Some((Err(e), (path, Vec::new(), 0, 0, file)));
            }
            let mut buf = vec![0u8; want];
            match f.read(&mut buf).await {
                Ok(0) => None,
                Ok(n) => {
                    buf.truncate(n);
                    let next_sub = sub_off + n as u64;
                    let (next_idx, next_off) = if next_sub >= r.len {
                        (idx + 1, 0)
                    } else {
                        (idx, next_sub)
                    };
                    Some((
                        Ok(Bytes::from(buf)),
                        (path, ranges, next_idx, next_off, file),
                    ))
                }
                Err(e) => Some((Err(e), (path, Vec::new(), 0, 0, file))),
            }
        },
    );
    Body::from_stream(s)
}

fn stream_folder_segments(segments: Vec<(PathBuf, u64, u64)>) -> Body {
    let s = stream::unfold(
        (segments, 0usize, 0u64, None::<(usize, tokio::fs::File)>),
        |(segments, idx, sub_off, mut open_file)| async move {
            if idx >= segments.len() {
                return None;
            }
            let (ref path, foff, flen) = segments[idx];
            if sub_off >= flen {
                return Some((
                    Ok::<Bytes, io::Error>(Bytes::new()),
                    (segments, idx + 1, 0, open_file),
                ));
            }
            let need_open = match &open_file {
                Some((oi, _)) => *oi != idx,
                None => true,
            };
            if need_open {
                match tokio::fs::File::open(path).await {
                    Ok(f) => open_file = Some((idx, f)),
                    Err(e) => return Some((Err(e), (Vec::new(), 0, 0, None))),
                }
            }
            let (_, f) = open_file.as_mut().expect("open_file");
            let abs_off = foff + sub_off;
            let want = ((flen - sub_off) as usize).min(STREAM_CHUNK);
            if let Err(e) = f.seek(SeekFrom::Start(abs_off)).await {
                return Some((Err(e), (Vec::new(), 0, 0, open_file)));
            }
            let mut buf = vec![0u8; want];
            match f.read(&mut buf).await {
                Ok(0) => None,
                Ok(n) => {
                    buf.truncate(n);
                    let next_sub = sub_off + n as u64;
                    let (next_idx, next_off) = if next_sub >= flen {
                        (idx + 1, 0)
                    } else {
                        (idx, next_sub)
                    };
                    Some((
                        Ok(Bytes::from(buf)),
                        (segments, next_idx, next_off, open_file),
                    ))
                }
                Err(e) => Some((Err(e), (Vec::new(), 0, 0, open_file))),
            }
        },
    );
    Body::from_stream(s)
}

fn stream_http_ranges(
    client: reqwest::Client,
    url: String,
    logical_ranges: Vec<ByteRange>,
    bin_mode: Option<BinSectorMap>,
) -> Body {
    let s = stream::unfold(
        (client, url, logical_ranges, 0usize, 0u64, bin_mode),
        |(client, url, ranges, idx, sub_off, bin_mode)| async move {
            if idx >= ranges.len() {
                return None;
            }
            let r = ranges[idx];
            if sub_off >= r.len {
                return Some((
                    Ok::<Bytes, io::Error>(Bytes::new()),
                    (client, url, ranges, idx + 1, 0, bin_mode),
                ));
            }
            let logical_off = r.offset + sub_off;
            let want = ((r.len - sub_off) as usize).min(STREAM_CHUNK) as u64;

            if let Some(bm) = bin_mode {
                // Fetch a contiguous span of raw 2352-byte sectors covering [logical_off, logical_off + want),
                // then strip the 16/24-byte headers and 288/280-byte ECC trailers in memory.
                let first_sec = logical_off / 2048;
                let last_sec = (logical_off + want - 1) / 2048;
                let raw_start = first_sec * 2352;
                let raw_end = (last_sec + 1) * 2352 - 1;
                let resp = match client
                    .get(&url)
                    .header(header::RANGE, format!("bytes={raw_start}-{raw_end}"))
                    .send()
                    .await
                {
                    Ok(resp) if resp.status().is_success() => resp,
                    Ok(resp) => {
                        return Some((
                            Err(io::Error::other(format!(
                                "upstream status {}",
                                resp.status()
                            ))),
                            (client, url, Vec::new(), 0, 0, bin_mode),
                        ));
                    }
                    Err(e) => {
                        return Some((
                            Err(io::Error::other(e.to_string())),
                            (client, url, Vec::new(), 0, 0, bin_mode),
                        ));
                    }
                };
                let raw = match resp.bytes().await {
                    Ok(b) => b,
                    Err(e) => {
                        return Some((
                            Err(io::Error::other(e.to_string())),
                            (client, url, Vec::new(), 0, 0, bin_mode),
                        ));
                    }
                };
                let mut out = Vec::with_capacity(want as usize);
                let mut cur = logical_off;
                let mut rem = want;
                while rem > 0 {
                    let sec = cur / 2048;
                    let in_sec = (cur % 2048) as usize;
                    let take = (2048 - in_sec).min(rem as usize);
                    let base = ((sec - first_sec) * 2352 + bm.data_offset) as usize + in_sec;
                    if base + take > raw.len() {
                        break;
                    }
                    out.extend_from_slice(&raw[base..base + take]);
                    cur += take as u64;
                    rem -= take as u64;
                }
                let n = out.len() as u64;
                let next_sub = sub_off + n;
                let (next_idx, next_off) = if next_sub >= r.len || n == 0 {
                    (idx + 1, 0)
                } else {
                    (idx, next_sub)
                };
                return Some((
                    Ok(Bytes::from(out)),
                    (client, url, ranges, next_idx, next_off, bin_mode),
                ));
            }

            let start = logical_off;
            let end = logical_off + want - 1;
            let resp = match client
                .get(&url)
                .header(header::RANGE, format!("bytes={start}-{end}"))
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => resp,
                Ok(resp) => {
                    return Some((
                        Err(io::Error::other(format!(
                            "upstream status {}",
                            resp.status()
                        ))),
                        (client, url, Vec::new(), 0, 0, bin_mode),
                    ));
                }
                Err(e) => {
                    return Some((
                        Err(io::Error::other(e.to_string())),
                        (client, url, Vec::new(), 0, 0, bin_mode),
                    ));
                }
            };
            let bytes = match resp.bytes().await {
                Ok(b) => b,
                Err(e) => {
                    return Some((
                        Err(io::Error::other(e.to_string())),
                        (client, url, Vec::new(), 0, 0, bin_mode),
                    ));
                }
            };
            let n = bytes.len() as u64;
            let next_sub = sub_off + n;
            let (next_idx, next_off) = if next_sub >= r.len || n == 0 {
                (idx + 1, 0)
            } else {
                (idx, next_sub)
            };
            Some((
                Ok(bytes),
                (client, url, ranges, next_idx, next_off, bin_mode),
            ))
        },
    );
    Body::from_stream(s)
}

/// Serve `GET/HEAD /disc/:key/:name` with full HTTP Range support.
pub async fn serve_disc_stream(
    State(app): State<Shared>,
    method: Method,
    AxPath((key, name)): AxPath<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let Some(entry) = app.disc.get(&key).await else {
        return (StatusCode::NOT_FOUND, "disc stream not found").into_response();
    };
    let total = entry.total_bytes;
    let content_type = if name.ends_with(".m2ts") {
        "video/mp2t"
    } else {
        "video/mpeg"
    };

    let (status, start, end) =
        if let Some(rh) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
            match parse_byte_range(rh, total) {
                Some((s, e)) => (StatusCode::PARTIAL_CONTENT, s, e),
                None => {
                    return Response::builder()
                        .status(StatusCode::RANGE_NOT_SATISFIABLE)
                        .header(header::CONTENT_RANGE, format!("bytes */{total}"))
                        .body(Body::empty())
                        .unwrap_or_else(|_| StatusCode::RANGE_NOT_SATISFIABLE.into_response());
                }
            }
        } else if total == 0 {
            return (StatusCode::OK, Body::empty()).into_response();
        } else {
            (StatusCode::OK, 0, total - 1)
        };

    let len = end - start + 1;
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, len.to_string());
    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{total}"),
        );
    }
    if method == Method::HEAD {
        return builder
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }

    let vend_excl = end + 1;
    let body = match &entry.backing {
        VirtualBacking::LocalFile {
            path,
            extents,
            bin_mode,
        } => {
            let logical = map_virtual_to_logical(extents, start, vend_excl);
            let physical = match bin_mode {
                Some(bm) => expand_bin_slices(&logical, *bm),
                None => logical,
            };
            stream_local_file_ranges(path.clone(), physical)
        }
        VirtualBacking::LocalFolder { segments } => {
            let mapped = map_virtual_to_folder(segments, start, vend_excl);
            stream_folder_segments(mapped)
        }
        VirtualBacking::HttpRange {
            url,
            extents,
            bin_mode,
        } => {
            let logical = map_virtual_to_logical(extents, start, vend_excl);
            stream_http_ranges(app.relay_client.clone(), url.clone(), logical, *bin_mode)
        }
    };

    let _ = Arc::strong_count(&app);
    builder
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
