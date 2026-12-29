//! Embedded subtitle timing signatures for subtitle auto-synchronization.
//!
//! Reads the Matroska cue index or MP4 sample tables over byte ranges and emits
//! the v1 signature: raw-deflated, base64url-encoded 250 ms timing bitmaps.

mod bitmap;
mod matroska;
mod mp4;

use crate::Shared;
use axum::http::header;
use futures_util::StreamExt;
use serde_json::Value;
use std::sync::OnceLock;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

pub(super) type Res<T> = Result<T, String>;
pub(super) const LIMIT: usize = 64 * 1024 * 1024;
pub(super) const DAY_MS: f64 = 86_400_000.0;

pub(super) fn err<T>(s: &str) -> Res<T> {
    Err(s.to_string())
}

/// Shared no-redirect HTTP client so we validate redirect schemes without
/// reconstructing TLS state and connection pools on every request.
fn no_redirect_client() -> Result<&'static reqwest::Client, String> {
    static CLIENT: OnceLock<Result<reqwest::Client, String>> = OnceLock::new();
    CLIENT
        .get_or_init(|| {
            reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(std::time::Duration::from_secs(15))
                .timeout(std::time::Duration::from_secs(120))
                .tcp_nodelay(true)
                .build()
                .map_err(|_| "video play URL is not readable".to_string())
        })
        .as_ref()
        .map_err(Clone::clone)
}

pub(super) struct Source {
    url: url::Url,
    app: Shared,
    pub(super) total: u64,
    bytes: usize,
    cache_start: u64,
    cache: Vec<u8>,
}

impl Source {
    pub(super) async fn open(app: Shared, raw: &str) -> Res<Self> {
        let mut u = url::Url::parse(raw).map_err(|_| "videoUrl is required".to_string())?;
        if !matches!(u.scheme(), "http" | "https" | "file") {
            return err("videoUrl is required");
        }
        if u.scheme() == "file" {
            let p = u
                .to_file_path()
                .map_err(|_| "video play URL is not readable".to_string())?;
            let total = tokio::fs::metadata(p)
                .await
                .map_err(|_| "video play URL is not readable".to_string())?
                .len();
            return Ok(Self {
                url: u,
                app,
                total,
                bytes: 0,
                cache_start: 0,
                cache: Vec::new(),
            });
        }
        let client = no_redirect_client()?;
        for hops in 0..=5 {
            let resp = client
                .get(u.clone())
                .header(header::RANGE, "bytes=0-0")
                .header("enginefs-prio", "10")
                .send()
                .await
                .map_err(|_| "video play URL is not readable".to_string())?;
            let status = resp.status();
            if status.is_redirection() {
                if let Some(loc) = resp
                    .headers()
                    .get(header::LOCATION)
                    .and_then(|v| v.to_str().ok())
                {
                    if hops >= 5 {
                        return err("video play URL redirected too many times");
                    }
                    let next = u.join(loc).map_err(|_| {
                        "media play URL redirect protocol is unsupported".to_string()
                    })?;
                    if !matches!(next.scheme(), "http" | "https") {
                        return err("media play URL redirect protocol is unsupported");
                    }
                    u = next;
                    continue;
                }
            }
            if !status.is_success() {
                return err("media play URL is not readable");
            }
            if status.as_u16() != 206 {
                return err("media source does not support byte ranges");
            }
            let total = resp
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.rsplit('/').next())
                .and_then(|v| v.parse::<u64>().ok());
            let Some(total) = total.filter(|t| *t > 0) else {
                return err("media size is unavailable");
            };
            return Ok(Self {
                url: u,
                app,
                total,
                bytes: 0,
                cache_start: 0,
                cache: Vec::new(),
            });
        }
        err("media play URL redirected too many times")
    }

    async fn direct(&mut self, start: u64, len: usize) -> Res<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        if start > self.total || len as u64 > self.total - start {
            return err("invalid media byte range");
        }
        if self.bytes.saturating_add(len) > LIMIT {
            return err("embedded subtitle index exceeded emergency byte ceiling");
        }
        let mut out = Vec::with_capacity(len.min(1024 * 1024));
        if self.url.scheme() == "file" {
            let p = self
                .url
                .to_file_path()
                .map_err(|_| "invalid file URL".to_string())?;
            let mut f = tokio::fs::File::open(p)
                .await
                .map_err(|_| "video play URL is not readable".to_string())?;
            f.seek(std::io::SeekFrom::Start(start))
                .await
                .map_err(|_| "invalid media byte range".to_string())?;
            out.resize(len, 0);
            f.read_exact(&mut out)
                .await
                .map_err(|_| "embedded subtitle index is incomplete".to_string())?;
        } else {
            let resp = self
                .app
                .relay_client
                .get(self.url.clone())
                .header(
                    header::RANGE,
                    format!("bytes={}-{}", start, start + len as u64 - 1),
                )
                .header("enginefs-prio", "10")
                .timeout(std::time::Duration::from_secs(120))
                .send()
                .await
                .map_err(|_| "upstream fetch failed".to_string())?;
            let range_start = resp
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("bytes "))
                .and_then(|v| v.split('-').next())
                .and_then(|v| v.parse::<u64>().ok());
            if resp.status().as_u16() != 206 || range_start != Some(start) {
                return err("media source does not support byte ranges");
            }
            let mut stream = resp.bytes_stream();
            while let Some(chunk) = stream.next().await {
                let chunk =
                    chunk.map_err(|_| "embedded subtitle index is incomplete".to_string())?;
                if out.len() + chunk.len() > len {
                    return err("invalid media byte range");
                }
                out.extend_from_slice(&chunk);
            }
            if out.len() != len {
                return err("embedded subtitle index is incomplete");
            }
        }
        self.bytes += out.len();
        Ok(out)
    }

    pub(super) async fn read(&mut self, start: u64, len: usize) -> Res<Vec<u8>> {
        if start > self.total || len as u64 > self.total - start {
            return err("invalid media byte range");
        }
        let end = start + len as u64;
        if start >= self.cache_start && end <= self.cache_start + self.cache.len() as u64 {
            let a = (start - self.cache_start) as usize;
            return Ok(self.cache[a..a + len].to_vec());
        }
        if len > 16 * 1024 {
            return self.direct(start, len).await;
        }
        let want = ((self.total - start).min(64 * 1024)) as usize;
        let want = want.min(LIMIT.saturating_sub(self.bytes));
        if want < len {
            return err("embedded subtitle index exceeded emergency byte ceiling");
        }
        self.cache = self.direct(start, want).await?;
        self.cache_start = start;
        Ok(self.cache[..len].to_vec())
    }
}

pub async fn inspect(app: Shared, raw: &str, container: Option<&str>) -> Res<Value> {
    let mut src = Source::open(app, raw).await?;
    let hint = container.unwrap_or("").to_ascii_lowercase();
    if hint.contains("matroska") || hint.contains("webm") {
        return matroska::matroska(&mut src).await;
    }
    if hint.contains("mp4") || hint.contains("mov") {
        return mp4::mp4(&mut src).await;
    }
    let n = src.total.min(16) as usize;
    let first = src.read(0, n).await?;
    if first.len() >= 4 && first[..4] == [0x1A, 0x45, 0xDF, 0xA3] {
        matroska::matroska(&mut src).await
    } else if first.len() >= 8 && &first[4..8] == b"ftyp" {
        mp4::mp4(&mut src).await
    } else {
        err("unsupported media container")
    }
}
