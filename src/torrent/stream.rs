use super::util::{mime_for_name, next_media_file, parse_range};
use super::TorrentEngine;
use axum::{
    body::Body,
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use std::collections::HashSet;
use std::io::SeekFrom;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;

const PREFETCH_THRESHOLD: f64 = 0.85;
const PREFETCH_BYTES: u64 = 20 * 1024 * 1024;

impl TorrentEngine {
    pub async fn handle_stream(
        &self,
        info_hash: &str,
        file_idx: usize,
        method: Method,
        headers: &HeaderMap,
    ) -> Response {
        let handle = match self.ensure_torrent(info_hash, &[], None).await {
            Ok(h) => h,
            Err(e) => return (StatusCode::BAD_GATEWAY, e).into_response(),
        };
        let fname = handle
            .with_metadata(|m| {
                m.file_infos
                    .get(file_idx)
                    .map(|f| f.relative_filename.to_string_lossy().to_string())
            })
            .ok()
            .flatten()
            .unwrap_or_default();
        if fname.is_empty() {
            return (StatusCode::NOT_FOUND, "file index out of range").into_response();
        }
        let ct = mime_for_name(&fname);
        let ih_low = handle.info_hash().as_string().to_ascii_lowercase();
        if method != Method::HEAD {
            let mut desired = HashSet::from([file_idx]);
            // Keep any already-prefetched next file selected so its cached pieces stay active.
            let existing_pf: Vec<usize> = self
                .prefetched
                .lock()
                .await
                .iter()
                .filter(|(h, _)| h == &ih_low)
                .map(|(_, idx)| *idx)
                .collect();
            for idx in existing_pf {
                desired.insert(idx);
            }
            let need_update = {
                let mut af = self.active_files.lock().await;
                if af.get(&ih_low) != Some(&desired) {
                    af.insert(ih_low.clone(), desired.clone());
                    true
                } else {
                    false
                }
            };
            if need_update {
                let sess = self.session.clone();
                let h_upd = handle.clone();
                tokio::spawn(async move {
                    let _ = sess.update_only_files(&h_upd, &desired).await;
                });
            }
        }
        let mut fstream = match handle.clone().stream(file_idx).await {
            Ok(s) => s,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("stream error: {}", e),
                )
                    .into_response()
            }
        };
        let total = fstream.len();
        let range_hdr = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
        let (status, start, end) = if let Some(rh) = range_hdr {
            match parse_range(rh, total) {
                Some((s, e)) => (StatusCode::PARTIAL_CONTENT, s, e),
                None => {
                    return Response::builder()
                        .status(StatusCode::RANGE_NOT_SATISFIABLE)
                        .header(header::CONTENT_RANGE, format!("bytes */{}", total))
                        .body(Body::empty())
                        .unwrap_or_else(|_| StatusCode::RANGE_NOT_SATISFIABLE.into_response());
                }
            }
        } else {
            (StatusCode::OK, 0, total.saturating_sub(1))
        };
        let len = if total == 0 { 0 } else { end - start + 1 };
        let mut b = Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, ct)
            .header(header::ACCEPT_RANGES, "bytes")
            .header(header::CONTENT_LENGTH, len.to_string());
        if status == StatusCode::PARTIAL_CONTENT {
            b = b.header(
                header::CONTENT_RANGE,
                format!("bytes {}-{}/{}", start, end, total),
            );
        }
        if method == Method::HEAD {
            return b
                .body(Body::empty())
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
        }
        // Trigger lightweight 20 MiB prefetch of the next episode when playback passes 85% of this file.
        if total > 0 && ((end + 1) as f64 / total as f64) >= PREFETCH_THRESHOLD {
            let all_files: Vec<(usize, String)> = handle
                .with_metadata(|m| {
                    m.file_infos
                        .iter()
                        .enumerate()
                        .map(|(i, f)| (i, f.relative_filename.to_string_lossy().to_string()))
                        .collect()
                })
                .unwrap_or_default();
            if let Some(next_idx) = next_media_file(&all_files, file_idx) {
                let key = (ih_low.clone(), next_idx);
                let first_time = self.prefetched.lock().await.insert(key);
                if first_time {
                    let mut desired = HashSet::from([file_idx, next_idx]);
                    {
                        let mut af = self.active_files.lock().await;
                        if let Some(cur) = af.get(&ih_low) {
                            desired.extend(cur.iter().copied());
                        }
                        af.insert(ih_low.clone(), desired.clone());
                    }
                    let _ = self.session.update_only_files(&handle, &desired).await;
                    let h2 = handle.clone();
                    tokio::spawn(async move {
                        if let Ok(mut ns) = h2.stream(next_idx).await {
                            let target = ns.len().min(PREFETCH_BYTES);
                            let mut rem = target;
                            let mut buf = [0u8; 64 * 1024];
                            while rem > 0 {
                                let want = (rem as usize).min(buf.len());
                                match tokio::time::timeout(
                                    Duration::from_secs(30),
                                    ns.read(&mut buf[..want]),
                                )
                                .await
                                {
                                    Ok(Ok(0)) | Err(_) | Ok(Err(_)) => break,
                                    Ok(Ok(n)) => rem -= n as u64,
                                }
                            }
                        }
                    });
                }
            }
        }
        if start > 0 {
            if let Err(e) = fstream.seek(SeekFrom::Start(start)).await {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("seek error: {}", e),
                )
                    .into_response();
            }
        }
        let limited = fstream.take(len);
        let stream = ReaderStream::with_capacity(limited, 64 * 1024);
        b.body(Body::from_stream(stream))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
    }
}
