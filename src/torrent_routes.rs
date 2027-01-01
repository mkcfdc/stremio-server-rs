//! Axum route dispatchers for BitTorrent endpoints (/:ih/*, /create, /removeAll).

use crate::extras;
use crate::proxy::fallback;
use crate::torrent;
use crate::util::{hash_id, percent_decode, query_str, query_url};
use crate::Shared;
use axum::{
    body::Body,
    extract::{Path as AxPath, RawQuery, State},
    http::{header, HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    Json,
};

pub async fn torrent_two_seg(
    State(app): State<Shared>,
    AxPath((ih, seg)): AxPath<(String, String)>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if torrent::is_info_hash(&ih) {
        if let Some(t) = &app.torrents {
            if seg == "create" {
                let q = uri.query().unwrap_or("");
                return t.handle_create(&ih, &body, q).await;
            }
            if seg == "stats.json" {
                return t.handle_stats_one(&ih, None);
            }
            if seg == "remove" {
                return t.handle_remove(&ih).await;
            }
            if let Ok(idx) = seg.parse::<usize>() {
                let q = uri.query().unwrap_or("");
                return t.handle_stream(&ih, idx, method, &headers, q).await;
            }
        }
    }
    fallback(State(app), method, uri, headers, body.into()).await
}

pub async fn torrent_create_generic(
    State(app): State<Shared>,
    RawQuery(q): RawQuery,
    body: axum::body::Bytes,
) -> Response {
    match &app.torrents {
        Some(t) => {
            t.handle_create_generic(&body, q.as_deref().unwrap_or(""))
                .await
        }
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error": "torrent engine disabled"})),
        )
            .into_response(),
    }
}

pub async fn torrent_three_seg(
    State(app): State<Shared>,
    AxPath((ih, idx_str, third)): AxPath<(String, String, String)>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let qs = uri.query().unwrap_or("");
    // Legacy /:first/:second/thumb.jpg and /:first/:second/hls.m3u8 (supports infoHash or "url"/"file")
    if third == "thumb.jpg" {
        let src = if let Some(u) = query_url(qs, &["from", "url"]) {
            Some(u)
        } else if torrent::is_info_hash(&ih) {
            Some(format!(
                "http://127.0.0.1:{}/{}/{}",
                app.cfg.port, ih, idx_str
            ))
        } else if ih == "url" {
            Some(percent_decode(&idx_str))
        } else {
            None
        };
        if let Some(u) = src {
            return extras::render_thumb(&app, u, query_str(qs, &["at", "time", "ss"])).await;
        }
    }
    if matches!(third.as_str(), "hls.m3u8" | "master.m3u8" | "stream.m3u8") {
        let src = if let Some(u) = query_url(qs, &["from", "url"]) {
            Some(u)
        } else if torrent::is_info_hash(&ih) {
            Some(format!(
                "http://127.0.0.1:{}/{}/{}",
                app.cfg.port, ih, idx_str
            ))
        } else if ih == "url" {
            Some(percent_decode(&idx_str))
        } else {
            None
        };
        if let Some(u) = src {
            let job_id = hash_id(&format!("legacy:{}", u));
            let enc: String = u
                .bytes()
                .map(|b| match b {
                    b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                        (b as char).to_string()
                    }
                    _ => format!("%{:02X}", b),
                })
                .collect();
            let loc = format!("/hlsv2/{}/master.m3u8?mediaURL={}", job_id, enc);
            return Response::builder()
                .status(StatusCode::TEMPORARY_REDIRECT)
                .header(header::LOCATION, loc)
                .body(Body::empty())
                .unwrap_or_else(|_| StatusCode::BAD_REQUEST.into_response());
        }
    }
    if torrent::is_info_hash(&ih) {
        if let (Some(t), Ok(idx)) = (&app.torrents, idx_str.parse::<usize>()) {
            if third == "stats.json" {
                return t.handle_stats_one(&ih, Some(idx));
            }
            return t.handle_stream(&ih, idx, method, &headers, qs).await;
        }
    }
    fallback(State(app), method, uri, headers, body.into()).await
}

pub async fn torrent_remove_all(State(app): State<Shared>) -> Response {
    match &app.torrents {
        Some(t) => t.handle_remove_all().await,
        None => Json(serde_json::json!({"success": true, "removed": 0})).into_response(),
    }
}
