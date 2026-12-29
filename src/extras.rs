//! Additional Stremio server v4.23.0 routes:
//! - /yt/:id, /yt/:id.json (YouTube resolution via yt-dlp subprocess)
//! - /tracks/:url (ffprobe track listing)
//! - /subtitleSignature (embedded subtitle timing signature)
//! - /embedded-ass/* (Matroska ASS subtitle & font extraction via ffmpeg/ffprobe)
//! - /hlsv2/:id/source/subtitle/:sub, /hlsv2/:id/source/attachment/:att, /hlsv2/:id/burn
//! - /thumb.jpg, /:first/:second/thumb.jpg (JPEG frame thumbnail via ffmpeg)
//! - /:first/:second/hls.m3u8, /:first/:second/master.m3u8, /:first/:second/stream.m3u8 (legacy HLS)
//! - /favicon.ico
//! - /nzb/* (Usenet NZB endpoints — returns clear error when NNTP streaming is not configured)

use crate::{percent_decode, query_str, query_url, random_token, Shared};
use axum::{
    extract::{Path as AxPath, RawQuery, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};
use tokio::process::Command;

/// GET /yt/:id and /yt/:id.json
pub async fn yt_route(AxPath(raw_id): AxPath<String>) -> Response {
    let (id, want_json) = if let Some(stripped) = raw_id.strip_suffix(".json") {
        (stripped.to_string(), true)
    } else {
        (raw_id, false)
    };
    if id.is_empty()
        || !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return if want_json {
            (
                StatusCode::NOT_FOUND,
                Json(json!({ "err": "invalid video id" })),
            )
                .into_response()
        } else {
            (StatusCode::NOT_FOUND, "").into_response()
        };
    }

    let url = format!("https://www.youtube.com/watch?v={}", id);
    let out = Command::new("yt-dlp")
        .args([
            "-j",
            "--no-warnings",
            "--extractor-args",
            "youtube:player_client=android_vr",
            "-f",
            "best[ext=mp4]/best/b",
            &url,
        ])
        .output()
        .await;

    let out = match out {
        Ok(o) if o.status.success() => o,
        Ok(o) => {
            let msg = String::from_utf8_lossy(&o.stderr).trim().to_string();
            let err = if msg.is_empty() {
                "yt-dlp failed".to_string()
            } else {
                msg
            };
            return if want_json {
                (StatusCode::FORBIDDEN, Json(json!({ "err": err }))).into_response()
            } else {
                (StatusCode::FORBIDDEN, "").into_response()
            };
        }
        Err(_) => {
            return if want_json {
                (
                    StatusCode::FORBIDDEN,
                    Json(json!({ "err": "yt-dlp binary not installed on server" })),
                )
                    .into_response()
            } else {
                (StatusCode::FORBIDDEN, "").into_response()
            };
        }
    };

    let v: Value = match serde_json::from_slice(&out.stdout) {
        Ok(v) => v,
        Err(_) => {
            return if want_json {
                (StatusCode::NOT_FOUND, Json(json!({}))).into_response()
            } else {
                (StatusCode::NOT_FOUND, "").into_response()
            };
        }
    };

    let resolved_url = v.get("url").and_then(|u| u.as_str()).map(|s| s.to_string());

    if want_json {
        if resolved_url.is_some() {
            Json(v).into_response()
        } else {
            (StatusCode::NOT_FOUND, Json(json!({}))).into_response()
        }
    } else if let Some(u) = resolved_url {
        Response::builder()
            .status(StatusCode::MOVED_PERMANENTLY)
            .header(header::LOCATION, u)
            .body(axum::body::Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
    } else {
        (StatusCode::NOT_FOUND, "").into_response()
    }
}

/// GET /tracks/:url — probes tracks via ffprobe, returns JSON array (or [] on error, matching Node).
pub async fn tracks_route(State(app): State<Shared>, AxPath(raw_url): AxPath<String>) -> Response {
    let url = percent_decode(&raw_url);
    if !url.starts_with("http://") && !url.starts_with("https://") {
        return Json(json!([])).into_response();
    }
    let tok = random_token();
    app.tokens.lock().await.insert(tok.clone(), url);
    let local_src = format!("http://127.0.0.1:{}/src/{}", app.cfg.port, tok);

    let out = Command::new(&app.cfg.ffprobe)
        .args([
            "-v",
            "quiet",
            "-print_format",
            "json",
            "-show_streams",
            &local_src,
        ])
        .output()
        .await;
    app.tokens.lock().await.remove(&tok);

    let Ok(out) = out else {
        return Json(json!([])).into_response();
    };
    if !out.status.success() {
        return Json(json!([])).into_response();
    }
    let Ok(v) = serde_json::from_slice::<Value>(&out.stdout) else {
        return Json(json!([])).into_response();
    };
    let mut tracks = Vec::new();
    if let Some(streams) = v.get("streams").and_then(|s| s.as_array()) {
        for s in streams {
            let idx = s.get("index").and_then(|x| x.as_u64()).unwrap_or(0);
            let ctype = s.get("codec_type").and_then(|x| x.as_str()).unwrap_or("");
            let cname = s.get("codec_name").and_then(|x| x.as_str()).unwrap_or("");
            let tags = s.get("tags");
            let lang = tags
                .and_then(|t| t.get("language"))
                .and_then(|x| x.as_str())
                .unwrap_or("und");
            let title = tags
                .and_then(|t| t.get("title"))
                .and_then(|x| x.as_str())
                .unwrap_or("");
            tracks.push(json!({
                "id": idx,
                "type": ctype,
                "codec": cname,
                "lang": lang,
                "title": title,
            }));
        }
    }
    Json(tracks).into_response()
}

/// GET /subtitleSignature?videoUrl=...&container=...
pub async fn subtitle_signature(State(app): State<Shared>, RawQuery(q): RawQuery) -> Response {
    let qs = q.as_deref().unwrap_or("");
    let url = query_str(qs, &["videoUrl", "url"]);
    let container = query_str(qs, &["container"]);
    let result = match url {
        Some(u) => crate::subtitle_sig::inspect(app, &u, container.as_deref()).await,
        None => Err("videoUrl is required".to_string()),
    };
    match result {
        Ok(v) => Json(json!({ "error": null, "result": v })).into_response(),
        Err(e) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "error": e, "result": null })),
        )
            .into_response(),
    }
}

/// GET /embedded-ass/ (metadata), /embedded-ass/fonts, /embedded-ass/font/:font, /embedded-ass/:track
pub async fn embedded_ass_metadata(State(app): State<Shared>, RawQuery(q): RawQuery) -> Response {
    let qs = q.as_deref().unwrap_or("");
    let Some(url) = query_url(qs, &["url", "from", "mediaURL"]) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "missing url parameter" })),
        )
            .into_response();
    };
    let tok = random_token();
    app.tokens.lock().await.insert(tok.clone(), url);
    let local_src = format!("http://127.0.0.1:{}/src/{}", app.cfg.port, tok);
    let out = Command::new(&app.cfg.ffprobe)
        .args([
            "-v",
            "quiet",
            "-print_format",
            "json",
            "-show_streams",
            &local_src,
        ])
        .output()
        .await;
    app.tokens.lock().await.remove(&tok);
    let Ok(out) = out else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "ffprobe failed" })),
        )
            .into_response();
    };
    let v: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|_| json!({}));
    let mut subs = Vec::new();
    let mut fonts = Vec::new();
    if let Some(streams) = v.get("streams").and_then(|s| s.as_array()) {
        for s in streams {
            let ct = s.get("codec_type").and_then(|x| x.as_str()).unwrap_or("");
            let idx = s.get("index").and_then(|x| x.as_u64()).unwrap_or(0);
            if ct == "subtitle" {
                subs.push(json!({
                    "id": idx,
                    "codec": s.get("codec_name").and_then(|x| x.as_str()).unwrap_or(""),
                    "lang": s.get("tags").and_then(|t| t.get("language")).and_then(|x| x.as_str()).unwrap_or("und"),
                }));
            } else if ct == "attachment" {
                let fname = s
                    .get("tags")
                    .and_then(|t| t.get("filename"))
                    .and_then(|x| x.as_str())
                    .unwrap_or("font.ttf");
                fonts.push(json!({ "id": idx, "name": fname }));
            }
        }
    }
    Json(json!({ "subtitles": subs, "fonts": fonts })).into_response()
}

pub async fn embedded_ass_fonts(State(app): State<Shared>, RawQuery(q): RawQuery) -> Response {
    embedded_ass_metadata(State(app), RawQuery(q)).await
}

pub async fn embedded_ass_track(
    State(app): State<Shared>,
    AxPath(track): AxPath<String>,
    RawQuery(q): RawQuery,
) -> Response {
    let qs = q.as_deref().unwrap_or("");
    let Some(url) = query_url(qs, &["url", "from", "mediaURL"]) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "missing url" })),
        )
            .into_response();
    };
    let track_num: usize = track
        .strip_suffix(".ass")
        .unwrap_or(&track)
        .parse()
        .unwrap_or(0);
    extract_subtitle_ass(&app, url, track_num).await
}

pub async fn extract_subtitle_ass(app: &Shared, url: String, track_idx: usize) -> Response {
    let tok = random_token();
    app.tokens.lock().await.insert(tok.clone(), url);
    let local_src = format!("http://127.0.0.1:{}/src/{}", app.cfg.port, tok);
    let map_spec = format!("0:s:{}?", track_idx);
    let out = Command::new(&app.cfg.ffmpeg)
        .args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-i",
            &local_src,
            "-map",
            &map_spec,
            "-f",
            "ass",
            "pipe:1",
        ])
        .output()
        .await;
    app.tokens.lock().await.remove(&tok);
    match out {
        Ok(o) if o.status.success() && !o.stdout.is_empty() => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/x-ssa; charset=utf-8")],
            o.stdout,
        )
            .into_response(),
        _ => (StatusCode::NOT_FOUND, "subtitle track not found").into_response(),
    }
}

/// GET /hlsv2/:id/source/subtitle/:sub
pub async fn hlsv2_source_subtitle(
    State(app): State<Shared>,
    AxPath((id, sub)): AxPath<(String, String)>,
    RawQuery(q): RawQuery,
) -> Response {
    let qs = q.as_deref().unwrap_or("");
    let url = if let Some(u) = query_url(qs, &["mediaURL", "url", "from"]) {
        u
    } else {
        // Look up active job token
        let tok = app.jobs.lock().await.get(&id).map(|j| j.token.clone());
        match tok {
            Some(t) => match app.tokens.lock().await.get(&t).cloned() {
                Some(u) => u,
                None => return (StatusCode::NOT_FOUND, "job source not found").into_response(),
            },
            None => return (StatusCode::NOT_FOUND, "job not found").into_response(),
        }
    };
    let track_num: usize = sub
        .strip_suffix(".ass")
        .unwrap_or(&sub)
        .parse()
        .unwrap_or(0);
    extract_subtitle_ass(&app, url, track_num).await
}

/// GET /hlsv2/:id/source/attachment/:att
pub async fn hlsv2_source_attachment(
    State(app): State<Shared>,
    AxPath((id, att)): AxPath<(String, String)>,
    RawQuery(q): RawQuery,
) -> Response {
    let qs = q.as_deref().unwrap_or("");
    let url = if let Some(u) = query_url(qs, &["mediaURL", "url", "from"]) {
        u
    } else {
        let tok = app.jobs.lock().await.get(&id).map(|j| j.token.clone());
        match tok {
            Some(t) => match app.tokens.lock().await.get(&t).cloned() {
                Some(u) => u,
                None => return (StatusCode::NOT_FOUND, "job source not found").into_response(),
            },
            None => return (StatusCode::NOT_FOUND, "job not found").into_response(),
        }
    };
    let att_idx: usize = att.parse().unwrap_or(0);
    let tmp_dir = app.cfg.cache.join("att").join(random_token());
    let _ = tokio::fs::create_dir_all(&tmp_dir).await;
    let out_file = tmp_dir.join("attachment.bin");

    let tok = random_token();
    app.tokens.lock().await.insert(tok.clone(), url);
    let local_src = format!("http://127.0.0.1:{}/src/{}", app.cfg.port, tok);
    let dump_spec = format!("t:{}", att_idx);
    let res = Command::new(&app.cfg.ffmpeg)
        .args([
            "-hide_banner",
            "-loglevel",
            "error",
            &format!("-dump_attachment:{}", dump_spec),
            out_file.to_str().unwrap_or("attachment.bin"),
            "-i",
            &local_src,
            "-t",
            "0",
            "-f",
            "null",
            "-",
        ])
        .status()
        .await;
    app.tokens.lock().await.remove(&tok);
    let bytes = tokio::fs::read(&out_file).await;
    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
    match (res, bytes) {
        (Ok(_), Ok(b)) if !b.is_empty() => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/octet-stream")],
            b,
        )
            .into_response(),
        _ => (StatusCode::NOT_FOUND, "attachment not found").into_response(),
    }
}

/// GET /hlsv2/:id/burn — acknowledge subtitle burn request
pub async fn hlsv2_burn(State(app): State<Shared>, AxPath(id): AxPath<String>) -> Response {
    let exists = app.jobs.lock().await.contains_key(&id);
    if !exists {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "job not found" })),
        )
            .into_response();
    }
    Json(json!({ "success": true, "id": id })).into_response()
}

/// Extract a single JPEG frame thumbnail via ffmpeg.
pub async fn render_thumb(app: &Shared, url: String, time_sec: Option<String>) -> Response {
    let tok = random_token();
    app.tokens.lock().await.insert(tok.clone(), url);
    let local_src = format!("http://127.0.0.1:{}/src/{}", app.cfg.port, tok);
    let ss = time_sec.unwrap_or_else(|| "5".into());
    let out = Command::new(&app.cfg.ffmpeg)
        .args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-ss",
            &ss,
            "-i",
            &local_src,
            "-frames:v",
            "1",
            "-f",
            "image2",
            "-vcodec",
            "mjpeg",
            "pipe:1",
        ])
        .output()
        .await;
    app.tokens.lock().await.remove(&tok);
    match out {
        Ok(o) if o.status.success() && !o.stdout.is_empty() => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "image/jpeg")],
            o.stdout,
        )
            .into_response(),
        _ => (StatusCode::NOT_FOUND, "thumbnail generation failed").into_response(),
    }
}

/// GET /thumb.jpg?from=...
pub async fn thumb_query(State(app): State<Shared>, RawQuery(q): RawQuery) -> Response {
    let qs = q.as_deref().unwrap_or("");
    let Some(url) = query_url(qs, &["from", "url", "mediaURL"]) else {
        return (StatusCode::BAD_REQUEST, "missing from/url").into_response();
    };
    let time_sec = query_str(qs, &["at", "time", "ss"]);
    render_thumb(&app, url, time_sec).await
}

/// GET /favicon.ico
pub async fn favicon() -> Response {
    StatusCode::NO_CONTENT.into_response()
}
