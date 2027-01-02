//! HTTP route handlers for /roku.m3u8, /s/:id/:name, /stop, and /hlsv2/*.

use super::{
    build_copy_vod_playlist, ensure_copy_segments, extract_dovi_info, ffprobe_json, kill_all_jobs,
    kill_job, m3u8, master_stream_inf, roku_job_id, segments, serve_file, start_job_for,
    wait_playlist, ProbeCache,
};
use crate::util::{query_url, random_token, safe_id};
use crate::Shared;
use axum::{
    extract::{Path as AxPath, RawQuery, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use std::collections::HashMap;
use std::time::{Duration, Instant};

async fn check_transcode_capacity(app: &Shared, id: &str) -> Result<(), Response> {
    let jobs = app.jobs.lock().await;
    if !jobs.contains_key(id) && jobs.len() >= app.cfg.max_transcodes {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            format!(
                "max concurrent transcodes ({}) reached",
                app.cfg.max_transcodes
            ),
        )
            .into_response());
    }
    Ok(())
}

pub async fn roku_m3u8(State(app): State<Shared>, RawQuery(q): RawQuery) -> Response {
    let q = q.unwrap_or_default();
    let Some(url) = query_url(&q, &["url", "mediaURL"]) else {
        return (StatusCode::BAD_REQUEST, "missing url").into_response();
    };
    let id = roku_job_id(&url, &q);
    if let Err(resp) = check_transcode_capacity(&app, &id).await {
        return resp;
    }
    let dir = match start_job_for(&app, &id, &url, &q, "roku").await {
        Ok(d) => d,
        Err(resp) => return resp,
    };
    let (dur, probe_ok) = app
        .jobs
        .lock()
        .await
        .get(&id)
        .map(|j| (j.probe.duration, j.probe.ok))
        .unwrap_or((0.0, false));
    // Same responses as the former standalone roku-rs service.
    if !probe_ok {
        kill_job(&app, &id, "probe failed").await;
        return (StatusCode::UNPROCESSABLE_ENTITY, "probe failed").into_response();
    }
    wait_roku_playlist(&app, &id, &dir, Duration::from_secs(120)).await;
    if dur > 0.0 {
        if !dir.join("seg0.ts").exists() {
            kill_job(&app, &id, "failed (no segments)").await;
            return (StatusCode::UNPROCESSABLE_ENTITY, "no segments").into_response();
        }
        ensure_copy_segments(&app, &id).await;
        let starts = app
            .jobs
            .lock()
            .await
            .get(&id)
            .map(|j| j.probe.copy_seg_starts.clone())
            .unwrap_or_default();
        return m3u8(build_copy_vod_playlist(dur, &starts, &format!("s/{}/", id)));
    }
    let txt = tokio::fs::read_to_string(dir.join("index.m3u8"))
        .await
        .unwrap_or_default();
    if !txt.contains("#EXTINF") {
        kill_job(&app, &id, "failed (no segments)").await;
        return (StatusCode::UNPROCESSABLE_ENTITY, "no segments").into_response();
    }
    let mut out = String::new();
    for line in txt.lines() {
        if !line.is_empty() && !line.starts_with('#') {
            out.push_str(&format!("s/{}/{}\n", id, line.trim()));
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    m3u8(out)
}

pub async fn roku_segment(
    State(app): State<Shared>,
    AxPath((id, name)): AxPath<(String, String)>,
) -> Response {
    serve_file(&app, &id, &name).await
}

pub async fn stop_all(State(app): State<Shared>) -> Response {
    let n = app.jobs.lock().await.len();
    kill_all_jobs(&app, "stopped by client").await;
    format!("stopped {}\n", n).into_response()
}

/// Wait until the first segment exists, the job died after falling back to libx264,
/// or `max` elapsed.
async fn wait_roku_playlist(app: &Shared, id: &str, dir: &std::path::Path, max: Duration) {
    let t0 = Instant::now();
    loop {
        if segments(dir) >= 1 || t0.elapsed() > max {
            return;
        }
        let dead = {
            let mut jobs = app.jobs.lock().await;
            match jobs.get_mut(id) {
                None => true,
                Some(j) => {
                    let exited = match j.child.as_mut() {
                        Some(c) => matches!(c.try_wait(), Ok(Some(_))),
                        None => true,
                    };
                    exited && j.fell_back
                }
            }
        };
        if dead {
            tokio::time::sleep(Duration::from_millis(300)).await;
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

pub async fn hlsv2_master(
    State(app): State<Shared>,
    AxPath(id): AxPath<String>,
    RawQuery(q): RawQuery,
) -> Response {
    let q = q.unwrap_or_default();
    if !safe_id(&id) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let Some(url) = query_url(&q, &["mediaURL", "url"]) else {
        return (StatusCode::BAD_REQUEST, "mediaURL required").into_response();
    };
    if let Err(resp) = check_transcode_capacity(&app, &id).await {
        return resp;
    }
    if let Err(resp) = start_job_for(&app, &id, &url, &q, "hlsv2").await {
        return resp;
    }
    let stream_inf = {
        let jobs = app.jobs.lock().await;
        match jobs.get(&id) {
            Some(j) => master_stream_inf(&app.cfg, &j.probe, &j.query),
            None => "#EXT-X-STREAM-INF:BANDWIDTH=5000000,CODECS=\"avc1.64001f,mp4a.40.2\",VIDEO-RANGE=SDR".to_string(),
        }
    };
    // Single variant, muxed audio+video, MPEG-TS. No EXT-X-MEDIA renditions.
    let body = format!(
        "#EXTM3U\n#EXT-X-VERSION:3\n{}\nvideo0.m3u8?{}\n",
        stream_inf, q
    );
    m3u8(body)
}

pub async fn hlsv2_media(
    State(app): State<Shared>,
    AxPath((id, track)): AxPath<(String, String)>,
    RawQuery(q): RawQuery,
) -> Response {
    if !safe_id(&id) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let q = q.unwrap_or_default();
    // /hlsv2/:id/destroy and segment files share this path shape.
    if track == "destroy" {
        kill_job(&app, &id, "destroyed").await;
        return Json(serde_json::json!({"success": true})).into_response();
    }
    if track == "status.json" {
        let dir = app.jobs.lock().await.get(&id).map(|j| j.dir.clone());
        return match dir {
            Some(d) => {
                Json(serde_json::json!({"id": id, "active": true, "segments": segments(&d)}))
                    .into_response()
            }
            None => (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({"active": false})),
            )
                .into_response(),
        };
    }
    if !track.ends_with(".m3u8") {
        return serve_file(&app, &id, &track).await;
    }
    // audio renditions requested by older clients get the same muxed playlist
    let dir = {
        let mut jobs = app.jobs.lock().await;
        match jobs.get_mut(&id) {
            Some(j) => {
                j.touched = Instant::now();
                j.dir.clone()
            }
            None => {
                drop(jobs);
                let Some(url) = query_url(&q, &["mediaURL", "url"]) else {
                    return StatusCode::NOT_FOUND.into_response();
                };
                if let Err(resp) = check_transcode_capacity(&app, &id).await {
                    return resp;
                }
                match start_job_for(&app, &id, &url, &q, "hlsv2").await {
                    Ok(d) => d,
                    Err(resp) => return resp,
                }
            }
        }
    };
    let _ = wait_playlist(&dir, Duration::from_secs(120)).await;
    let dur = app
        .jobs
        .lock()
        .await
        .get(&id)
        .map(|j| j.probe.duration)
        .unwrap_or(0.0);
    if dur > 0.0 {
        if !dir.join("seg0.ts").exists() {
            return (StatusCode::INTERNAL_SERVER_ERROR, "no segments").into_response();
        }
        ensure_copy_segments(&app, &id).await;
        let starts = app
            .jobs
            .lock()
            .await
            .get(&id)
            .map(|j| j.probe.copy_seg_starts.clone())
            .unwrap_or_default();
        return m3u8(build_copy_vod_playlist(dur, &starts, ""));
    }
    let txt = tokio::fs::read_to_string(dir.join("index.m3u8"))
        .await
        .unwrap_or_default();
    if !txt.contains("#EXTINF") {
        return (StatusCode::INTERNAL_SERVER_ERROR, "no segments").into_response();
    }
    let mut out = String::new();
    for line in txt.lines() {
        if !line.is_empty() && !line.starts_with('#') {
            out.push_str(&format!("{}\n", line.trim()));
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    m3u8(out)
}

pub async fn hlsv2_segment(
    State(app): State<Shared>,
    AxPath((id, name)): AxPath<(String, String)>,
) -> Response {
    serve_file(&app, &id, &name).await
}

pub async fn hlsv2_destroy(State(app): State<Shared>, AxPath(id): AxPath<String>) -> Response {
    kill_job(&app, &id, "destroyed").await;
    Json(serde_json::json!({"success": true})).into_response()
}

pub async fn hlsv2_status(State(app): State<Shared>) -> Response {
    let jobs = app.jobs.lock().await;
    let mut m = serde_json::Map::new();
    for (id, j) in jobs.iter() {
        m.insert(id.clone(), serde_json::json!({"segments": segments(&j.dir), "idleMs": j.touched.elapsed().as_millis() as u64}));
    }
    Json(serde_json::Value::Object(m)).into_response()
}

pub async fn hlsv2_probe(State(app): State<Shared>, RawQuery(q): RawQuery) -> Response {
    let q = q.unwrap_or_default();
    let Some(url) = query_url(&q, &["mediaURL", "url"]) else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": "url required"})),
        )
            .into_response();
    };
    let cache_key = ProbeCache::key_for_url(&url);
    if let Some(cached) = app.probe_cache.get(&cache_key).await {
        return Json(cached).into_response();
    }
    let disc_resolved = match app.disc.resolve_if_disc(&app, &url).await {
        Ok(r) => r,
        Err(e) => return e.into_response(),
    };
    let probe_url = disc_resolved
        .as_ref()
        .map(|d| d.virtual_url.clone())
        .unwrap_or(url);
    let v = if let Some(raw) = app.probe_cache.get_raw(&cache_key).await {
        raw
    } else {
        let token = random_token();
        app.tokens.lock().await.insert(token.clone(), probe_url);
        let mut res = ffprobe_json(&app, &token).await;
        app.tokens.lock().await.remove(&token);
        if let (Some(ref d), Some(ref mut raw)) = (&disc_resolved, &mut res) {
            if d.duration_secs > 0.0 {
                if let Some(fmt) = raw.get_mut("format").and_then(|f| f.as_object_mut()) {
                    fmt.insert(
                        "duration".to_string(),
                        serde_json::json!(format!("{:.6}", d.duration_secs)),
                    );
                }
            }
        }
        let Some(raw) = res else {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "probe failed"})),
            )
                .into_response();
        };
        app.probe_cache
            .put_raw(cache_key.clone(), raw.clone())
            .await;
        raw
    };
    // Shape used by stremio-video and the Roku channel: format + streams[{track, codec, width, height, channels, isHdr, isDoVi}]
    let fmt = v.get("format").cloned().unwrap_or(serde_json::json!({}));
    let duration = fmt
        .get("duration")
        .and_then(|d| d.as_str())
        .and_then(|d| d.parse::<f64>().ok())
        .unwrap_or(0.0);
    let bitrate = fmt
        .get("bit_rate")
        .and_then(|d| d.as_str())
        .and_then(|d| d.parse::<u64>().ok())
        .unwrap_or(0);
    let mut streams = Vec::new();
    if let Some(arr) = v.get("streams").and_then(|s| s.as_array()) {
        let mut counters: HashMap<String, u64> = HashMap::new();
        for s in arr {
            let kind = s
                .get("codec_type")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_string();
            let c = counters.entry(kind.clone()).or_insert(0);
            let id = *c;
            *c += 1;
            let tags = s.get("tags").cloned().unwrap_or(serde_json::json!({}));
            let transfer = s
                .get("color_transfer")
                .and_then(|x| x.as_str())
                .unwrap_or("");
            let is_hdr = transfer == "smpte2084" || transfer == "arib-std-b67";
            let (is_dovi, dv_profile, _dv_level, dv_bl_compat_id, dv_el_present) =
                extract_dovi_info(s);
            let mut o = serde_json::json!({
                "id": id,
                "index": s.get("index").cloned().unwrap_or(serde_json::json!(0)),
                "track": kind,
                "codec": s.get("codec_name").cloned().unwrap_or(serde_json::Value::Null),
                "startTime": 0, "startTimeTs": 0, "timescale": 1000,
                "title": tags.get("title").cloned().unwrap_or(serde_json::Value::Null),
                "language": tags.get("language").cloned().unwrap_or(serde_json::Value::Null),
            });
            if kind == "video" {
                o["width"] = s.get("width").cloned().unwrap_or(serde_json::json!(0));
                o["height"] = s.get("height").cloned().unwrap_or(serde_json::json!(0));
                o["profile"] = s.get("profile").cloned().unwrap_or(serde_json::Value::Null);
                o["level"] = s.get("level").cloned().unwrap_or(serde_json::Value::Null);
                o["colorTransfer"] = s
                    .get("color_transfer")
                    .cloned()
                    .unwrap_or(serde_json::Value::Null);
                o["isHdr"] = serde_json::json!(is_hdr);
                o["isDoVi"] = serde_json::json!(is_dovi);
                o["dvProfile"] = serde_json::json!(dv_profile);
                o["dvBlCompatId"] = serde_json::json!(dv_bl_compat_id);
                o["dvElPresent"] =
                    serde_json::json!(if is_dovi { Some(dv_el_present) } else { None });
                o["pixFmt"] = s.get("pix_fmt").cloned().unwrap_or(serde_json::Value::Null);
            } else if kind == "audio" {
                o["channels"] = s.get("channels").cloned().unwrap_or(serde_json::json!(0));
                o["channelLayout"] = s
                    .get("channel_layout")
                    .cloned()
                    .unwrap_or(serde_json::Value::Null);
                o["sampleRate"] = serde_json::json!(s
                    .get("sample_rate")
                    .and_then(|x| x.as_str())
                    .and_then(|x| x.parse::<u64>().ok())
                    .unwrap_or(0));
            }
            let dflag = |k: &str| -> bool {
                s.get("disposition")
                    .and_then(|d| d.get(k))
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0)
                    != 0
            };
            o["default"] = serde_json::json!(dflag("default"));
            o["forced"] = serde_json::json!(dflag("forced"));
            if kind == "audio" {
                o["commentary"] = serde_json::json!(dflag("comment"));
                o["hearingImpaired"] = serde_json::json!(dflag("hearing_impaired"));
                o["visualImpaired"] = serde_json::json!(dflag("visual_impaired"));
            } else if kind == "subtitle" {
                let codec = s.get("codec_name").and_then(|c| c.as_str()).unwrap_or("");
                let bitmap = matches!(
                    codec,
                    "hdmv_pgs_subtitle" | "dvd_subtitle" | "dvb_subtitle" | "xsub"
                );
                o["hearingImpaired"] = serde_json::json!(dflag("hearing_impaired"));
                o["bitmap"] = serde_json::json!(bitmap);
                o["text"] = serde_json::json!(!bitmap);
                if !bitmap {
                    o["vtt"] = serde_json::json!(format!("/embedded/{}.vtt", id));
                }
            }
            if kind == "attachment" {
                let tag = |key: &str| -> Option<&str> {
                    tags.as_object()?
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case(key))
                        .and_then(|(_, v)| v.as_str())
                };
                let filename = tag("filename");
                let mime = tag("mimetype")
                    .filter(|m| !m.is_empty())
                    .unwrap_or_else(|| {
                        let ext = filename
                            .and_then(|f| f.rsplit_once('.'))
                            .map(|(_, e)| e.to_ascii_lowercase())
                            .unwrap_or_default();
                        match (ext.as_str(), s.get("codec_name").and_then(|c| c.as_str())) {
                            ("ttf", _) | (_, Some("ttf")) => "font/ttf",
                            ("otf", _) | (_, Some("otf")) => "font/otf",
                            ("ttc", _) => "font/collection",
                            ("woff", _) => "font/woff",
                            ("woff2", _) => "font/woff2",
                            ("jpg" | "jpeg", _) => "image/jpeg",
                            ("png", _) => "image/png",
                            _ => "application/octet-stream",
                        }
                    });
                o["filename"] = serde_json::json!(filename.unwrap_or(""));
                o["mimeType"] = serde_json::json!(mime);
            }
            streams.push(o);
        }
    }
    let result = serde_json::json!({
        "format": {"name": fmt.get("format_name").cloned().unwrap_or(serde_json::Value::Null), "duration": duration, "bitRate": bitrate},
        "streams": streams,
        "samples": {}
    });
    app.probe_cache.put(cache_key, result.clone()).await;
    Json(result).into_response()
}

// ---------- simple endpoints ----------
