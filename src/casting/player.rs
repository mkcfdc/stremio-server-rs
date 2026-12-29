use crate::{percent_decode, query_str, query_url, Shared};
use axum::{
    body::Body,
    extract::{Path as AxPath, RawQuery, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::Value;
use tokio::process::Command;

fn format_hms(secs: f64) -> String {
    let s = secs.max(0.0) as u64;
    format!("{:02}:{:02}:{:02}", s / 3600, (s % 3600) / 60, s % 60)
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

pub async fn casting_player(
    State(app): State<Shared>,
    AxPath(dev_id): AxPath<String>,
    RawQuery(q): RawQuery,
    body: axum::body::Bytes,
) -> Response {
    let dev = {
        let devs = app.casting.devices.lock().await;
        match devs.get(&dev_id) {
            Some(d) => d.clone(),
            None => {
                return (
                    StatusCode::NOT_FOUND,
                    [(header::CONTENT_TYPE, "text/plain; charset=utf8")],
                    "Device not found",
                )
                    .into_response();
            }
        }
    };

    // Merge query params + JSON/form body params
    let mut params = serde_json::Map::new();
    if let Some(qs) = q.as_deref() {
        for pair in qs.split('&') {
            if pair.is_empty() {
                continue;
            }
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            params.insert(percent_decode(k), Value::String(percent_decode(v)));
        }
    }
    if !body.is_empty() {
        if let Ok(Value::Object(map)) = serde_json::from_slice::<Value>(&body) {
            for (k, v) in map {
                params.insert(k, v);
            }
        } else if let Ok(s) = std::str::from_utf8(&body) {
            for pair in s.split('&') {
                if let Some((k, v)) = pair.split_once('=') {
                    params.insert(percent_decode(k), Value::String(percent_decode(v)));
                }
            }
        }
    }

    let mut players = app.casting.players.lock().await;
    let status = players.entry(dev_id.clone()).or_default();

    // Update mediaStatus from params
    if let Some(v) = params.get("volume") {
        let vol = v
            .as_u64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()));
        if let Some(vol) = vol {
            status.volume = vol.min(100);
            if let Some(ref rc) = dev.rendering_control_url {
                let _ = app
                    .casting
                    .send_dlna_soap(
                        rc,
                        "urn:schemas-upnp-org:service:RenderingControl:1",
                        "SetVolume",
                        &format!("<InstanceID>0</InstanceID><Channel>Master</Channel><DesiredVolume>{}</DesiredVolume>", status.volume),
                    )
                    .await;
            }
        }
    }

    if let Some(v) = params.get("audioTrack") {
        status.audio_track = Some(v.clone());
    }
    if let Some(v) = params.get("subtitlesSrc") {
        status.subtitles_src = v.as_str().filter(|s| !s.is_empty()).map(|s| s.to_string());
    }
    if let Some(v) = params.get("subtitlesDelay") {
        if let Some(d) = v
            .as_f64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
        {
            status.subtitles_delay = d;
        }
    }
    if let Some(v) = params.get("subtitlesSize") {
        if let Some(sz) = v
            .as_u64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
        {
            status.subtitles_size = sz;
        }
    }

    if let Some(v) = params.get("time") {
        if let Some(t) = v
            .as_f64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
        {
            status.time = t;
            if let Some(ref av) = dev.av_transport_url {
                let _ = app
                    .casting
                    .send_dlna_soap(
                        av,
                        "urn:schemas-upnp-org:service:AVTransport:1",
                        "Seek",
                        &format!(
                            "<InstanceID>0</InstanceID><Unit>REL_TIME</Unit><Target>{}</Target>",
                            format_hms(t)
                        ),
                    )
                    .await;
            }
        }
    }

    if let Some(src_val) = params.get("source") {
        let src = src_val.as_str().unwrap_or("");
        if src.is_empty() {
            status.source = None;
            status.state = 5; // Stopped
            status.paused = false;
            if let Some(ref av) = dev.av_transport_url {
                let _ = app
                    .casting
                    .send_dlna_soap(
                        av,
                        "urn:schemas-upnp-org:service:AVTransport:1",
                        "Stop",
                        "<InstanceID>0</InstanceID>",
                    )
                    .await;
            }
        } else {
            status.source = Some(src.to_string());
            status.state = 3; // Playing
            status.paused = false;
            if let Some(ref av) = dev.av_transport_url {
                let _ = app
                    .casting
                    .send_dlna_soap(
                        av,
                        "urn:schemas-upnp-org:service:AVTransport:1",
                        "SetAVTransportURI",
                        &format!(
                            "<InstanceID>0</InstanceID><CurrentURI>{}</CurrentURI><CurrentURIMetaData></CurrentURIMetaData>",
                            xml_escape(src)
                        ),
                    )
                    .await;
                let _ = app
                    .casting
                    .send_dlna_soap(
                        av,
                        "urn:schemas-upnp-org:service:AVTransport:1",
                        "Play",
                        "<InstanceID>0</InstanceID><Speed>1</Speed>",
                    )
                    .await;
            }
        }
    }

    if params.contains_key("stop") {
        status.state = 5;
        status.paused = false;
        status.source = None;
        if let Some(ref av) = dev.av_transport_url {
            let _ = app
                .casting
                .send_dlna_soap(
                    av,
                    "urn:schemas-upnp-org:service:AVTransport:1",
                    "Stop",
                    "<InstanceID>0</InstanceID>",
                )
                .await;
        }
    }

    if let Some(p) = params.get("paused") {
        let is_paused = match p {
            Value::Bool(b) => *b,
            Value::Number(n) => n.as_i64().unwrap_or(0) != 0,
            Value::String(s) => !matches!(s.as_str(), "" | "0" | "false"),
            _ => false,
        };
        status.paused = is_paused;
        status.state = if is_paused { 4 } else { 3 };
        if let Some(ref av) = dev.av_transport_url {
            let action = if is_paused { "Pause" } else { "Play" };
            let inner = if is_paused {
                "<InstanceID>0</InstanceID>"
            } else {
                "<InstanceID>0</InstanceID><Speed>1</Speed>"
            };
            let _ = app
                .casting
                .send_dlna_soap(
                    av,
                    "urn:schemas-upnp-org:service:AVTransport:1",
                    action,
                    inner,
                )
                .await;
        }
    }

    // Chromecast CastV2 control & status polling (port 8009 TLS)
    if dev.dev_type == "chromecast" {
        let has_mutation = params.contains_key("volume")
            || params.contains_key("time")
            || params.contains_key("source")
            || params.contains_key("stop")
            || params.contains_key("paused");
        let port = if dev.port == 0 { 8009 } else { dev.port };
        if let Ok(mut conn) = crate::castv2::CastV2Conn::connect(&dev.host, port).await {
            if !has_mutation {
                // Read-only GET_STATUS poll (safe, zero audio/playback side effects)
                if let Ok(snap) = conn.get_full_status().await {
                    if let Some(v) = snap.volume_pct {
                        status.volume = v;
                    }
                    if let Some(t) = snap.current_time {
                        status.time = t;
                    }
                    if let Some(d) = snap.duration {
                        status.length = d;
                    }
                    if let Some(ref ps) = snap.player_state {
                        status.state = match ps.as_str() {
                            "PLAYING" => 3,
                            "PAUSED" => 4,
                            "BUFFERING" => 2,
                            "IDLE" => 5,
                            _ => status.state,
                        };
                        status.paused = ps == "PAUSED";
                    }
                }
            } else {
                if params.contains_key("volume") {
                    let _ = conn.set_volume(status.volume).await;
                }
                if let Some(src_val) = params.get("source") {
                    let src = src_val.as_str().unwrap_or("");
                    if src.is_empty() {
                        let _ = conn.media_cmd("STOP_APP", None).await;
                    } else {
                        let ct = if src.contains(".m3u8") {
                            "application/x-mpegURL"
                        } else if src.contains(".webm") {
                            "video/webm"
                        } else {
                            "video/mp4"
                        };
                        let _ = conn
                            .launch_and_load(src, ct, status.subtitles_src.as_deref())
                            .await;
                    }
                }
                if params.contains_key("stop") {
                    let _ = conn.media_cmd("STOP_APP", None).await;
                }
                if params.contains_key("time") {
                    let _ = conn.media_cmd("SEEK", Some(status.time)).await;
                }
                if params.contains_key("paused") {
                    let cmd = if status.paused { "PAUSE" } else { "PLAY" };
                    let _ = conn.media_cmd(cmd, None).await;
                }
            }
        }
    }

    Json(status.to_json()).into_response()
}

/// GET /casting/transcode(:ext?) and /casting/convert(:ext?)
pub async fn casting_transcode(State(app): State<Shared>, RawQuery(q): RawQuery) -> Response {
    let qs = q.as_deref().unwrap_or("");
    let src = match query_url(qs, &["video", "from", "url"]) {
        Some(u) => u,
        None => return (StatusCode::BAD_REQUEST, "missing video/from parameter").into_response(),
    };
    let start = query_str(qs, &["time", "start"]);
    let tok = crate::random_token();
    app.tokens.lock().await.insert(tok.clone(), src);
    let local_src = format!("http://127.0.0.1:{}/src/{}", app.cfg.port, tok);

    let mut cmd = Command::new(&app.cfg.ffmpeg);
    cmd.args(["-hide_banner", "-loglevel", "error"]);
    if let Some(ref t) = start {
        cmd.args(["-ss", t]);
    }
    cmd.args([
        "-i", &local_src, "-c:v", "libx264", "-preset", "veryfast", "-c:a", "aac", "-ac", "2",
        "-f", "mpegts", "pipe:1",
    ])
    .stdout(std::process::Stdio::piped())
    .stderr(std::process::Stdio::null());

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("ffmpeg error: {}", e),
            )
                .into_response()
        }
    };
    let stdout = match child.stdout.take() {
        Some(s) => s,
        None => return (StatusCode::INTERNAL_SERVER_ERROR, "no ffmpeg stdout").into_response(),
    };
    let stream = tokio_util::io::ReaderStream::new(stdout);
    // Keep child alive while streaming
    tokio::spawn(async move {
        let _ = child.wait().await;
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "video/mp2t")
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}
