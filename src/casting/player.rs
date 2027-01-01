use crate::{percent_decode, query_str, query_url, Shared};
use axum::http::HeaderMap;
use axum::{
    body::Body,
    extract::{Path as AxPath, RawQuery, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};
use std::time::Duration;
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

fn cast_error(msg: impl Into<String>) -> Response {
    // stremio-core treats a 200 body that is a string or an {error} object as a failure.
    Json(json!({ "error": msg.into() })).into_response()
}

fn num(v: &Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
}

/// Base URL the cast device should use to reach this server.
fn device_base(headers: &HeaderMap, port: u16) -> String {
    let cfg = crate::config::env_or("CAST_PUBLIC_BASE", "");
    if !cfg.trim().is_empty() {
        return cfg.trim().trim_end_matches('/').to_string();
    }
    let base = crate::settings::base_url_from_headers(headers, port, false);
    if let Ok(u) = url::Url::parse(&base) {
        let host = u.host_str().unwrap_or("");
        let bad = host == "localhost"
            || host
                .parse::<std::net::Ipv4Addr>()
                .map(|ip| ip.is_loopback() || ip.octets()[0] == 10 && ip.octets()[1] == 0)
                .unwrap_or(false);
        if !bad {
            return base;
        }
    }
    // Fall back to the host's LAN address is not knowable from a bridge container;
    // keep the request base and let CAST_PUBLIC_BASE override it.
    base
}

fn is_hls(url: &str) -> bool {
    let l = url.to_ascii_lowercase();
    l.contains(".m3u8") || l.contains("/roku.m3u8")
}

/// URL handed to a Chromecast: HLS streams as-is, everything else through /hlsv2
/// (video copied when possible, audio converted to a codec the receiver plays).
fn chromecast_url(base: &str, dev_id: &str, src: &str) -> (String, String, bool) {
    if is_hls(src) {
        return (
            rewrite_local(src, base),
            "application/x-mpegURL".into(),
            true,
        );
    }
    let id = format!(
        "cast-{}",
        dev_id.replace(|c: char| !c.is_ascii_alphanumeric(), "")
    );
    (
        format!(
            "{}/hlsv2/{}/master.m3u8?mediaURL={}",
            base,
            id,
            crate::lz::encode(src)
        ),
        "application/x-mpegURL".into(),
        true,
    )
}

fn rewrite_local(src: &str, base: &str) -> String {
    for h in ["http://127.0.0.1", "http://localhost", "http://0.0.0.0"] {
        if let Some(rest) = src.strip_prefix(h) {
            let rest = rest.trim_start_matches(|c: char| c == ':' || c.is_ascii_digit());
            return format!("{}{}", base, rest);
        }
    }
    src.to_string()
}

/// Subtitles for the Default Media Receiver must be WebVTT served by this server.
fn subtitle_url(base: &str, sub: &str, delay_ms: f64) -> String {
    let mut u = if sub.contains("/subtitles.vtt") {
        rewrite_local(sub, base)
    } else {
        format!("{}/subtitles.vtt?from={}", base, crate::lz::encode(sub))
    };
    if delay_ms != 0.0 && !u.contains("offset=") {
        u.push_str(&format!(
            "{}offset={}",
            if u.contains('?') { "&" } else { "?" },
            delay_ms as i64
        ));
    }
    u
}

/// Extract a Stremio title reference from a cast request.
/// Accepts contentId like `movie/tt123`, `series/tt123:1:2`, or a bare `tt123`
/// with mediaType. Returns (contentId, mediaType).
pub fn roku_title_from(params: &serde_json::Map<String, Value>) -> Option<(String, String)> {
    let get = |k: &str| {
        params
            .get(k)
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_string())
    };
    let cid = get("contentId").or_else(|| get("contentid"));
    let mt = get("mediaType").or_else(|| get("mediatype"));
    if let Some(c) = cid.filter(|c| !c.is_empty()) {
        return normalize_title(&c, mt.as_deref());
    }
    // A source that is itself a title reference (not a URL).
    if let Some(s) = get("source") {
        if !s.contains("://") {
            if let Some(t) = normalize_title(&s, mt.as_deref()) {
                return Some(t);
            }
        }
        // Stream URLs from add-ons often carry the IMDb id in the path.
        if let Some(t) = imdb_in_url(&s, mt.as_deref()) {
            return Some(t);
        }
    }
    None
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 200
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, ':' | '_' | '-' | '.'))
}

fn normalize_title(c: &str, mt: Option<&str>) -> Option<(String, String)> {
    let c = percent_decode(c);
    let (kind, id) = match c.split_once('/') {
        Some((k, rest)) => (k.to_ascii_lowercase(), rest.to_string()),
        None => (mt.unwrap_or("").to_ascii_lowercase(), c.clone()),
    };
    let kind = match kind.as_str() {
        "movie" => "movie",
        "series" | "episode" | "tv" | "show" => "series",
        _ => return None,
    };
    if !valid_id(&id) {
        return None;
    }
    Some((format!("{}/{}", kind, id), kind.to_string()))
}

fn imdb_in_url(u: &str, mt: Option<&str>) -> Option<(String, String)> {
    let bytes = u.as_bytes();
    let mut i = 0;
    while let Some(p) = u[i..].find("tt") {
        let start = i + p;
        let mut end = start + 2;
        while end < bytes.len() && bytes[end].is_ascii_digit() {
            end += 1;
        }
        if end - start >= 7 {
            // include :season:episode if present
            let mut e2 = end;
            for _ in 0..2 {
                if e2 < bytes.len() && bytes[e2] == b':' {
                    let mut k = e2 + 1;
                    while k < bytes.len() && bytes[k].is_ascii_digit() {
                        k += 1;
                    }
                    if k > e2 + 1 {
                        e2 = k;
                    } else {
                        break;
                    }
                }
            }
            let id = &u[start..e2];
            let kind = if e2 > end || mt == Some("series") || mt == Some("episode") {
                "series"
            } else {
                "movie"
            };
            return Some((format!("{}/{}", kind, id), kind.to_string()));
        }
        i = start + 2;
    }
    None
}

async fn roku_launch(
    app: &Shared,
    dev: &crate::casting::CastDevice,
    content_id: &str,
    media_type: &str,
) -> Result<(), String> {
    let port = if dev.port == 0 { 8060 } else { dev.port };
    let url = format!(
        "http://{}:{}/launch/dev?contentId={}&mediaType={}",
        dev.host,
        port,
        crate::lz::encode(content_id),
        crate::lz::encode(media_type)
    );
    let resp = app
        .casting
        .http()
        .post(&url)
        .timeout(Duration::from_secs(6))
        .send()
        .await
        .map_err(|e| format!("Roku unreachable: {}", e.without_url()))?;
    if resp.status().is_success() {
        Ok(())
    } else {
        Err(format!(
            "Roku refused the launch (HTTP {})",
            resp.status().as_u16()
        ))
    }
}

pub async fn casting_player(
    State(app): State<Shared>,
    AxPath(dev_id): AxPath<String>,
    RawQuery(q): RawQuery,
    headers: HeaderMap,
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

    // Work on a copy; the players lock is never held across device network I/O.
    let mut status = {
        let players = app.casting.players.lock().await;
        players.get(&dev_id).cloned().unwrap_or_default()
    };
    let base = device_base(&headers, app.cfg.port);
    let is_roku = dev.dev_type == "roku" || dev.icon == "roku";
    let mut errors: Vec<String> = Vec::new();

    let source_param = params
        .get("source")
        .map(|v| v.as_str().unwrap_or("").to_string());
    let stop_requested = params.contains_key("stop") || matches!(source_param.as_deref(), Some(""));
    let new_source = source_param.clone().filter(|s| !s.is_empty());
    // `time` is in milliseconds (stremio clients send ms).
    let time_ms = params.get("time").and_then(num);

    if let Some(v) = params.get("volume") {
        if let Some(vol) = num(v) {
            // Protocol volume is 0..1; accept 0..100 too.
            let pct = if vol <= 1.0 { vol * 100.0 } else { vol };
            status.volume = (pct.round() as u64).min(100);
        }
    }
    if let Some(v) = params.get("audioTrack") {
        status.audio_track = Some(v.clone());
    }
    let subs_changed = params.contains_key("subtitlesSrc") || params.contains_key("subtitlesDelay");
    if let Some(v) = params.get("subtitlesSrc") {
        status.subtitles_src = v.as_str().filter(|s| !s.is_empty()).map(|s| s.to_string());
    }
    if let Some(v) = params.get("subtitlesDelay") {
        if let Some(d) = num(v) {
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

    if is_roku {
        if let Some(src) = new_source.as_deref() {
            let mut p = params.clone();
            p.entry("source".to_string()).or_insert(json!(src));
            match roku_title_from(&p) {
                Some((cid, mt)) => match roku_launch(&app, &dev, &cid, &mt).await {
                    Ok(()) => {
                        status.source = Some(src.to_string());
                        status.state = 3;
                        status.paused = false;
                    }
                    Err(e) => errors.push(e),
                },
                None => errors.push(
                    "Cannot tell which title this stream belongs to; send contentId=movie/tt... or series/tt..."
                        .into(),
                ),
            }
        } else if params.contains_key("contentId") || params.contains_key("contentid") {
            match roku_title_from(&params) {
                Some((cid, mt)) => {
                    if let Err(e) = roku_launch(&app, &dev, &cid, &mt).await {
                        errors.push(e);
                    }
                }
                None => errors.push("Invalid contentId".into()),
            }
        }
        if stop_requested {
            status.source = None;
            status.state = 5;
            let port = if dev.port == 0 { 8060 } else { dev.port };
            let _ = app
                .casting
                .http()
                .post(format!("http://{}:{}/keypress/Home", dev.host, port))
                .timeout(Duration::from_secs(5))
                .send()
                .await;
        }
    } else if dev.dev_type == "chromecast" {
        let port = if dev.port == 0 { 8009 } else { dev.port };
        let mutation = new_source.is_some()
            || stop_requested
            || time_ms.is_some()
            || params.contains_key("paused")
            || params.contains_key("volume")
            || subs_changed;
        match crate::castv2::CastV2Conn::connect(&dev.host, port).await {
            Err(e) => {
                if mutation {
                    errors.push(format!("Cannot connect to Chromecast: {}", e));
                }
            }
            Ok(mut conn) => {
                if let Some(src) = new_source.as_deref() {
                    let (url, ct, hls) = chromecast_url(&base, &dev_id, src);
                    let sub = status
                        .subtitles_src
                        .as_deref()
                        .map(|s| subtitle_url(&base, s, status.subtitles_delay));
                    let start = time_ms.unwrap_or(0.0).max(0.0) / 1000.0;
                    match conn
                        .launch_and_load_at(&url, &ct, sub.as_deref(), start, hls)
                        .await
                    {
                        Ok(_) => {
                            status.source = Some(src.to_string());
                            status.state = 3;
                            status.paused = false;
                            status.time = start * 1000.0;
                            status.cast_url = Some(url);
                        }
                        Err(e) => errors.push(e),
                    }
                } else if stop_requested {
                    if let Err(e) = conn.media_cmd("STOP_APP", None).await {
                        errors.push(e);
                    }
                    status.source = None;
                    status.state = 5;
                    status.paused = false;
                    status.cast_url = None;
                } else {
                    if subs_changed && status.source.is_some() {
                        let src = status.source.clone().unwrap_or_default();
                        let (url, ct, hls) = chromecast_url(&base, &dev_id, &src);
                        let sub = status
                            .subtitles_src
                            .as_deref()
                            .map(|s| subtitle_url(&base, s, status.subtitles_delay));
                        if let Err(e) = conn
                            .set_subtitles(&url, &ct, sub.as_deref(), hls, status.time / 1000.0)
                            .await
                        {
                            errors.push(e);
                        }
                    }
                    if let Some(t) = time_ms {
                        if let Err(e) = conn.media_cmd("SEEK", Some(t.max(0.0) / 1000.0)).await {
                            errors.push(e);
                        }
                        status.time = t;
                    }
                    if let Some(p) = params.get("paused") {
                        let is_paused = truthy(p);
                        let cmd = if is_paused { "PAUSE" } else { "PLAY" };
                        if let Err(e) = conn.media_cmd(cmd, None).await {
                            errors.push(e);
                        }
                    }
                    if params.contains_key("volume") {
                        if let Err(e) = conn.set_volume(status.volume).await {
                            errors.push(e);
                        }
                    }
                }
                if !mutation {
                    if let Ok(snap) = conn.get_full_status().await {
                        if let Some(v) = snap.volume_pct {
                            status.volume = v;
                        }
                        if let Some(t) = snap.current_time {
                            status.time = t * 1000.0;
                        }
                        if let Some(d) = snap.duration {
                            status.length = d * 1000.0;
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
                }
            }
        }
    } else {
        // DLNA renderer
        let svc = "urn:schemas-upnp-org:service:AVTransport:1";
        if let Some(v) = params.get("volume") {
            if num(v).is_some() {
                if let Some(ref rc) = dev.rendering_control_url {
                    if let Err(e) = app
                        .casting
                        .dlna(
                            rc,
                            "urn:schemas-upnp-org:service:RenderingControl:1",
                            "SetVolume",
                            &format!(
                                "<InstanceID>0</InstanceID><Channel>Master</Channel><DesiredVolume>{}</DesiredVolume>",
                                status.volume
                            ),
                        )
                        .await
                    {
                        errors.push(e);
                    }
                }
            }
        }
        // Source first, then the start position (B5).
        if let Some(src) = new_source.as_deref() {
            let start_s = time_ms.unwrap_or(0.0).max(0.0) / 1000.0;
            let mut play_url = format!(
                "{}/casting/transcode?video={}&time={}",
                base,
                crate::lz::encode(src),
                start_s
            );
            if let Some(sub) = status.subtitles_src.as_deref() {
                play_url.push_str(&format!("&subtitles={}", crate::lz::encode(sub)));
            }
            let didl = format!(
                "<DIDL-Lite xmlns=\"urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/\" xmlns:dc=\"http://purl.org/dc/elements/1.1/\" xmlns:upnp=\"urn:schemas-upnp-org:metadata-1-0/upnp/\"><item id=\"0\" parentID=\"-1\" restricted=\"1\"><dc:title>Stremio</dc:title><upnp:class>object.item.videoItem</upnp:class><res protocolInfo=\"http-get:*:video/mpeg:DLNA.ORG_OP=00;DLNA.ORG_CI=0\">{}</res></item></DIDL-Lite>",
                xml_escape(&play_url)
            );
            if let Some(ref av) = dev.av_transport_url {
                let r1 = app
                    .casting
                    .dlna(
                        av,
                        svc,
                        "SetAVTransportURI",
                        &format!(
                            "<InstanceID>0</InstanceID><CurrentURI>{}</CurrentURI><CurrentURIMetaData>{}</CurrentURIMetaData>",
                            xml_escape(&play_url),
                            xml_escape(&didl)
                        ),
                    )
                    .await;
                let r2 = app
                    .casting
                    .dlna(
                        av,
                        svc,
                        "Play",
                        "<InstanceID>0</InstanceID><Speed>1</Speed>",
                    )
                    .await;
                match r1.and(r2) {
                    Ok(_) => {
                        status.source = Some(src.to_string());
                        status.state = 3;
                        status.paused = false;
                        status.time = start_s * 1000.0;
                    }
                    Err(e) => errors.push(e),
                }
            } else {
                errors.push("DLNA device has no AVTransport control URL".into());
            }
        } else if stop_requested {
            status.source = None;
            status.state = 5;
            status.paused = false;
            if let Some(ref av) = dev.av_transport_url {
                if let Err(e) = app
                    .casting
                    .dlna(av, svc, "Stop", "<InstanceID>0</InstanceID>")
                    .await
                {
                    errors.push(e);
                }
            }
        } else {
            if let Some(t) = time_ms {
                status.time = t;
                if let Some(ref av) = dev.av_transport_url {
                    if let Err(e) = app
                        .casting
                        .dlna(
                            av,
                            svc,
                            "Seek",
                            &format!(
                                "<InstanceID>0</InstanceID><Unit>REL_TIME</Unit><Target>{}</Target>",
                                format_hms(t.max(0.0) / 1000.0)
                            ),
                        )
                        .await
                    {
                        errors.push(e);
                    }
                }
            }
            if let Some(p) = params.get("paused") {
                let is_paused = truthy(p);
                status.paused = is_paused;
                status.state = if is_paused { 4 } else { 3 };
                if let Some(ref av) = dev.av_transport_url {
                    let (action, inner) = if is_paused {
                        ("Pause", "<InstanceID>0</InstanceID>")
                    } else {
                        ("Play", "<InstanceID>0</InstanceID><Speed>1</Speed>")
                    };
                    if let Err(e) = app.casting.dlna(av, svc, action, inner).await {
                        errors.push(e);
                    }
                }
            }
        }
    }

    if let Some(p) = params.get("paused") {
        if !is_roku {
            let is_paused = truthy(p);
            status.paused = is_paused;
            if status.source.is_some() {
                status.state = if is_paused { 4 } else { 3 };
            }
        }
    }

    if !errors.is_empty() {
        status.state = 7;
        app.casting
            .players
            .lock()
            .await
            .insert(dev_id.clone(), status);
        return cast_error(errors.join("; "));
    }
    let out = status.to_json();
    app.casting
        .players
        .lock()
        .await
        .insert(dev_id.clone(), status);
    Json(out).into_response()
}

fn truthy(p: &Value) -> bool {
    match p {
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_i64().unwrap_or(0) != 0,
        Value::String(s) => !matches!(s.as_str(), "" | "0" | "false"),
        _ => false,
    }
}

/// GET/POST /roku/send?contentId=movie/tt123&mediaType=movie
/// Launches the sideloaded channel on the configured Roku with deep-link params,
/// which opens the title page.
pub async fn roku_send(
    State(app): State<Shared>,
    RawQuery(q): RawQuery,
    body: axum::body::Bytes,
) -> Response {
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
    if let Ok(Value::Object(map)) = serde_json::from_slice::<Value>(&body) {
        for (k, v) in map {
            params.insert(k, v);
        }
    }
    let Some((cid, mt)) = roku_title_from(&params) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "contentId required, e.g. movie/tt0111161 or series/tt0903747:1:1"})),
        )
            .into_response();
    };
    let dev = {
        let devs = app.casting.devices.lock().await;
        devs.values()
            .find(|d| d.dev_type == "roku" || d.icon == "roku")
            .cloned()
    };
    let dev = match dev {
        Some(d) => d,
        None => {
            // Not probed yet or offline: fall back to the configured address.
            match app
                .casting
                .static_specs()
                .into_iter()
                .find(|s| s.kind == "roku")
            {
                Some(s) => crate::casting::CastDevice {
                    facility: "STATIC".into(),
                    id: "roku".into(),
                    name: s.name,
                    host: s.host,
                    location: String::new(),
                    dev_type: "roku".into(),
                    icon: "roku".into(),
                    port: s.port,
                    av_transport_url: None,
                    rendering_control_url: None,
                },
                None => {
                    return (
                        StatusCode::NOT_FOUND,
                        Json(json!({"error": "No Roku configured in CAST_DEVICES"})),
                    )
                        .into_response()
                }
            }
        }
    };
    match roku_launch(&app, &dev, &cid, &mt).await {
        Ok(()) => Json(json!({"ok": true, "device": dev.name, "contentId": cid, "mediaType": mt}))
            .into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({"error": e}))).into_response(),
    }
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
    let tokens_app = app.clone();
    let tok_done = tok.clone();
    tokio::spawn(async move {
        let _ = child.wait().await;
        tokens_app.tokens.lock().await.remove(&tok_done);
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "video/mp2t")
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn map(v: Value) -> serde_json::Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn roku_title_parsing() {
        assert_eq!(
            roku_title_from(&map(
                json!({"contentId": "movie/tt0111161", "mediaType": "movie"})
            )),
            Some(("movie/tt0111161".into(), "movie".into()))
        );
        assert_eq!(
            roku_title_from(&map(json!({"contentId": "series/tt0903747:1:2"}))),
            Some(("series/tt0903747:1:2".into(), "series".into()))
        );
        assert_eq!(
            roku_title_from(&map(
                json!({"contentId": "tt1375666", "mediaType": "movie"})
            )),
            Some(("movie/tt1375666".into(), "movie".into()))
        );
        assert_eq!(
            roku_title_from(&map(
                json!({"source": "https://addon.example/stream/series/tt0903747:2:3.json"})
            )),
            Some(("series/tt0903747:2:3".into(), "series".into()))
        );
        assert_eq!(
            roku_title_from(&map(json!({"source": "https://cdn.example/abc/file.mkv"}))),
            None
        );
        assert_eq!(
            roku_title_from(&map(json!({"contentId": "movie/<bad>"}))),
            None
        );
    }

    #[test]
    fn chromecast_gets_hls_url() {
        let (u, ct, hls) = chromecast_url(
            "http://192.168.0.207:11470",
            "chromecast-192-168-0-223",
            "https://cdn.example/a b.mkv",
        );
        assert!(hls);
        assert_eq!(ct, "application/x-mpegURL");
        assert!(u.starts_with(
            "http://192.168.0.207:11470/hlsv2/cast-chromecast1921680223/master.m3u8?mediaURL="
        ));
        assert!(u.contains("a%20b.mkv"));
        let (u2, _, _) = chromecast_url(
            "http://s:1",
            "x",
            "http://127.0.0.1:11470/hlsv2/j/master.m3u8?mediaURL=a",
        );
        assert_eq!(u2, "http://s:1/hlsv2/j/master.m3u8?mediaURL=a");
    }

    #[test]
    fn subtitles_go_through_vtt_route() {
        let u = subtitle_url("http://s:1", "https://subs.example/en.srt", 0.0);
        assert_eq!(
            u,
            "http://s:1/subtitles.vtt?from=https%3A%2F%2Fsubs.example%2Fen.srt"
        );
    }

    #[test]
    fn hms_from_seconds() {
        assert_eq!(format_hms(371.0), "00:06:11");
    }
}
