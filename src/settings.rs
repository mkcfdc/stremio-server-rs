//! Settings persistence, server metadata, /heartbeat, /stats.json, /network-info,
//! /device-info, and /health endpoints.

use crate::Shared;
use axum::{
    extract::State,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use std::path::Path;
use tokio::process::Command;

pub const SERVER_VERSION: &str = "4.23.0-rs";

pub async fn heartbeat() -> Json<serde_json::Value> {
    Json(serde_json::json!({"success": true}))
}

pub fn default_settings(cache: &Path) -> serde_json::Map<String, serde_json::Value> {
    let cpath = cache.to_string_lossy().to_string();
    let v = serde_json::json!({
        "serverVersion": "4.23.0-rs",
        "appPath": cpath,
        "cacheRoot": cpath,
        "cacheRootVersion": 0,
        "cacheRootsToClean": [],
        "cacheSize": 2147483648u64,
        "btMaxConnections": 55,
        "btHandshakeTimeout": 20000,
        "btRequestTimeout": 4000,
        "btDownloadSpeedSoftLimit": 2621440,
        "btDownloadSpeedHardLimit": 3670016,
        "btMinPeersForStable": 5,
        "remoteHttps": "",
        "localAddonEnabled": false,
        "transcodeHorsepower": 0.75,
        "transcodeMaxBitRate": 0,
        "transcodeConcurrency": 1,
        "transcodeTrackConcurrency": 1,
        "transcodeHardwareAccel": true,
        "transcodeProfile": null,
        "allTranscodeProfiles": [],
        "transcodeMaxWidth": 1920,
        "proxyStreamsEnabled": false
    });
    let mut map = v.as_object().cloned().unwrap_or_default();
    if let Ok(txt) = std::fs::read_to_string(cache.join("settings.json")) {
        if let Ok(serde_json::Value::Object(saved)) =
            serde_json::from_str::<serde_json::Value>(&txt)
        {
            for (k, val) in saved {
                if k != "serverVersion" {
                    map.insert(k, val);
                }
            }
        }
    }
    map
}

pub(crate) fn base_url_from_headers(headers: &HeaderMap, port: u16, secure: bool) -> String {
    let scheme = if secure { "https" } else { "http" };
    if let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) {
        let h = host.trim();
        if !h.is_empty() && !h.contains('/') && !h.contains(' ') {
            return format!("{}://{}", scheme, h);
        }
    }
    format!("{}://127.0.0.1:{}", scheme, port)
}

fn local_ipv4(addresses: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for a in addresses.split_whitespace() {
        if let Ok(ip) = a.parse::<std::net::Ipv4Addr>() {
            if !ip.is_loopback() && !ip.is_unspecified() && !ip.is_link_local() {
                let ip = ip.to_string();
                if !out.contains(&ip) {
                    out.push(ip);
                }
            }
        }
    }
    out
}

pub async fn get_settings(
    State(app): State<Shared>,
    headers: HeaderMap,
    secure: Option<axum::extract::Extension<crate::tls::SecureTransport>>,
) -> Response {
    let values = app.settings.lock().await.clone();
    let base_url = base_url_from_headers(&headers, app.cfg.port, secure.is_some());
    let mut ips = Vec::new();
    // Behind a published Docker port, the client may reach the server through the
    // host's LAN address rather than the container's own address.
    if let Ok(u) = url::Url::parse(&base_url) {
        if let Some(ip) = u
            .host_str()
            .and_then(|h| h.parse::<std::net::Ipv4Addr>().ok())
        {
            if ip.is_private() {
                ips.push(ip.to_string());
            }
        }
    }
    if let Ok(out) = Command::new("hostname").arg("-I").output().await {
        for ip in local_ipv4(&String::from_utf8_lossy(&out.stdout)) {
            if !ips.contains(&ip) {
                ips.push(ip);
            }
        }
    }
    let mut remote_https = vec![serde_json::json!({"name": "Disabled", "val": ""})];
    remote_https.extend(
        ips.iter()
            .map(|ip| serde_json::json!({"name": ip, "val": ip})),
    );
    Json(serde_json::json!({
        "options": [
            {"id": "localAddonEnabled", "label": "ENABLE_LOCAL_FILES_ADDON", "type": "checkbox"},
            {
                "id": "remoteHttps",
                "label": "ENABLE_REMOTE_HTTPS_CONN",
                "type": "select",
                "class": "https",
                "icon": true,
                "selections": remote_https
            },
            {
                "id": "cacheSize",
                "label": "CACHING",
                "type": "select",
                "class": "caching",
                "icon": true,
                "selections": [
                    {"name": "no caching", "val": 0},
                    {"name": "2GB", "val": 2147483648u64},
                    {"name": "5GB", "val": 5368709120u64},
                    {"name": "10GB", "val": 10737418240u64},
                    {"name": "\u{221e}", "val": null}
                ]
            },
            {
                "id": "cacheRoot",
                "label": "SETTINGS_CACHING_DRIVE",
                "type": "select",
                "class": "caching",
                "supportsDirectory": false,
                "selections": [{"name": "Default", "val": app.cfg.cache.to_string_lossy()}]
            }
        ],
        "values": values,
        "baseUrl": base_url
    }))
    .into_response()
}

pub async fn post_settings(State(app): State<Shared>, body: axum::body::Bytes) -> Response {
    let Ok(serde_json::Value::Object(m)) = serde_json::from_slice::<serde_json::Value>(&body)
    else {
        return (
            StatusCode::BAD_REQUEST,
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({ "error": "Expected a JSON object" })),
        )
            .into_response();
    };
    let mut s = app.settings.lock().await;
    let mut next = s.clone();
    for (k, v) in m {
        if k != "serverVersion" {
            next.insert(k, v);
        }
    }
    let saved = match serde_json::to_string_pretty(&serde_json::Value::Object(next.clone())) {
        Ok(txt) => tokio::fs::write(app.cfg.cache.join("settings.json"), txt)
            .await
            .is_ok(),
        Err(_) => false,
    };
    if !saved {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            [(header::CACHE_CONTROL, "no-store")],
            Json(serde_json::json!({ "error": "Failed to save settings" })),
        )
            .into_response();
    }
    *s = next.clone();
    drop(s);
    if let Some(t) = &app.torrents {
        t.update_settings(&next).await;
    }
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(serde_json::json!({ "success": true })),
    )
        .into_response()
}

pub async fn stats(State(app): State<Shared>) -> Response {
    let mut merged = serde_json::Map::new();
    if !app.cfg.upstream.is_empty() {
        if let Ok(r) = app
            .client
            .get(format!("{}/stats.json", app.cfg.upstream))
            .send()
            .await
        {
            if let Ok(b) = r.bytes().await {
                if let Ok(serde_json::Value::Object(m)) =
                    serde_json::from_slice::<serde_json::Value>(&b)
                {
                    for (k, v) in m {
                        merged.insert(k, v);
                    }
                }
            }
        }
    }
    if let Some(t) = &app.torrents {
        for (k, v) in t.all_stats_map() {
            merged.insert(k, v);
        }
    }
    merged.insert("segmentCache".into(), app.seg_cache.stats_json().await);
    Json(serde_json::Value::Object(merged)).into_response()
}

pub async fn cache_stats(State(app): State<Shared>) -> Response {
    Json(app.seg_cache.stats_json().await).into_response()
}

pub async fn network_info() -> Response {
    let mut ifs = Vec::new();
    if let Ok(out) = Command::new("hostname").arg("-I").output().await {
        for ip in String::from_utf8_lossy(&out.stdout).split_whitespace() {
            ifs.push(ip.to_string());
        }
    }
    Json(serde_json::json!({"availableInterfaces": ifs})).into_response()
}

pub async fn device_info(State(app): State<Shared>) -> Response {
    let mut accelerations: Vec<&str> = Vec::new();
    if Path::new(&app.cfg.vaapi_device).exists() {
        accelerations.push("vaapi");
    }
    Json(serde_json::json!({"availableHardwareAccelerations": accelerations})).into_response()
}

pub async fn health() -> &'static str {
    "ok"
}

// ---------- relay and fallback proxy ----------
