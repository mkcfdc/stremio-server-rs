//! Internal token relay (/src/:token), optional upstream fallback, CORS middleware,
//! and HTTP /proxy routes with opt-in security policy enforcement.

use crate::util::{log, percent_decode, query_str, query_url};
use crate::Shared;
use axum::{
    body::Body,
    extract::{Path as AxPath, RawQuery, State},
    http::{header, HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    Json,
};
use futures_util::StreamExt;

pub async fn relay(
    State(app): State<Shared>,
    AxPath(token): AxPath<String>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let Some(url) = app.tokens.lock().await.get(&token).cloned() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut req = if method == Method::HEAD {
        app.relay_client.head(&url)
    } else {
        app.relay_client.get(&url)
    };
    if let Some(r) = headers.get(header::RANGE) {
        req = req.header(header::RANGE, r.clone());
    }
    let resp = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            log(&format!(
                "relay upstream err connect={} timeout={} redirect={}",
                e.is_connect(),
                e.is_timeout(),
                e.is_redirect()
            ));
            return StatusCode::BAD_GATEWAY.into_response();
        }
    };
    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut out = Response::builder().status(status);
    for h in [
        header::CONTENT_TYPE,
        header::CONTENT_LENGTH,
        header::CONTENT_RANGE,
        header::ACCEPT_RANGES,
        header::ETAG,
        header::LAST_MODIFIED,
    ] {
        if let Some(v) = resp.headers().get(&h) {
            out = out.header(h, v.clone());
        }
    }
    if method == Method::HEAD {
        return out
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
    }
    let stream = resp
        .bytes_stream()
        .map(|r| r.map_err(std::io::Error::other));
    out.body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

#[allow(dead_code)]
pub(crate) async fn fetch_through(
    app: &Shared,
    url: &str,
    method: Method,
    headers: &HeaderMap,
) -> Response {
    let mut req = if method == Method::HEAD {
        app.client.head(url)
    } else {
        app.client.get(url)
    };
    if let Some(r) = headers.get(header::RANGE) {
        req = req.header(header::RANGE, r.clone());
    }
    let resp = match req.send().await {
        Ok(r) => r,
        Err(_) => return StatusCode::BAD_GATEWAY.into_response(),
    };
    stream_response(resp, method == Method::HEAD)
}

pub(crate) fn stream_response(resp: reqwest::Response, head: bool) -> Response {
    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut out = Response::builder().status(status);
    for (k, v) in resp.headers().iter() {
        if k == header::TRANSFER_ENCODING || k == header::CONNECTION {
            continue;
        }
        out = out.header(k.clone(), v.clone());
    }
    if head {
        return out
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
    }
    let stream = resp
        .bytes_stream()
        .map(|r| r.map_err(std::io::Error::other));
    out.body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

/// Reverse-proxy fallback to the Node server for routes not implemented natively.
pub async fn fallback(
    State(app): State<Shared>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if app.cfg.upstream.is_empty() {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "not found"})),
        )
            .into_response();
    }
    let pq = uri.path_and_query().map(|p| p.as_str()).unwrap_or("/");
    let url = format!("{}{}", app.cfg.upstream, pq);
    let mut req = app.client.request(method.clone(), &url);
    for (k, v) in headers.iter() {
        if k == header::HOST || k == header::CONNECTION || k == header::CONTENT_LENGTH {
            continue;
        }
        req = req.header(k.clone(), v.clone());
    }
    let bytes = match axum::body::to_bytes(body, 64 * 1024 * 1024).await {
        Ok(b) => b,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    if !bytes.is_empty() {
        req = req.body(bytes);
    }
    match req.send().await {
        Ok(r) => stream_response(r, method == Method::HEAD),
        Err(_) => (StatusCode::BAD_GATEWAY, "upstream unavailable").into_response(),
    }
}

pub async fn cors(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    if req.method() == Method::OPTIONS {
        let mut r = StatusCode::NO_CONTENT.into_response();
        add_cors(r.headers_mut());
        return r;
    }
    let mut resp = next.run(req).await;
    add_cors(resp.headers_mut());
    if let Some(o) = resp.extensions().get::<ProxyOverrides>().cloned() {
        for name in [
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            header::ACCESS_CONTROL_ALLOW_METHODS,
        ] {
            if let Some(v) = o.0.get(&name) {
                resp.headers_mut().insert(name, v.clone());
            }
        }
    }
    resp
}

pub fn add_cors(h: &mut HeaderMap) {
    h.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    h.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("*"),
    );
    h.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, POST, HEAD, OPTIONS"),
    );
}

// ---------- /proxy ----------

async fn do_proxy(
    app: &Shared,
    target_url: &str,
    extra_headers: &[(String, String)],
    method: Method,
    req_headers: &HeaderMap,
) -> Response {
    if let Err(reason) = app.cfg.proxy_policy.check_url(target_url).await {
        return (StatusCode::FORBIDDEN, reason).into_response();
    }
    let mut req = if method == Method::HEAD {
        app.relay_client.head(target_url)
    } else {
        app.relay_client.get(target_url)
    };
    if let Some(r) = req_headers.get(header::RANGE) {
        req = req.header(header::RANGE, r.clone());
    }
    for (k, v) in extra_headers {
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            req = req.header(hn, hv);
        }
    }
    let resp = match req.send().await {
        Ok(r) => r,
        Err(_) => return (StatusCode::BAD_GATEWAY, "proxy upstream error").into_response(),
    };
    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut out = Response::builder().status(status);
    for h in [
        header::CONTENT_TYPE,
        header::CONTENT_LENGTH,
        header::CONTENT_RANGE,
        header::ACCEPT_RANGES,
        header::ETAG,
        header::LAST_MODIFIED,
    ] {
        if let Some(v) = resp.headers().get(&h) {
            out = out.header(h, v.clone());
        }
    }
    if method == Method::HEAD {
        return out
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
    }
    let stream = resp
        .bytes_stream()
        .map(|r| r.map_err(std::io::Error::other));
    out.body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

pub async fn proxy_query(
    State(app): State<Shared>,
    RawQuery(q): RawQuery,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let q = q.unwrap_or_default();
    let Some(url) = query_url(&q, &["url", "mediaURL"]) else {
        return (StatusCode::BAD_REQUEST, "url required").into_response();
    };
    do_proxy(&app, &url, &[], method, &headers).await
}

pub async fn proxy_path(
    State(app): State<Shared>,
    uri: axum::http::Uri,
    AxPath((opts_raw, rest)): AxPath<(String, String)>,
    RawQuery(q): RawQuery,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let opts = percent_decode(&opts_raw);
    let mut origin = String::new();
    let mut extra: Vec<(String, String)> = Vec::new();
    for pair in opts.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            let dv = percent_decode(v);
            if k == "d" && (dv.starts_with("http://") || dv.starts_with("https://")) {
                origin = dv.trim_end_matches('/').to_string();
            } else if k == "h" {
                if let Some((hk, hv)) = dv.split_once(':') {
                    extra.push((hk.trim().to_string(), hv.trim().to_string()));
                }
            }
        }
    }
    let target = if !origin.is_empty() {
        let qs = q
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(|s| format!("?{}", s))
            .unwrap_or_default();
        format!("{}/{}{}", origin, rest.trim_start_matches('/'), qs)
    } else if let Some(u) = query_str(q.as_deref().unwrap_or(""), &["url"]) {
        if u.starts_with("http://") || u.starts_with("https://") {
            u
        } else {
            return (StatusCode::BAD_REQUEST, "invalid proxy target").into_response();
        }
    } else {
        return (StatusCode::BAD_REQUEST, "missing proxy origin").into_response();
    };
    let mut resp = do_proxy(&app, &target, &extra, method, &headers).await;
    // Split the raw path parameters before decoding so an encoded '&' in a
    // header value stays inside that value.
    let raw_opts = uri.path().split('/').nth(2).unwrap_or("");
    let mut overrides = HeaderMap::new();
    let segments: Vec<String> = if raw_opts.contains('&') {
        raw_opts.split('&').map(percent_decode).collect()
    } else {
        let decoded = percent_decode(raw_opts);
        // A value may itself contain an encoded '&'. Only split a fully
        // encoded segment at decoded separators that begin another option.
        let mut parts = Vec::new();
        let mut rest = decoded.as_str();
        loop {
            let next = rest.match_indices('&').find(|(i, _)| {
                let tail = &rest[i + 1..];
                tail.starts_with("d=") || tail.starts_with("h=") || tail.starts_with("r=")
            });
            match next {
                Some((i, _)) => {
                    parts.push(rest[..i].to_string());
                    rest = &rest[i + 1..];
                }
                None => {
                    parts.push(rest.to_string());
                    break;
                }
            }
        }
        parts
    };
    for segment in segments {
        let Some((k, v)) = segment.split_once('=') else {
            continue;
        };
        if k != "r" {
            continue;
        }
        let v = percent_decode(&v.replace('+', " "));
        let Some((name, value)) = v.split_once(':') else {
            continue;
        };
        let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.trim().as_bytes()),
            HeaderValue::from_str(value.trim()),
        ) else {
            continue;
        };
        if matches!(
            name.as_str(),
            "connection"
                | "transfer-encoding"
                | "keep-alive"
                | "upgrade"
                | "te"
                | "trailer"
                | "proxy-connection"
        ) {
            continue;
        }
        overrides.insert(name, value);
    }
    if !overrides.is_empty() && resp.status() != StatusCode::BAD_GATEWAY {
        let h = resp.headers_mut();
        h.extend(overrides.clone());
        h.insert(
            HeaderName::from_static("x-content-type-options"),
            HeaderValue::from_static("nosniff"),
        );
        h.insert(
            HeaderName::from_static("content-security-policy"),
            HeaderValue::from_static("sandbox"),
        );
        let html = h
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|v| v.to_ascii_lowercase().contains("text/html"))
            .unwrap_or(false);
        if html {
            h.insert(
                header::CONTENT_DISPOSITION,
                HeaderValue::from_static("attachment"),
            );
        }
        resp.extensions_mut().insert(ProxyOverrides(overrides));
    }
    resp
}

#[derive(Clone)]
pub(crate) struct ProxyOverrides(pub HeaderMap);
