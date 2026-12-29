//! Native FTP streaming (/ftp/create, /ftp/create/:key, /ftp/:fileName, /ftp/stream/:key/:fileName).
//!
//! Pure-Rust async FTP client over tokio::net::TcpStream with PASV, TYPE I, SIZE, FEAT/REST,
//! and HTTP Range (206 Partial Content) streaming.

use crate::{archives::parse_byte_range, hash_id, percent_decode, query_str, Shared};
use axum::{
    body::Body,
    extract::{Path as AxPath, RawQuery, State},
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    sync::Mutex,
};

#[derive(Clone, Debug)]
pub struct FtpSpec {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub pass: String,
    pub filepath: String,
    pub size: u64,
    pub supports_seek: bool,
    pub stream_url: String,
}

pub struct FtpManager {
    pub streams: Mutex<HashMap<String, FtpSpec>>,
}

impl FtpManager {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            streams: Mutex::new(HashMap::new()),
        })
    }

    pub async fn evict_idle(&self) {
        let mut map = self.streams.lock().await;
        if map.len() > 64 {
            map.clear();
        }
    }
}

pub fn parse_ftp_url(raw: &str) -> Result<(String, u16, String, String, String), String> {
    let rest = raw
        .strip_prefix("ftp://")
        .ok_or_else(|| "expected ftp:// URL".to_string())?;
    let (authority, path_part) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, "/"),
    };
    let (user, pass, hostport) = if let Some((creds, hp)) = authority.rsplit_once('@') {
        let (u, p) = creds.split_once(':').unwrap_or((creds, ""));
        (percent_decode(u), percent_decode(p), hp)
    } else {
        ("anonymous".into(), "anonymous@".into(), authority)
    };
    let (host, port) = if let Some((h, p)) = hostport.rsplit_once(':') {
        (h.to_string(), p.parse::<u16>().unwrap_or(21))
    } else {
        (hostport.to_string(), 21)
    };
    Ok((host, port, user, pass, percent_decode(path_part)))
}

async fn read_ftp_reply(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
) -> Result<(u16, String), String> {
    let mut full = String::new();
    let mut code: u16 = 0;
    loop {
        let mut line = String::new();
        let n = tokio::time::timeout(Duration::from_secs(10), reader.read_line(&mut line))
            .await
            .map_err(|_| "ftp timeout".to_string())?
            .map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("ftp eof".into());
        }
        full.push_str(&line);
        if line.len() >= 4 {
            if let Ok(c) = line[..3].parse::<u16>() {
                let sep = line.as_bytes()[3];
                if code == 0 {
                    code = c;
                    if sep == b' ' {
                        break;
                    }
                } else if c == code && sep == b' ' {
                    break;
                }
            }
        }
    }
    Ok((code, full))
}

async fn ftp_cmd(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    writer: &mut tokio::net::tcp::OwnedWriteHalf,
    cmd: &str,
) -> Result<(u16, String), String> {
    writer
        .write_all(format!("{}\r\n", cmd).as_bytes())
        .await
        .map_err(|e| e.to_string())?;
    read_ftp_reply(reader).await
}

fn parse_pasv_addr(reply: &str) -> Result<(String, u16), String> {
    let s = reply.find('(').ok_or("no PASV (")? + 1;
    let e = reply[s..].find(')').ok_or("no PASV )")?;
    let nums: Vec<u8> = reply[s..s + e]
        .split(',')
        .filter_map(|p| p.trim().parse::<u8>().ok())
        .collect();
    if nums.len() != 6 {
        return Err("bad PASV tuple".into());
    }
    let ip = format!("{}.{}.{}.{}", nums[0], nums[1], nums[2], nums[3]);
    let port = ((nums[4] as u16) << 8) | (nums[5] as u16);
    Ok((ip, port))
}

async fn ftp_connect_and_auth(
    host: &str,
    port: u16,
    user: &str,
    pass: &str,
) -> Result<
    (
        BufReader<tokio::net::tcp::OwnedReadHalf>,
        tokio::net::tcp::OwnedWriteHalf,
    ),
    String,
> {
    let sock = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect((host, port)))
        .await
        .map_err(|_| "ftp connect timeout".to_string())?
        .map_err(|e| e.to_string())?;
    let (rh, mut wh) = sock.into_split();
    let mut reader = BufReader::new(rh);
    let (code, _) = read_ftp_reply(&mut reader).await?;
    if code / 100 != 2 {
        return Err(format!("ftp greeting {}", code));
    }
    let (c1, _) = ftp_cmd(&mut reader, &mut wh, &format!("USER {}", user)).await?;
    if c1 == 331 {
        let (c2, _) = ftp_cmd(&mut reader, &mut wh, &format!("PASS {}", pass)).await?;
        if c2 / 100 != 2 {
            return Err(format!("ftp auth failed {}", c2));
        }
    } else if c1 / 100 != 2 {
        return Err(format!("ftp user failed {}", c1));
    }
    let _ = ftp_cmd(&mut reader, &mut wh, "TYPE I").await?;
    Ok((reader, wh))
}

async fn probe_ftp(url: &str) -> Result<FtpSpec, String> {
    let (host, port, user, pass, filepath) = parse_ftp_url(url)?;
    let (mut reader, mut writer) = ftp_connect_and_auth(&host, port, &user, &pass).await?;
    let (fc, ftxt) = ftp_cmd(&mut reader, &mut writer, "FEAT")
        .await
        .unwrap_or((500, String::new()));
    let supports_seek = fc / 100 == 2 && ftxt.to_ascii_uppercase().contains("REST");
    let (sc, stxt) = ftp_cmd(&mut reader, &mut writer, &format!("SIZE {}", filepath)).await?;
    if sc != 213 {
        let _ = ftp_cmd(&mut reader, &mut writer, "QUIT").await;
        return Err(format!("SIZE failed: {}", sc));
    }
    let size: u64 = stxt
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or("bad SIZE reply")?;
    let _ = ftp_cmd(&mut reader, &mut writer, "QUIT").await;
    let filename = filepath.rsplit('/').next().unwrap_or("stream.bin");
    let key = hash_id(url);
    Ok(FtpSpec {
        host,
        port,
        user,
        pass,
        filepath: filepath.clone(),
        size,
        supports_seek,
        stream_url: format!("/ftp/stream/{}/{}", key, filename),
    })
}

fn mime_for_ftp(name: &str) -> &'static str {
    let ext = name.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    match ext.as_str() {
        "mp4" | "m4v" => "video/mp4",
        "mkv" => "video/x-matroska",
        "webm" => "video/webm",
        "avi" => "video/x-msvideo",
        "ts" => "video/mp2t",
        "mp3" => "audio/mpeg",
        "txt" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

async fn do_ftp_create(
    app: &Shared,
    explicit_key: Option<String>,
    method: Method,
    qs: &str,
    body: &[u8],
) -> Response {
    let compressed = if method != Method::POST {
        crate::lz::parse(qs)
    } else {
        None
    };
    let mut compressed_key = None;
    let compressed_url = match compressed {
        Some(Err(r)) => return r,
        Some(Ok(payload)) => {
            let Some(u) = payload
                .data
                .get("ftpUrl")
                .and_then(|v| v.as_str())
                .filter(|u| !u.is_empty())
            else {
                return crate::lz::error("Cannot parse JSON data, err 3");
            };
            compressed_key = Some(payload.key);
            Some(u.to_string())
        }
        None => None,
    };
    let legacy_url = if !body.is_empty() {
        serde_json::from_slice::<Value>(body)
            .ok()
            .and_then(|v| {
                v.get("url")
                    .or_else(|| v.get("ftpUrl"))
                    .and_then(|u| u.as_str())
                    .map(|s| s.to_string())
            })
            .or_else(|| query_str(qs, &["url", "from"]))
    } else {
        query_str(qs, &["url", "from"])
    };
    let url = compressed_url.or(legacy_url);
    let Some(url) = url else {
        return (StatusCode::INTERNAL_SERVER_ERROR, "Cannot parse FTP URL").into_response();
    };
    let mut spec = match probe_ftp(&url).await {
        Ok(s) => s,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("ftp error: {}", e),
            )
                .into_response()
        }
    };
    let compressed = compressed_key.is_some();
    let key = compressed_key
        .or(explicit_key)
        .unwrap_or_else(|| hash_id(&url));
    let mut filename = spec
        .filepath
        .rsplit('/')
        .next()
        .unwrap_or("stream.bin")
        .to_string();
    if compressed {
        filename = crate::lz::encode(&filename);
    }
    spec.stream_url = format!("/ftp/stream/{}/{}", key, filename);
    let redirect_to = spec.stream_url.clone();
    app.ftp.streams.lock().await.insert(key.clone(), spec);

    if method == Method::POST {
        Json(json!({ "key": key })).into_response()
    } else {
        Response::builder()
            .status(StatusCode::FOUND)
            .header(header::LOCATION, redirect_to)
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
    }
}

pub async fn ftp_create(
    State(app): State<Shared>,
    method: Method,
    RawQuery(q): RawQuery,
    body: axum::body::Bytes,
) -> Response {
    do_ftp_create(&app, None, method, q.as_deref().unwrap_or(""), &body).await
}

pub async fn ftp_create_with_key(
    State(app): State<Shared>,
    AxPath(create_key): AxPath<String>,
    method: Method,
    RawQuery(q): RawQuery,
    body: axum::body::Bytes,
) -> Response {
    do_ftp_create(
        &app,
        Some(create_key),
        method,
        q.as_deref().unwrap_or(""),
        &body,
    )
    .await
}

pub async fn ftp_create_filename(
    State(app): State<Shared>,
    AxPath(_file_name): AxPath<String>,
    method: Method,
    RawQuery(q): RawQuery,
    body: axum::body::Bytes,
) -> Response {
    do_ftp_create(&app, None, method, q.as_deref().unwrap_or(""), &body).await
}

pub async fn ftp_stream(
    State(app): State<Shared>,
    AxPath((key, _file_name)): AxPath<(String, String)>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let spec = {
        let map = app.ftp.streams.lock().await;
        map.get(&key).cloned()
    };
    let Some(spec) = spec else {
        return (StatusCode::NOT_FOUND, "ftp stream key not found").into_response();
    };
    let mime = mime_for_ftp(&spec.filepath);
    if method == Method::HEAD {
        return Response::builder()
            .status(StatusCode::OK)
            .header(
                header::ACCEPT_RANGES,
                if spec.supports_seek { "bytes" } else { "none" },
            )
            .header(header::CONTENT_LENGTH, spec.size.to_string())
            .header(header::CONTENT_TYPE, mime)
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }

    let range_hdr = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let (status, start, end) = if let Some(rh) = range_hdr {
        if !spec.supports_seek
            && rh != "bytes=0-"
            && rh != format!("bytes=0-{}", spec.size.saturating_sub(1))
        {
            return (StatusCode::METHOD_NOT_ALLOWED, "").into_response();
        }
        match parse_byte_range(rh, spec.size) {
            Some((s, e)) => (StatusCode::PARTIAL_CONTENT, s, e),
            None => {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::CONTENT_RANGE, format!("bytes */{}", spec.size))
                    .body(Body::empty())
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
            }
        }
    } else {
        (StatusCode::OK, 0, spec.size.saturating_sub(1))
    };

    let (mut reader, mut writer) =
        match ftp_connect_and_auth(&spec.host, spec.port, &spec.user, &spec.pass).await {
            Ok(c) => c,
            Err(e) => {
                return (StatusCode::BAD_GATEWAY, format!("ftp connect: {}", e)).into_response()
            }
        };
    let (pc, ptxt) = match ftp_cmd(&mut reader, &mut writer, "PASV").await {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_GATEWAY, e).into_response(),
    };
    if pc != 227 {
        return (StatusCode::BAD_GATEWAY, format!("PASV failed {}", pc)).into_response();
    }
    let (data_ip, data_port) = match parse_pasv_addr(&ptxt) {
        Ok(a) => a,
        Err(e) => return (StatusCode::BAD_GATEWAY, e).into_response(),
    };
    // If PASV returned 0.0.0.0 or unroutable, fall back to control host
    let connect_host = if data_ip == "0.0.0.0" {
        spec.host.clone()
    } else {
        data_ip
    };
    let data_sock = match tokio::time::timeout(
        Duration::from_secs(10),
        TcpStream::connect((connect_host.as_str(), data_port)),
    )
    .await
    {
        Ok(Ok(s)) => s,
        _ => return (StatusCode::BAD_GATEWAY, "ftp data connect failed").into_response(),
    };
    if start > 0 {
        let (rc, _) = match ftp_cmd(&mut reader, &mut writer, &format!("REST {}", start)).await {
            Ok(r) => r,
            Err(e) => return (StatusCode::BAD_GATEWAY, e).into_response(),
        };
        if rc != 350 {
            return (StatusCode::METHOD_NOT_ALLOWED, "REST rejected").into_response();
        }
    }
    let (retr_c, _) =
        match ftp_cmd(&mut reader, &mut writer, &format!("RETR {}", spec.filepath)).await {
            Ok(r) => r,
            Err(e) => return (StatusCode::BAD_GATEWAY, e).into_response(),
        };
    if retr_c / 100 != 1 {
        return (StatusCode::BAD_GATEWAY, format!("RETR failed {}", retr_c)).into_response();
    }

    let len = if spec.size == 0 { 0 } else { end - start + 1 };
    let limited = data_sock.take(len);
    let stream = tokio_util::io::ReaderStream::new(limited);
    // Keep control connection alive briefly and close cleanly after
    tokio::spawn(async move {
        let _ = read_ftp_reply(&mut reader).await;
        let _ = ftp_cmd(&mut reader, &mut writer, "QUIT").await;
    });

    let mut b = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, mime)
        .header(header::CONTENT_LENGTH, len.to_string())
        .header(
            header::ACCEPT_RANGES,
            if spec.supports_seek { "bytes" } else { "none" },
        );
    if status == StatusCode::PARTIAL_CONTENT {
        b = b.header(
            header::CONTENT_RANGE,
            format!("bytes {}-{}/{}", start, end, spec.size),
        );
    }
    b.body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
