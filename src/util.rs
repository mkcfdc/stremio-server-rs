//! Structured logging with RUST_LOG filtering and URL/secret redaction,
//! plus hashing, token generation, and URL query helpers.

use sha1::{Digest, Sha1};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum LogLevel {
    Error = 1,
    Warn = 2,
    Info = 3,
    Debug = 4,
    Trace = 5,
}

impl LogLevel {
    fn as_str(self) -> &'static str {
        match self {
            Self::Error => "ERROR",
            Self::Warn => "WARN",
            Self::Info => "INFO",
            Self::Debug => "DEBUG",
            Self::Trace => "TRACE",
        }
    }
}

fn configured_level() -> LogLevel {
    static LEVEL: OnceLock<LogLevel> = OnceLock::new();
    *LEVEL.get_or_init(|| {
        let raw = std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into());
        let token = raw
            .split(',')
            .next_back()
            .unwrap_or("info")
            .split('=')
            .next_back()
            .unwrap_or("info")
            .trim()
            .to_ascii_lowercase();
        match token.as_str() {
            "error" => LogLevel::Error,
            "warn" | "warning" => LogLevel::Warn,
            "debug" => LogLevel::Debug,
            "trace" => LogLevel::Trace,
            _ => LogLevel::Info,
        }
    })
}

/// Redact any embedded http(s):// URLs in log strings so stream URLs, TorBox
/// API keys, and add-on transportUrls are never written to logs.
pub fn redact_urls(msg: &str) -> String {
    if !msg.contains("http://") && !msg.contains("https://") {
        return msg.to_string();
    }
    let mut out = String::with_capacity(msg.len());
    let mut rest = msg;
    while let Some(pos) = rest
        .find("http://")
        .into_iter()
        .chain(rest.find("https://"))
        .min()
    {
        out.push_str(&rest[..pos]);
        let tail = &rest[pos..];
        let end = tail
            .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ')' | ']' | ','))
            .unwrap_or(tail.len());
        let raw_url = &tail[..end];
        if let Ok(u) = url::Url::parse(raw_url) {
            let host = u.host_str().unwrap_or("redacted");
            out.push_str(u.scheme());
            out.push_str("://");
            out.push_str(host);
            if let Some(p) = u.port() {
                out.push(':');
                out.push_str(&p.to_string());
            }
            out.push_str("/<redacted>");
        } else {
            out.push_str("<redacted-url>");
        }
        rest = &tail[end..];
    }
    out.push_str(rest);
    out
}

pub fn log_at(level: LogLevel, msg: &str) {
    if level > configured_level() {
        return;
    }
    write_log(level, &redact_urls(msg));
}

/// Log only this server's own HTTPS address. All other URLs remain redacted.
pub(crate) fn log_https_address(url: &str) {
    if LogLevel::Info > configured_level() {
        return;
    }
    let valid = url::Url::parse(url)
        .map(|u| {
            u.scheme() == "https"
                && u.host_str().is_some()
                && u.username().is_empty()
                && u.password().is_none()
                && (u.path().is_empty() || u.path() == "/")
                && u.query().is_none()
                && u.fragment().is_none()
        })
        .unwrap_or(false);
    let msg = format!("HTTPS: server address {}", url);
    write_log(LogLevel::Info, &if valid { msg } else { redact_urls(&msg) });
}

fn write_log(level: LogLevel, safe: &str) {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    eprintln!(
        "ts={} level={} target=stremio_rs msg={:?}",
        ts,
        level.as_str(),
        safe
    );
}

pub fn log(msg: &str) {
    log_at(LogLevel::Info, msg);
}

pub fn log_warn(msg: &str) {
    log_at(LogLevel::Warn, msg);
}

#[allow(dead_code)]
pub fn log_debug(msg: &str) {
    log_at(LogLevel::Debug, msg);
}

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{:02x}", x)).collect()
}

pub(crate) fn hash_id(s: &str) -> String {
    let mut h = Sha1::new();
    h.update(s.as_bytes());
    hex(&h.finalize())[..16].to_string()
}

pub(crate) fn random_token() -> String {
    let mut buf = [0u8; 16];
    let _ = ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut buf);
    hex(&buf)
}

pub(crate) fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(crate) fn query_url(q: &str, names: &[&str]) -> Option<String> {
    for pair in q.split('&') {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if names.contains(&k) {
            let d = percent_decode(v);
            if d.starts_with("http://") || d.starts_with("https://") {
                return Some(d);
            }
            return None;
        }
    }
    None
}

pub(crate) fn query_str(q: &str, names: &[&str]) -> Option<String> {
    for pair in q.split('&') {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if names.contains(&k) && !v.is_empty() {
            return Some(percent_decode(v));
        }
    }
    None
}

pub(crate) fn query_all(q: &str, name: &str) -> Vec<String> {
    let mut out = Vec::new();
    for pair in q.split('&') {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if k == name && !v.is_empty() {
            for item in percent_decode(v).split(',') {
                let t = item.trim();
                if !t.is_empty() {
                    out.push(t.to_string());
                }
            }
        }
    }
    out
}

pub fn safe_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}
