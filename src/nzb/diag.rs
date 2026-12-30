//! Per-request diagnostics for NZB reads. Session keys are hashed before logging.

use super::{NzbEntry, NzbFile};
use axum::{
    body::Body,
    http::{HeaderValue, StatusCode},
    response::{IntoResponse, Response},
};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const FAILURE_TTL: Duration = Duration::from_secs(300);

#[derive(Default)]
pub(super) struct Diag {
    session: String,
    file_idx: usize,
    file: String,
    reason: &'static str,
    providers: usize,
    entry: Option<NzbEntry>,
    failure_key: String,
}

tokio::task_local! {
    pub(super) static DIAG: Mutex<Diag>;
}

#[derive(Clone)]
pub(super) struct Failure {
    time: Instant,
    status: StatusCode,
    message: String,
    code: &'static str,
}

impl Failure {
    pub(super) fn response(&self) -> Response {
        let mut r = (self.status, self.message.clone()).into_response();
        r.headers_mut()
            .insert("x-nzb-error", HeaderValue::from_static(self.code));
        r
    }
}

pub(super) fn safe_text(s: &str) -> String {
    crate::util::redact_urls(s)
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(600)
        .collect()
}

pub(super) fn is_recovery_file(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    [
        ".par2", ".par", ".nfo", ".sfv", ".nzb", ".jpg", ".png", ".url",
    ]
    .iter()
    .any(|e| n.ends_with(e))
}

fn obfuscated(name: &str) -> bool {
    let base = name.rsplit(['/', '\\']).next().unwrap_or(name);
    let stem = base.rsplit_once('.').map(|(s, _)| s).unwrap_or(base);
    (stem.len() >= 12 && stem.chars().all(|c| c.is_ascii_alphanumeric()))
        || (!super::parser::is_video(name)
            && super::parser::archive_type_of(name).is_none()
            && !is_recovery_file(name))
}

fn context(d: &Diag) -> String {
    format!(
        "session={} fileIdx={} file={:?} reason={:?} obfuscated={} providers={}",
        d.session,
        d.file_idx,
        safe_text(&d.file),
        d.reason,
        obfuscated(&d.file),
        d.providers
    )
}

pub(super) fn set(
    key: &str,
    file_idx: usize,
    file: &NzbFile,
    reason: &'static str,
    entry: &NzbEntry,
    failure_key: &str,
) {
    let _ = DIAG.try_with(|d| {
        *d.lock().unwrap_or_else(|e| e.into_inner()) = Diag {
            session: crate::hash_id(key),
            file_idx,
            file: file.name.clone(),
            reason,
            providers: entry.servers.len(),
            entry: Some(entry.clone()),
            failure_key: failure_key.to_string(),
        };
    });
}

pub(super) fn selected() {
    let _ = DIAG.try_with(|d| {
        let d = d.lock().unwrap_or_else(|e| e.into_inner());
        crate::log(&format!("NZB: selected {}", context(&d)));
    });
}

pub(super) fn cached_failure(entry: &NzbEntry, key: &str) -> Option<Failure> {
    let mut map = entry.failures.lock().unwrap_or_else(|e| e.into_inner());
    map.retain(|_, f| f.time.elapsed() < FAILURE_TTL);
    map.get(key).cloned()
}

pub(super) fn classify(status: StatusCode, message: &str, is_rar: bool) -> &'static str {
    if message.contains("nntp article not found") {
        "missing-article"
    } else if message.contains("yEnc ") {
        "yenc-error"
    } else if status == StatusCode::UNPROCESSABLE_ENTITY {
        "unsupported-release"
    } else if is_rar && !message.contains("nntp ") {
        "rar-error"
    } else if message.contains("nntp ") {
        "nntp-error"
    } else {
        "read-error"
    }
}

pub(super) async fn run(fut: impl std::future::Future<Output = Response>) -> Response {
    let response = fut.await;
    let status = response.status();
    if !(status.is_client_error() || status.is_server_error())
        || status == StatusCode::RANGE_NOT_SATISFIABLE
    {
        return response;
    }
    let (parts, body) = response.into_parts();
    let bytes = axum::body::to_bytes(body, 16 * 1024)
        .await
        .unwrap_or_default();
    let message = String::from_utf8_lossy(&bytes).to_string();
    let mut response = Response::from_parts(parts, Body::from(bytes));

    let _ = DIAG.try_with(|d| {
        let d = d.lock().unwrap_or_else(|e| e.into_inner());
        if d.entry.is_none() {
            return;
        }
        let rar = super::parser::archive_type_of(&d.file) == Some("rar")
            || message.to_ascii_lowercase().contains("rar");
        let code = classify(status, &message, rar);
        response
            .headers_mut()
            .insert("x-nzb-error", HeaderValue::from_static(code));
        crate::util::log_warn(&format!(
            "NZB: read failed status={} code={} {} error={:?}",
            status.as_u16(),
            code,
            context(&d),
            safe_text(&message)
        ));
        if matches!(code, "missing-article" | "unsupported-release") {
            if let Some(entry) = &d.entry {
                let mut map = entry.failures.lock().unwrap_or_else(|e| e.into_inner());
                if map.len() < 64 || map.contains_key(&d.failure_key) {
                    map.entry(d.failure_key.clone()).or_insert(Failure {
                        time: Instant::now(),
                        status,
                        message: message.clone(),
                        code,
                    });
                }
            }
        }
    });
    response
}
