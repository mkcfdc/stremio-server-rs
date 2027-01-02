//! Safe relative-path normalization and traversal defense for remote file sources.

use crate::percent_decode;

/// Validate a string that will be placed into protocol commands or headers (no CR, LF, or NUL).
pub fn reject_control_chars(s: &str, label: &str) -> Result<(), String> {
    if s.bytes().any(|b| b == 0 || b == b'\r' || b == b'\n') {
        return Err(format!("{} contains forbidden control characters", label));
    }
    Ok(())
}

/// Validate a named source identifier (`[A-Za-z0-9._-]{1,64}`).
pub fn validate_source_name(name: &str) -> Result<(), String> {
    if name.is_empty() || name.len() > 64 {
        return Err("source name must be 1..=64 characters".into());
    }
    if name == "." || name == ".." {
        return Err("invalid source name".into());
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err("source name contains invalid characters".into());
    }
    Ok(())
}

/// Normalize a URL-encoded relative path from `/fs/:source/*path`.
///
/// - Decodes each path segment once (no double-decoding).
/// - Rejects NUL, CR, LF, and ASCII control characters (< 0x20).
/// - Rejects `..` and `.` traversal segments.
/// - Rejects client-supplied backslashes (`\\`) unless `allow_backslash` is true.
/// - Returns a clean slash-separated relative path with no leading or trailing slash.
pub fn normalize_rel_path(raw: &str, allow_backslash: bool) -> Result<String, String> {
    let mut parts: Vec<String> = Vec::new();
    for raw_seg in raw.split('/') {
        if raw_seg.is_empty() {
            continue;
        }
        let seg = percent_decode(raw_seg);
        if seg.is_empty() {
            continue;
        }
        if seg.bytes().any(|b| b < 0x20 || b == 0x7f) {
            return Err("path segment contains control character".into());
        }
        if seg.contains('/') {
            return Err("encoded slash in path segment is not allowed".into());
        }
        if seg.contains('\\') {
            if !allow_backslash {
                return Err("backslash not allowed in path".into());
            }
            for sub in seg.split('\\') {
                if sub.is_empty() {
                    continue;
                }
                if sub == "." || sub == ".." {
                    return Err("path traversal segment is not allowed".into());
                }
                parts.push(sub.to_string());
            }
            continue;
        }
        if seg == "." || seg == ".." {
            return Err("path traversal segment is not allowed".into());
        }
        parts.push(seg);
    }
    if parts.is_empty() {
        return Err("empty file path".into());
    }
    Ok(parts.join("/"))
}

/// Normalize an optional directory path (empty allowed -> `""`).
pub fn normalize_dir_path(raw: &str, allow_backslash: bool) -> Result<String, String> {
    if raw.trim_matches('/').is_empty() {
        return Ok(String::new());
    }
    normalize_rel_path(raw, allow_backslash)
}

/// Join a POSIX-style root (e.g. `/srv/media` or `""`) with a normalized relative path.
pub fn join_posix_root(root: &str, rel: &str) -> String {
    let r = root.trim_end_matches('/');
    let p = rel.trim_start_matches('/');
    if r.is_empty() {
        if p.is_empty() {
            "/".to_string()
        } else {
            format!("/{}", p)
        }
    } else if p.is_empty() {
        r.to_string()
    } else {
        format!("{}/{}", r, p)
    }
}

/// Join an SMB share-relative root (e.g. `Movies` or `""`) with a normalized relative path,
/// returning a backslash-separated SMB path with no leading backslash.
#[cfg_attr(not(any(feature = "fs-smb", test)), allow(dead_code))]
pub fn join_smb_root(root: &str, rel: &str) -> String {
    let r = root.trim_matches(|c| c == '/' || c == '\\');
    let p = rel.trim_matches(|c| c == '/' || c == '\\');
    let combined = match (r.is_empty(), p.is_empty()) {
        (true, true) => String::new(),
        (true, false) => p.to_string(),
        (false, true) => r.to_string(),
        (false, false) => format!("{}/{}", r, p),
    };
    combined
}

/// Verify that a canonicalized POSIX path stays inside `canonical_root`.
#[cfg_attr(not(any(feature = "fs-sftp", test)), allow(dead_code))]
pub fn ensure_within_posix_root(canonical_path: &str, canonical_root: &str) -> Result<(), String> {
    let root = canonical_root.trim_end_matches('/');
    let path = canonical_path.trim_end_matches('/');
    if root.is_empty() || root == "/" {
        if path.starts_with('/') {
            return Ok(());
        }
        return Err("canonical path outside root".into());
    }
    if path == root || path.starts_with(&format!("{}/", root)) {
        Ok(())
    } else {
        Err("resolved symlink escapes configured source root".into())
    }
}

/// Infer a media MIME type from a filename extension.
pub fn mime_for_path(name: &str) -> &'static str {
    let ext = name.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    match ext.as_str() {
        "mp4" | "m4v" => "video/mp4",
        "mkv" => "video/x-matroska",
        "webm" => "video/webm",
        "avi" => "video/x-msvideo",
        "mov" => "video/quicktime",
        "ts" | "m2ts" => "video/mp2t",
        "mp3" => "audio/mpeg",
        "flac" => "audio/flac",
        "m4a" | "aac" => "audio/mp4",
        "ogg" | "opus" => "audio/ogg",
        "srt" => "application/x-subrip",
        "vtt" => "text/vtt; charset=utf-8",
        "ass" | "ssa" => "text/plain; charset=utf-8",
        "txt" | "nfo" => "text/plain; charset=utf-8",
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        _ => "application/octet-stream",
    }
}
