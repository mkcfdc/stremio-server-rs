use super::{NntpServerCfg, NzbFile, NzbSegment};
use serde_json::Value;
use std::sync::OnceLock;

pub(super) fn part_regex() -> &'static regex::Regex {
    static RE: OnceLock<regex::Regex> = OnceLock::new();
    RE.get_or_init(|| {
        regex::Regex::new(r"(?:\.part|\.r)(\d+)(?:\.rar)?$").expect("static part regex")
    })
}

fn filename_from_subject(subject: &str, fallback_idx: usize) -> String {
    if let Some(a) = subject.find('"') {
        if let Some(b) = subject[a + 1..].find('"') {
            let name = subject[a + 1..a + 1 + b].trim();
            if !name.is_empty() {
                return name.to_string();
            }
        }
    }
    let cleaned = subject.split_whitespace().next().unwrap_or("");
    if !cleaned.is_empty() {
        cleaned.to_string()
    } else {
        format!("file_{}", fallback_idx)
    }
}

fn xml_attr(tag: &str, name: &str) -> Option<String> {
    let needle = format!("{}=", name);
    let idx = tag.find(&needle)?;
    let rest = tag[idx + needle.len()..].trim_start();
    let quote = rest.chars().next()?;
    if quote != '"' && quote != '\'' {
        return None;
    }
    let end = rest[1..].find(quote)?;
    Some(
        rest[1..1 + end]
            .replace("&quot;", "\"")
            .replace("&amp;", "&")
            .replace("&lt;", "<")
            .replace("&gt;", ">"),
    )
}

pub fn parse_nzb_xml(xml: &str) -> Vec<NzbFile> {
    let mut files = Vec::new();
    let mut search = xml;
    while let Some(fstart) = search.find("<file") {
        let rest = &search[fstart..];
        let Some(fend) = rest.find("</file>") else {
            break;
        };
        let block = &rest[..fend];
        let Some(open_end) = block.find('>') else {
            search = &rest[fend + 7..];
            continue;
        };
        let open_tag = &block[..open_end];
        let subject = xml_attr(open_tag, "subject").unwrap_or_default();
        let name = filename_from_subject(&subject, files.len());

        let mut segments = Vec::new();
        let mut srest = &block[open_end + 1..];
        while let Some(sstart) = srest.find("<segment ") {
            let sblock = &srest[sstart..];
            let Some(send) = sblock.find("</segment>") else {
                break;
            };
            let Some(sopen_end) = sblock.find('>') else {
                srest = &sblock[send + 10..];
                continue;
            };
            let stag = &sblock[..sopen_end];
            let msg_id = sblock[sopen_end + 1..send]
                .trim()
                .replace("&lt;", "<")
                .replace("&gt;", ">")
                .replace("&amp;", "&");
            let bytes = xml_attr(stag, "bytes")
                .and_then(|x| x.parse::<u64>().ok())
                .unwrap_or(0);
            let number = xml_attr(stag, "number")
                .and_then(|x| x.parse::<u32>().ok())
                .unwrap_or((segments.len() + 1) as u32);
            if !msg_id.is_empty() {
                segments.push(NzbSegment {
                    number,
                    bytes,
                    message_id: msg_id,
                });
            }
            srest = &sblock[send + 10..];
        }
        segments.sort_by_key(|s| s.number);
        let estimated_size: u64 = segments.iter().map(|s| s.bytes).sum();
        if !segments.is_empty() {
            files.push(NzbFile {
                name,
                segments,
                estimated_size,
            });
        }
        search = &rest[fend + 7..];
    }
    files
}

/// Pure-Rust yEnc decoder (handles =ybegin, =ypart, =yend, escape '=' bytes, CRLF/LF).
pub fn decode_yenc(raw: &[u8]) -> Result<Vec<u8>, String> {
    let mut in_body = false;
    let mut out = Vec::with_capacity(raw.len());
    for line in raw.split(|&b| b == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.starts_with(b"=ybegin ") {
            in_body = true;
            continue;
        }
        if line.starts_with(b"=ypart ") {
            continue;
        }
        if line.starts_with(b"=yend ") {
            break;
        }
        if !in_body {
            continue;
        }
        let mut i = 0;
        while i < line.len() {
            let b = line[i];
            if b == b'=' {
                i += 1;
                if i < line.len() {
                    out.push(line[i].wrapping_sub(64).wrapping_sub(42));
                }
            } else {
                out.push(b.wrapping_sub(42));
            }
            i += 1;
        }
    }
    if !in_body {
        return Err("not yEnc payload".into());
    }
    Ok(out)
}

pub(super) fn parse_servers_from_json(v: &Value) -> Vec<NntpServerCfg> {
    let mut out = Vec::new();
    let arr = v
        .get("servers")
        .and_then(|s| s.as_array())
        .or_else(|| v.get("nntpServers").and_then(|s| s.as_array()));
    if let Some(list) = arr {
        for item in list {
            if let Some(raw) = item.as_str() {
                if let Some(cfg) = parse_server_url(raw) {
                    out.push(cfg);
                }
                continue;
            }
            let host = item
                .get("host")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .trim();
            if host.is_empty() {
                continue;
            }
            let tls = item
                .get("tls")
                .or_else(|| item.get("ssl"))
                .and_then(|x| x.as_bool())
                .unwrap_or(false);
            let port =
                item.get("port")
                    .and_then(|x| x.as_u64())
                    .unwrap_or(if tls { 563 } else { 119 }) as u16;
            let user = item
                .get("user")
                .or_else(|| item.get("username"))
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_string();
            let pass = item
                .get("pass")
                .or_else(|| item.get("password"))
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .to_string();
            let max_conns = item
                .get("connections")
                .or_else(|| item.get("maxConnections"))
                .and_then(|x| x.as_u64())
                .unwrap_or(4)
                .clamp(1, 32) as usize;
            out.push(NntpServerCfg {
                host: host.to_string(),
                port,
                user,
                pass,
                tls,
                max_conns,
            });
        }
    }
    out
}

/// Stremio sends NNTP servers as nntp(s)://user:pass@host:port/connections.
fn parse_server_url(raw: &str) -> Option<NntpServerCfg> {
    let u = reqwest::Url::parse(raw).ok()?;
    let tls = match u.scheme() {
        "nntp" | "news" => false,
        "nntps" | "nntp+tls" | "news+tls" | "snews" => true,
        _ => return None,
    };
    let host = u
        .host_str()?
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string();
    if host.is_empty() {
        return None;
    }
    Some(NntpServerCfg {
        host,
        port: u.port().unwrap_or(if tls { 563 } else { 119 }),
        user: crate::percent_decode(u.username()),
        pass: crate::percent_decode(u.password().unwrap_or("")),
        tls,
        max_conns: u
            .path()
            .trim_matches('/')
            .parse::<usize>()
            .unwrap_or(4)
            .clamp(1, 32),
    })
}

pub(super) fn nzb_urls(data: &Value) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for name in ["nzbUrls", "urls"] {
        if let Some(a) = data.get(name).and_then(|v| v.as_array()) {
            out.extend(
                a.iter()
                    .filter_map(|v| v.as_str())
                    .filter(|v| !v.is_empty())
                    .map(str::to_string),
            );
        }
    }
    if out.is_empty() {
        for name in ["nzbUrl", "url"] {
            if let Some(u) = data
                .get(name)
                .and_then(|v| v.as_str())
                .filter(|v| !v.is_empty())
            {
                out.push(u.to_string());
                break;
            }
        }
    }
    out
}

pub(super) fn archive_type_of(name: &str) -> Option<&'static str> {
    static RE_RAR: OnceLock<regex::Regex> = OnceLock::new();
    static RE_7Z: OnceLock<regex::Regex> = OnceLock::new();
    static RE_TAR: OnceLock<regex::Regex> = OnceLock::new();
    static RE_TGZ: OnceLock<regex::Regex> = OnceLock::new();
    static RE_ZIP: OnceLock<regex::Regex> = OnceLock::new();
    let n = name.to_ascii_lowercase();
    if RE_RAR
        .get_or_init(|| regex::Regex::new(r"\.rar$|\.r\d+$").expect("re"))
        .is_match(&n)
    {
        Some("rar")
    } else if RE_7Z
        .get_or_init(|| regex::Regex::new(r"\.7z(\.\d+)?$").expect("re"))
        .is_match(&n)
    {
        Some("7zip")
    } else if RE_TAR
        .get_or_init(|| regex::Regex::new(r"\.tar$").expect("re"))
        .is_match(&n)
    {
        Some("tar")
    } else if RE_TGZ
        .get_or_init(|| regex::Regex::new(r"\.tgz$|\.tar\.gz$").expect("re"))
        .is_match(&n)
    {
        Some("tgz")
    } else if RE_ZIP
        .get_or_init(|| regex::Regex::new(r"\.zip$").expect("re"))
        .is_match(&n)
    {
        Some("zip")
    } else {
        None
    }
}

pub(super) fn is_video(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    [".mkv", ".mp4", ".avi", ".ts"]
        .iter()
        .any(|e| n.ends_with(e))
}
