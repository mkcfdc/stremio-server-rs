use super::{NntpServerCfg, NzbFile, NzbSegment};
use flate2::read::GzDecoder;
use serde_json::Value;
use std::io::Read;
use std::sync::OnceLock;

/// Sort key for multi-volume RAR sets:
/// - `.part01.rar`, `.part02.rar`, ... -> (0, part_num)
/// - `.rar` (old-style first volume) -> (1, 0)
/// - `.r00`, `.r01`, ... -> (1, num + 1)
/// - `.s00` ... `.z99` (old-style rollover after `.r99`) -> (1, 1 + (letter - 'r') * 100 + num)
pub(super) fn rar_volume_sort_key(name: &str) -> (u8, u64, String) {
    let lower = name.to_ascii_lowercase();
    static RE_PART: OnceLock<regex::Regex> = OnceLock::new();
    static RE_OLD_R: OnceLock<regex::Regex> = OnceLock::new();
    if let Some(c) = RE_PART
        .get_or_init(|| regex::Regex::new(r"\.part(\d+)\.rar$").expect("re"))
        .captures(&lower)
    {
        if let Ok(n) = c[1].parse::<u64>() {
            return (0, n, lower);
        }
    }
    if lower.ends_with(".rar") {
        return (1, 0, lower);
    }
    if let Some(c) = RE_OLD_R
        .get_or_init(|| regex::Regex::new(r"\.([r-z])(\d{2})$").expect("re"))
        .captures(&lower)
    {
        if let (Some(letter), Ok(n)) = (c[1].chars().next(), c[2].parse::<u64>()) {
            let ord = (letter as u64 - 'r' as u64) * 100 + n;
            return (1, ord.saturating_add(1), lower);
        }
    }
    (2, 0, lower)
}

/// Base name shared by all volumes of one RAR set (lowercased, volume suffix
/// removed), or None when the name is not a RAR volume name.
pub(super) fn rar_set_key(name: &str) -> Option<String> {
    let lower = name.to_ascii_lowercase();
    let base = lower
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(&lower)
        .to_string();
    static RE_PART: OnceLock<regex::Regex> = OnceLock::new();
    static RE_OLD: OnceLock<regex::Regex> = OnceLock::new();
    if let Some(m) = RE_PART
        .get_or_init(|| regex::Regex::new(r"\.part\d+\.rar$").expect("re"))
        .find(&base)
    {
        return Some(base[..m.start()].to_string());
    }
    if let Some(stripped) = base.strip_suffix(".rar") {
        return Some(stripped.to_string());
    }
    if let Some(m) = RE_OLD
        .get_or_init(|| regex::Regex::new(r"\.[r-z]\d{2}$").expect("re"))
        .find(&base)
    {
        return Some(base[..m.start()].to_string());
    }
    None
}

pub(super) fn decode_nzb_bytes(raw: &[u8]) -> Result<String, String> {
    if raw.len() >= 2 && raw[0] == 0x1f && raw[1] == 0x8b {
        let mut dec = GzDecoder::new(raw);
        let mut out = String::new();
        dec.read_to_string(&mut out)
            .map_err(|e| format!("gzip nzb decode: {}", e))?;
        Ok(out)
    } else {
        Ok(String::from_utf8_lossy(raw).into_owned())
    }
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
    // Look for a token with a recognizable media or archive extension.
    for tok in subject.split_whitespace() {
        let t = tok.trim_matches(|c: char| matches!(c, '"' | '\'' | '(' | ')' | '[' | ']'));
        if is_video(t) || archive_type_of(t).is_some() {
            return t.to_string();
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
            .replace("&apos;", "'")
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

/// Decoded yEnc article along with its header metadata.
#[derive(Clone, Debug)]
pub struct YencPart {
    pub data: Vec<u8>,
    /// Total decoded file size from `=ybegin ... size=N`.
    pub file_size: Option<u64>,
    /// 0-based byte offset in the file from `=ypart begin=B` (converted from 1-based).
    pub offset: Option<u64>,
    /// Filename from `=ybegin ... name=...`.
    #[allow(dead_code)]
    pub name: Option<String>,
}

fn parse_yenc_u64(line: &[u8], key: &[u8]) -> Option<u64> {
    let s = std::str::from_utf8(line).ok()?;
    let k = std::str::from_utf8(key).ok()?;
    for tok in s.split_whitespace() {
        if let Some(val) = tok.strip_prefix(k) {
            if let Ok(n) = val.parse::<u64>() {
                return Some(n);
            }
        }
    }
    None
}

fn parse_yenc_name(line: &[u8]) -> Option<String> {
    let s = std::str::from_utf8(line).ok()?;
    let idx = s.find(" name=")?;
    let name = s[idx + 6..].trim();
    if name.is_empty() {
        None
    } else {
        Some(name.to_string())
    }
}

/// Pure-Rust yEnc decoder returning decoded bytes and header offsets/sizes.
pub fn decode_yenc_part(raw: &[u8]) -> Result<YencPart, String> {
    let mut in_body = false;
    let mut file_size = None;
    let mut offset = None;
    let mut name = None;
    let mut out = Vec::with_capacity(raw.len());
    for line in raw.split(|&b| b == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.starts_with(b"=ybegin ") {
            in_body = true;
            file_size = parse_yenc_u64(line, b"size=");
            name = parse_yenc_name(line);
            continue;
        }
        if line.starts_with(b"=ypart ") {
            if let Some(b) = parse_yenc_u64(line, b"begin=") {
                offset = Some(b.saturating_sub(1));
            }
            continue;
        }
        if line.starts_with(b"=yend ") {
            validate_yenc_end(line, &out, offset.is_some())?;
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
    Ok(YencPart {
        data: out,
        file_size,
        offset,
        name,
    })
}

fn validate_yenc_end(line: &[u8], data: &[u8], multipart: bool) -> Result<(), String> {
    if let Some(size) = parse_yenc_u64(line, b"size=") {
        if size != data.len() as u64 {
            return Err(format!(
                "yEnc size mismatch (expected {}, decoded {})",
                size,
                data.len()
            ));
        }
    }
    let text = String::from_utf8_lossy(line);
    let field = if multipart { "pcrc32=" } else { "crc32=" };
    let checksum = text
        .split_whitespace()
        .find_map(|t| t.strip_prefix(field))
        .and_then(|v| u32::from_str_radix(v, 16).ok());
    if let Some(expected) = checksum {
        let mut crc = flate2::Crc::new();
        crc.update(data);
        if crc.sum() != expected {
            return Err(format!(
                "yEnc CRC mismatch (expected {:08x}, decoded {:08x})",
                expected,
                crc.sum()
            ));
        }
    }
    Ok(())
}

/// Pure-Rust yEnc decoder (handles =ybegin, =ypart, =yend, escape '=' bytes, CRLF/LF).
#[allow(dead_code)]
pub fn decode_yenc(raw: &[u8]) -> Result<Vec<u8>, String> {
    decode_yenc_part(raw).map(|p| p.data)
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
        .get_or_init(|| regex::Regex::new(r"\.rar$|\.[r-z]\d{2}$").expect("re"))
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
    [
        ".mkv", ".mp4", ".avi", ".ts", ".m4v", ".webm", ".mov", ".m2ts", ".mpg", ".mpeg", ".wmv",
    ]
    .iter()
    .any(|e| n.ends_with(e))
}

pub(super) fn is_disc_image(name: &str) -> bool {
    crate::disc::detect::is_disc_extension(name)
}

/// True when "sample" appears as its own token in the file name, e.g.
/// "movie-sample.mkv", "movie.sample.mkv" or "Sample/movie.mkv".
/// Unlike is_sample_like, this ignores the size: 1080p samples are often larger than 50 MiB.
pub(crate) fn has_sample_token(name: &str) -> bool {
    static RE_SAMPLE: OnceLock<regex::Regex> = OnceLock::new();
    RE_SAMPLE
        .get_or_init(|| {
            regex::Regex::new(r"(?i)(^|[.\s_\-()\[\]/])sample([.\s_\-()\[\]/]|$)").expect("re")
        })
        .is_match(name)
}

pub(super) fn is_sample_like(name: &str, estimated_size: u64) -> bool {
    // Files of 50 MiB or more stay candidates here; playback selection still prefers a
    // RAR set or a non-sample video over a sample-named file (see pick_playback_file).
    if estimated_size >= 50 * 1024 * 1024 {
        return false;
    }
    has_sample_token(name)
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PlaybackPick {
    Index(usize),
    /// The only playable content is a sample clip.
    OnlySample,
    Nothing,
}

/// Choose the file to stream when the client did not name one.
/// Order: largest video whose name is not a sample, then the first RAR volume
/// (the real video is often packed), then the largest other non-recovery file
/// that is not a sample. A sample is never chosen while a real video or RAR exists.
pub(crate) fn pick_playback_file(files: &[NzbFile]) -> PlaybackPick {
    if let Some((i, _)) = files
        .iter()
        .enumerate()
        .filter(|(_, f)| is_video(&f.name) && !has_sample_token(&f.name))
        .max_by_key(|(_, f)| f.estimated_size)
    {
        return PlaybackPick::Index(i);
    }
    if let Some((i, _)) = files
        .iter()
        .enumerate()
        .filter(|(_, f)| archive_type_of(&f.name) == Some("rar"))
        .min_by_key(|(_, f)| rar_volume_sort_key(&f.name))
    {
        return PlaybackPick::Index(i);
    }
    if let Some((i, _)) = files
        .iter()
        .enumerate()
        .filter(|(_, f)| is_disc_image(&f.name) && !has_sample_token(&f.name))
        .max_by_key(|(_, f)| f.estimated_size)
    {
        return PlaybackPick::Index(i);
    }
    let is_sample_video = |f: &NzbFile| is_video(&f.name) && has_sample_token(&f.name);
    if let Some((i, _)) = files
        .iter()
        .enumerate()
        .filter(|(_, f)| !super::diag::is_recovery_file(&f.name) && !is_sample_video(f))
        .max_by_key(|(_, f)| f.estimated_size)
    {
        return PlaybackPick::Index(i);
    }
    if files.iter().any(is_sample_video) {
        return PlaybackPick::OnlySample;
    }
    PlaybackPick::Nothing
}

/// Load server-side NNTP provider config from env vars (STREMIO_RS_NNTP_*) and/or
/// a private JSON file (STREMIO_RS_NNTP_SERVERS_FILE or <cache_dir>/nntp_servers.json).
/// Credentials loaded here never leave the server in API responses or logs.
pub(super) fn load_local_nntp_servers(cache_dir: &std::path::Path) -> Vec<NntpServerCfg> {
    let mut out = Vec::new();
    if let Ok(host) = std::env::var("STREMIO_RS_NNTP_HOST") {
        let host = host.trim().to_string();
        if !host.is_empty() {
            let tls = std::env::var("STREMIO_RS_NNTP_TLS")
                .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "0" | "false" | "no"))
                .unwrap_or(true);
            let port = std::env::var("STREMIO_RS_NNTP_PORT")
                .ok()
                .and_then(|v| v.trim().parse::<u16>().ok())
                .unwrap_or(if tls { 563 } else { 119 });
            let user = std::env::var("STREMIO_RS_NNTP_USER").unwrap_or_default();
            let pass = std::env::var("STREMIO_RS_NNTP_PASS").unwrap_or_default();
            let max_conns = std::env::var("STREMIO_RS_NNTP_CONNECTIONS")
                .ok()
                .and_then(|v| v.trim().parse::<usize>().ok())
                .unwrap_or(8)
                .clamp(1, 32);
            out.push(NntpServerCfg {
                host,
                port,
                user,
                pass,
                tls,
                max_conns,
            });
        }
    }
    let file_path = std::env::var("STREMIO_RS_NNTP_SERVERS_FILE")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| cache_dir.join("nntp_servers.json"));
    if let Ok(raw) = std::fs::read_to_string(&file_path) {
        if let Ok(v) = serde_json::from_str::<Value>(&raw) {
            let parsed = if v.is_array() {
                parse_servers_from_json(&serde_json::json!({ "servers": v }))
            } else {
                parse_servers_from_json(&v)
            };
            out.extend(parsed);
        }
    }
    out
}

/// Resolve effective NNTP servers:
/// - If the client passed servers with credentials, use them.
/// - If the client passed credential-free host entries, enrich matching hosts from local config
///   (or fall back to local config if none have credentials).
/// - If the client omitted servers (private mode), use local server-configured providers.
pub(super) fn resolve_effective_servers(
    requested: Vec<NntpServerCfg>,
    local: Vec<NntpServerCfg>,
) -> Vec<NntpServerCfg> {
    if requested.is_empty() {
        return local;
    }
    let mut enriched = Vec::with_capacity(requested.len());
    for mut srv in requested {
        if srv.user.is_empty() && srv.pass.is_empty() {
            if let Some(m) = local
                .iter()
                .find(|l| l.host.eq_ignore_ascii_case(&srv.host) && l.port == srv.port)
                .or_else(|| {
                    local
                        .iter()
                        .find(|l| l.host.eq_ignore_ascii_case(&srv.host))
                })
            {
                srv.user = m.user.clone();
                srv.pass = m.pass.clone();
                if srv.max_conns == 4 && m.max_conns != 4 {
                    srv.max_conns = m.max_conns;
                }
            }
        }
        enriched.push(srv);
    }
    if enriched
        .iter()
        .all(|s| s.user.is_empty() && s.pass.is_empty())
        && !local.is_empty()
    {
        for l in local {
            if !enriched
                .iter()
                .any(|e| e.host.eq_ignore_ascii_case(&l.host) && e.port == l.port)
            {
                enriched.push(l);
            }
        }
    }
    enriched
}

/// Position of a named RAR volume within its set, for gap checks:
/// partN -> N-1 (0-based), old style .rar -> 0, .rNN -> NN+1, .sNN.. -> rollover.
pub(super) fn rar_volume_ordinal(name: &str) -> Option<(bool, u64)> {
    let (kind, ord, _) = rar_volume_sort_key(name);
    match kind {
        0 => Some((true, ord.saturating_sub(1))),
        1 => Some((false, ord)),
        _ => None,
    }
}

/// Check that named volumes of one set are numbered contiguously from the first
/// volume. Returns a reason when a volume is missing or duplicated.
pub(super) fn named_rar_gap(names: &[String]) -> Option<String> {
    let mut ords: Vec<(bool, u64)> = Vec::new();
    for n in names {
        ords.push(rar_volume_ordinal(n)?);
    }
    if ords.len() <= 1 {
        return None;
    }
    ords.sort();
    if ords[0].1 != 0 {
        return Some(format!(
            "incomplete RAR set: the first volume is missing ({} volumes listed)",
            ords.len()
        ));
    }
    for w in ords.windows(2) {
        if w[1].1 == w[0].1 {
            return Some("incomplete RAR set: duplicate volume numbers".into());
        }
        if w[1].1 != w[0].1 + 1 {
            return Some(format!(
                "incomplete RAR set: volume {} is missing",
                w[0].1 + 2
            ));
        }
    }
    None
}
