//! Stremio compatibility: file selection, torrent blob decoding and statistics options.

use super::TorrentEngine;
use base64::Engine;
use librqbit::ManagedTorrent;
use regex::Regex;
use serde_json::{json, Value};
use std::sync::OnceLock;

pub(super) fn js_truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().map(|x| x != 0.0).unwrap_or(false),
        Value::String(s) => !s.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

/// stremio-core sends hex (types/streaming_server/request.rs); older clients sent base64.
pub(super) fn decode_blob(blob: &str) -> Result<Vec<u8>, ()> {
    let b = blob.as_bytes();
    if !b.is_empty() && b.len() % 2 == 0 && b.iter().all(|c| c.is_ascii_hexdigit()) {
        let mut out = Vec::with_capacity(b.len() / 2);
        for i in (0..b.len()).step_by(2) {
            let hi = (b[i] as char).to_digit(16).unwrap_or(0);
            let lo = (b[i + 1] as char).to_digit(16).unwrap_or(0);
            out.push(((hi << 4) | lo) as u8);
        }
        // A .torrent file is a bencoded dictionary.
        if out.first() == Some(&b'd') {
            return Ok(out);
        }
    }
    base64::engine::general_purpose::STANDARD
        .decode(blob)
        .map_err(|_| ())
}

struct Patterns {
    se: Regex,
    extra_ep: Regex,
    x: Regex,
    season: Regex,
    episode: Regex,
    dir_season: Regex,
    leading: Regex,
}

fn patterns() -> &'static Patterns {
    static P: OnceLock<Patterns> = OnceLock::new();
    P.get_or_init(|| {
        let r = |s: &str| Regex::new(s).expect("valid episode regex");
        Patterns {
            se: r(r"(?i)(?:^|[^a-z0-9])s([0-9]{1,2})[ ._-]*e([0-9]{1,3})(?:[^0-9]|$)"),
            extra_ep: r(r"(?i)^(?:-?e([0-9]{1,3}))"),
            x: r(r"(?i)(?:^|[^a-z0-9])([0-9]{1,2})x([0-9]{1,3})(?:[^a-z0-9]|$)"),
            season: r(r"(?i)(?:^|[^a-z0-9])season[ ._-]*([0-9]{1,2})"),
            episode: r(r"(?i)(?:^|[^a-z0-9])(?:episode|ep|e)[ ._-]*([0-9]{1,3})(?:[^0-9]|$)"),
            dir_season: r(r"(?i)^s([0-9]{1,2})(?:$|[^a-z0-9])"),
            leading: r(r"^([0-9]{1,3})(?:[ ._-]|$)"),
        }
    })
}

fn num(s: &str) -> u64 {
    s.parse().unwrap_or(u64::MAX)
}

fn season_of(s: &str) -> Option<u64> {
    let p = patterns();
    p.season
        .captures(s)
        .or_else(|| p.dir_season.captures(s))
        .or_else(|| p.se.captures(s))
        .map(|c| num(&c[1]))
}

/// Return (season, episodes) parsed from a torrent-relative path.
fn episode_info(path: &str) -> Option<(u64, Vec<u64>)> {
    let p = patterns();
    let parts: Vec<&str> = path.split(['/', '\\']).filter(|s| !s.is_empty()).collect();
    let file = *parts.last()?;
    let stem = file.rsplit_once('.').map(|(a, _)| a).unwrap_or(file);

    for seg_i in (0..parts.len()).rev().take(3) {
        let seg = if seg_i == parts.len() - 1 {
            stem
        } else {
            parts[seg_i]
        };
        if let Some(c) = p.se.captures(seg) {
            let mut eps = vec![num(&c[2])];
            let ep = c.get(2)?;
            let mut rest = &seg[ep.end()..];
            while let Some(e) = p.extra_ep.captures(rest) {
                eps.push(num(&e[1]));
                rest = &rest[e.get(0)?.end()..];
            }
            return Some((num(&c[1]), eps));
        }
        if let Some(c) = p.x.captures(seg) {
            return Some((num(&c[1]), vec![num(&c[2])]));
        }
    }

    let parent_season = parts[..parts.len() - 1]
        .iter()
        .rev()
        .take(2)
        .find_map(|s| season_of(s));
    let season = p
        .season
        .captures(stem)
        .map(|c| num(&c[1]))
        .or(parent_season)?;
    if let Some(c) = p.episode.captures(stem) {
        return Some((season, vec![num(&c[1])]));
    }
    if parent_season.is_some() {
        if let Some(c) = p.leading.captures(stem) {
            return Some((season, vec![num(&c[1])]));
        }
    }
    None
}

fn is_media(path: &str) -> bool {
    let ext = path
        .rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase())
        .unwrap_or_default();
    matches!(
        ext.as_str(),
        "mkv"
            | "avi"
            | "mp4"
            | "wmv"
            | "vp8"
            | "mov"
            | "mpg"
            | "ts"
            | "m3u8"
            | "webm"
            | "flac"
            | "mp3"
            | "wav"
            | "wma"
            | "aac"
            | "ogg"
            | "m4v"
            | "m2ts"
    )
}

/// Largest matching episode, otherwise the largest media file; -1 if there is no media.
pub(super) fn guess_file_idx(files: &[Value], info: &Value) -> i64 {
    let season = info.get("season").and_then(Value::as_u64);
    let episode = info.get("episode").and_then(Value::as_u64);
    let media: Vec<(usize, &Value)> = files
        .iter()
        .enumerate()
        .filter(|(_, f)| f["path"].as_str().map(is_media).unwrap_or(false))
        .collect();
    let largest = |list: &[(usize, &Value)]| -> Option<i64> {
        let mut best: Option<(usize, u64)> = None;
        for (i, f) in list {
            let len = f["length"].as_u64().unwrap_or(0);
            if best.map(|(_, l)| len > l).unwrap_or(true) {
                best = Some((*i, len));
            }
        }
        best.map(|(i, _)| i as i64)
    };
    if let (Some(season), Some(episode)) = (season, episode) {
        let matches: Vec<(usize, &Value)> = media
            .iter()
            .copied()
            .filter(|(_, f)| {
                f["path"]
                    .as_str()
                    .and_then(episode_info)
                    .map(|(s, eps)| s == season && eps.contains(&episode))
                    .unwrap_or(false)
            })
            .collect();
        if let Some(i) = largest(&matches) {
            return i;
        }
    }
    largest(&media).unwrap_or(-1)
}

impl TorrentEngine {
    pub(super) fn compat_opts(&self, h: &ManagedTorrent) -> Value {
        let s = self.current_settings_sync();
        let ih = h.info_hash().as_string();
        let dht = self.session.get_dht().is_some();
        let mut sources = Vec::new();
        if dht {
            sources.push(format!("dht:{}", ih));
        }
        let mut trackers: Vec<String> = h
            .shared()
            .trackers
            .iter()
            .map(|t| format!("tracker:{}", t))
            .collect();
        trackers.sort();
        let has_trackers = !trackers.is_empty();
        sources.extend(trackers);
        json!({
            "connections": s.bt_max_connections,
            "dht": dht,
            "growler": {"flood": 0, "pulse": s.bt_download_speed_hard_limit},
            "handshakeTimeout": s.bt_handshake_timeout_ms,
            "path": h.output_folder().to_string_lossy(),
            "peerSearch": {"min": 40, "max": 200, "sources": sources},
            "swarmCap": {"maxSpeed": s.bt_download_speed_soft_limit, "minPeers": 5},
            "timeout": s.bt_request_timeout_ms,
            "tracker": has_trackers,
            "virtual": false
        })
    }

    pub(super) fn remember_guess(&self, ih: &str, idx: i64) {
        if let Ok(mut g) = self.metrics.lock() {
            g.entry(ih.to_ascii_lowercase())
                .or_default()
                .guessed_file_idx = Some(idx);
        }
    }
}
