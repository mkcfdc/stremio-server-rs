pub fn is_info_hash(s: &str) -> bool {
    s.len() == 40 && s.chars().all(|c| c.is_ascii_hexdigit())
}

pub fn is_subtitle_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.ends_with(".srt")
        || lower.ends_with(".vtt")
        || lower.ends_with(".ass")
        || lower.ends_with(".ssa")
        || lower.ends_with(".sub")
}

pub fn is_media_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.ends_with(".mkv")
        || lower.ends_with(".mp4")
        || lower.ends_with(".m4v")
        || lower.ends_with(".webm")
        || lower.ends_with(".avi")
        || lower.ends_with(".mov")
        || lower.ends_with(".ts")
        || lower.ends_with(".m2ts")
        || lower.ends_with(".vob")
        || lower.ends_with(".iso")
        || lower.ends_with(".img")
        || lower.ends_with(".bin")
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum NatPart {
    Text(String),
    Num(u64),
}

fn natural_key(s: &str) -> Vec<NatPart> {
    let mut parts = Vec::new();
    let mut chars = s.chars().peekable();
    while let Some(&c) = chars.peek() {
        if c.is_ascii_digit() {
            let mut n = 0u64;
            while let Some(&d) = chars.peek() {
                if let Some(v) = d.to_digit(10) {
                    n = n.saturating_mul(10).saturating_add(v as u64);
                    chars.next();
                } else {
                    break;
                }
            }
            parts.push(NatPart::Num(n));
        } else {
            let mut t = String::new();
            while let Some(&ch) = chars.peek() {
                if ch.is_ascii_digit() {
                    break;
                }
                t.push(ch.to_ascii_lowercase());
                chars.next();
            }
            parts.push(NatPart::Text(t));
        }
    }
    parts
}

/// Given (index, relative_path) pairs for all files in a torrent, return the index of the next
/// media file after `current_idx` in natural filename order (e.g. S01E02 -> S01E03, ep2 -> ep10).
pub fn next_media_file(files: &[(usize, String)], current_idx: usize) -> Option<usize> {
    let mut media: Vec<(usize, Vec<NatPart>)> = files
        .iter()
        .filter(|(_, name)| is_media_name(name))
        .map(|(i, name)| (*i, natural_key(name)))
        .collect();
    media.sort_by(|a, b| a.1.cmp(&b.1));
    let pos = media.iter().position(|(i, _)| *i == current_idx)?;
    media.get(pos + 1).map(|(i, _)| *i)
}

pub(super) fn mime_for_name(name: &str) -> &'static str {
    let lower = name.to_ascii_lowercase();
    if lower.ends_with(".mp4") || lower.ends_with(".m4v") {
        "video/mp4"
    } else if lower.ends_with(".mkv") {
        "video/x-matroska"
    } else if lower.ends_with(".webm") {
        "video/webm"
    } else if lower.ends_with(".avi") {
        "video/x-msvideo"
    } else if lower.ends_with(".ts") || lower.ends_with(".m2ts") {
        "video/mp2t"
    } else if lower.ends_with(".mov") {
        "video/quicktime"
    } else if lower.ends_with(".mp3") {
        "audio/mpeg"
    } else if lower.ends_with(".flac") {
        "audio/flac"
    } else if lower.ends_with(".srt") {
        "application/x-subrip"
    } else if lower.ends_with(".vtt") {
        "text/vtt"
    } else if lower.ends_with(".ass") || lower.ends_with(".ssa") {
        "text/x-ssa"
    } else {
        "application/octet-stream"
    }
}

pub(super) fn parse_range(hdr: &str, total: u64) -> Option<(u64, u64)> {
    if total == 0 {
        return None;
    }
    let spec = hdr.strip_prefix("bytes=")?.split(',').next()?.trim();
    let (a, b) = spec.split_once('-')?;
    if a.is_empty() {
        let suffix: u64 = b.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total.saturating_sub(suffix);
        return Some((start, total - 1));
    }
    let start: u64 = a.parse().ok()?;
    if start >= total {
        return None;
    }
    let end = if b.is_empty() {
        total - 1
    } else {
        b.parse::<u64>().ok()?.min(total - 1)
    };
    if end < start {
        return None;
    }
    Some((start, end))
}

pub(super) fn url_encode_tracker(t: &str) -> String {
    let mut out = String::with_capacity(t.len() + 16);
    for b in t.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{:02X}", b)),
        }
    }
    out
}

/// Extract percent-decoded `tr=` tracker URLs from a raw HTTP query string.
pub(super) fn extract_query_trackers(query: &str) -> Vec<String> {
    let mut out = Vec::new();
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == "tr" && !v.is_empty() {
                let decoded = crate::util::percent_decode(v);
                let cleaned = decoded.strip_prefix("tracker:").unwrap_or(&decoded);
                if cleaned.starts_with("udp://")
                    || cleaned.starts_with("http://")
                    || cleaned.starts_with("https://")
                {
                    out.push(cleaned.to_string());
                }
            }
        }
    }
    out
}

/// Decide whether actual read progress should trigger next-episode prefetch.
///
/// Requires actual bytes read past `threshold` (85%) of the file, while ignoring
/// tiny container-index tail probes (e.g. MKV Cues / MP4 moov reads at >=98%).
pub(super) fn should_trigger_prefetch(
    start: u64,
    pos: u64,
    total: u64,
    bytes_read: u64,
    threshold: f64,
) -> bool {
    if total == 0 || bytes_read == 0 {
        return false;
    }
    let progress = pos as f64 / total as f64;
    if progress < threshold {
        return false;
    }
    let start_ratio = start as f64 / total as f64;
    start_ratio < 0.98 || bytes_read >= 512 * 1024
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn natural_sort_next_episode() {
        let files = vec![
            (0, "Show.S01E10.1080p.mkv".to_string()),
            (1, "Show.S01E2.1080p.mkv".to_string()),
            (2, "Show.S01E1.1080p.mkv".to_string()),
            (3, "poster.jpg".to_string()),
            (4, "Show.S01E03.1080p.mkv".to_string()),
        ];
        assert_eq!(next_media_file(&files, 2), Some(1)); // E1 -> E2
        assert_eq!(next_media_file(&files, 1), Some(4)); // E2 -> E03
        assert_eq!(next_media_file(&files, 4), Some(0)); // E03 -> E10
        assert_eq!(next_media_file(&files, 0), None); // E10 -> None
        assert_eq!(next_media_file(&files, 3), None); // non-media -> None
    }

    #[test]
    fn extract_query_trackers_decodes_and_filters() {
        let q = "tr=udp%3A%2F%2Ftracker.example.com%3A1337%2Fannounce&foo=bar&tr=tracker%3Ahttps%3A%2F%2Ftr.example%2Fann&tr=ftp%3A%2F%2Fbad";
        let trs = extract_query_trackers(q);
        assert_eq!(
            trs,
            vec![
                "udp://tracker.example.com:1337/announce".to_string(),
                "https://tr.example/ann".to_string(),
            ]
        );
    }

    #[test]
    fn prefetch_trigger_uses_actual_read_position_not_range_end() {
        let total = 100 * 1024 * 1024; // 100 MiB
                                       // Open-ended bytes=0- at start: only 64 KiB read -> must NOT trigger
        assert!(!should_trigger_prefetch(
            0,
            64 * 1024,
            total,
            64 * 1024,
            0.85
        ));
        // Tail probe for MKV cues / MP4 moov at 99.9% reading 64 KiB -> must NOT trigger
        let tail_start = total - 64 * 1024;
        assert!(!should_trigger_prefetch(
            tail_start,
            total,
            total,
            64 * 1024,
            0.85
        ));
        // Playback actually reaches 85% -> triggers
        let at_85 = (total as f64 * 0.85) as u64;
        assert!(should_trigger_prefetch(0, at_85, total, at_85, 0.85));
        // Seek to 88% and read a chunk -> triggers
        let at_88 = (total as f64 * 0.88) as u64;
        assert!(should_trigger_prefetch(
            at_88,
            at_88 + 65_536,
            total,
            65_536,
            0.85
        ));
    }
}
