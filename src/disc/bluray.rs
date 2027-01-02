//! Blu-ray BDMV/PLAYLIST/*.mpls parser, longest-playlist main-title picker,
//! multi-clip extent joiner, and AACS encryption detector.

use super::detect::{coalesce_ranges, ByteRange, DiscFs};
use super::{DiscError, DiscKind, DiscTitleSummary, VirtualPlan};
use std::path::PathBuf;

#[derive(Clone, Debug)]
pub(crate) struct PlayItem {
    clip_id: String,
    #[allow(dead_code)]
    duration_secs: f64,
}

#[derive(Clone, Debug)]
pub(crate) struct ParsedMpls {
    name: String,
    duration_secs: f64,
    pub(crate) items: Vec<PlayItem>,
}

/// Parse a Blu-ray `.mpls` binary playlist.
pub(crate) fn parse_mpls(name: &str, data: &[u8]) -> Option<ParsedMpls> {
    if data.len() < 20 || &data[0..4] != b"MPLS" {
        return None;
    }
    let pl_start = u32::from_be_bytes([data[8], data[9], data[10], data[11]]) as usize;
    if pl_start + 10 > data.len() {
        return None;
    }
    let num_items = u16::from_be_bytes([data[pl_start + 6], data[pl_start + 7]]) as usize;
    let mut pos = pl_start + 10;
    let mut items = Vec::with_capacity(num_items);
    let mut total_dur = 0.0f64;

    for _ in 0..num_items {
        if pos + 2 > data.len() {
            break;
        }
        let item_len = u16::from_be_bytes([data[pos], data[pos + 1]]) as usize;
        pos += 2;
        if pos + item_len > data.len() || item_len < 20 {
            break;
        }
        let body = &data[pos..pos + item_len];
        pos += item_len;

        let clip_id = String::from_utf8_lossy(&body[0..5]).trim().to_string();
        if clip_id.is_empty() {
            continue;
        }
        let in_time = u32::from_be_bytes([body[12], body[13], body[14], body[15]]);
        let out_time = u32::from_be_bytes([body[16], body[17], body[18], body[19]]);
        let dur = if out_time > in_time {
            (out_time - in_time) as f64 / 45_000.0
        } else {
            0.0
        };
        total_dur += dur;
        items.push(PlayItem {
            clip_id,
            duration_secs: dur,
        });
    }

    if items.is_empty() {
        return None;
    }
    Some(ParsedMpls {
        name: name.to_string(),
        duration_secs: total_dur,
        items,
    })
}

/// Inspect the beginning of an `.m2ts` clip for AACS / MPEG-TS scrambling.
/// In 192-byte BDAV packets, byte 4 is the `0x47` TS sync byte and byte 7 bits 7..6
/// hold `transport_scrambling_control` (0 = unscrambled).
fn check_bd_encryption(sample: &[u8], has_aacs_dir: bool) -> Result<(), DiscError> {
    if sample.len() < 192 * 4 {
        return Ok(());
    }
    let mut synced = 0usize;
    let mut scrambled = 0usize;
    for chunk in sample.as_chunks::<192>().0.iter().take(128) {
        if chunk[4] == 0x47 {
            synced += 1;
            if (chunk[7] & 0xC0) != 0 {
                scrambled += 1;
            }
        }
    }
    if synced > 0 && scrambled * 2 >= synced {
        return Err(DiscError::Encrypted(
            "Blu-ray disc is AACS encrypted and cannot be decrypted".into(),
        ));
    }
    if has_aacs_dir && synced == 0 {
        return Err(DiscError::Encrypted(
            "Blu-ray disc appears AACS encrypted (no unencrypted MPEG-TS sync packets found)"
                .into(),
        ));
    }
    Ok(())
}

/// Analyze a Blu-ray filesystem (UDF image or bare BDMV folder) and plan the main title stream.
pub fn plan_bluray<F: DiscFs>(fs: &mut F) -> Result<VirtualPlan, DiscError> {
    // Support either root containing BDMV/ or root being BDMV itself.
    let prefix = if fs.list_dir("BDMV/PLAYLIST").is_ok() {
        "BDMV"
    } else if fs.list_dir("PLAYLIST").is_ok() {
        ""
    } else {
        return Err(DiscError::Invalid(
            "BDMV/PLAYLIST directory not found".into(),
        ));
    };

    let join = |sub: &str| -> String {
        if prefix.is_empty() {
            sub.to_string()
        } else {
            format!("{prefix}/{sub}")
        }
    };

    let has_aacs = fs.list_dir("AACS").is_ok();
    let entries = fs
        .list_dir(&join("PLAYLIST"))
        .map_err(|e| DiscError::Invalid(format!("failed to list PLAYLIST: {e}")))?;

    let mut playlists = Vec::new();
    for entry in entries {
        if entry.is_dir || !entry.name.to_ascii_lowercase().ends_with(".mpls") {
            continue;
        }
        let path = join(&format!("PLAYLIST/{}", entry.name));
        if let Ok(bytes) = fs.read_file(&path, 2 * 1024 * 1024) {
            if let Some(pl) = parse_mpls(&entry.name, &bytes) {
                playlists.push(pl);
            }
        }
    }

    if playlists.is_empty() {
        return Err(DiscError::Invalid(
            "no valid Blu-ray MPLS playlists found".into(),
        ));
    }

    // Build candidate plans (verify clips exist and compute total byte size).
    struct Candidate {
        pl: ParsedMpls,
        extents: Vec<ByteRange>,
        folder_segments: Vec<(PathBuf, u64, u64)>,
        total_bytes: u64,
        first_clip_path: String,
    }

    let mut candidates: Vec<Candidate> = Vec::new();
    for pl in playlists {
        let mut extents = Vec::new();
        let mut folder_segments = Vec::new();
        let mut total_bytes = 0u64;
        let mut first_clip_path = String::new();
        let mut ok = true;

        for item in &pl.items {
            let clip_rel = join(&format!("STREAM/{}.m2ts", item.clip_id));
            if first_clip_path.is_empty() {
                first_clip_path = clip_rel.clone();
            }
            if let Some(p) = fs.folder_file_path(&clip_rel) {
                let len = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
                if len == 0 {
                    ok = false;
                    break;
                }
                folder_segments.push((p, 0, len));
                total_bytes = total_bytes.saturating_add(len);
            } else {
                match fs.file_extents(&clip_rel) {
                    Ok(exts) if !exts.is_empty() => {
                        for e in exts {
                            total_bytes = total_bytes.saturating_add(e.len);
                            extents.push(e);
                        }
                    }
                    _ => {
                        ok = false;
                        break;
                    }
                }
            }
        }

        if ok && total_bytes > 0 {
            candidates.push(Candidate {
                pl,
                extents: coalesce_ranges(extents),
                folder_segments,
                total_bytes,
                first_clip_path,
            });
        }
    }

    if candidates.is_empty() {
        return Err(DiscError::Invalid(
            "no Blu-ray playlist mapped to readable M2TS clips".into(),
        ));
    }

    // Pick longest playlist by duration (tie-break by total bytes, then name).
    candidates.sort_by(|a, b| {
        b.pl.duration_secs
            .partial_cmp(&a.pl.duration_secs)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| b.total_bytes.cmp(&a.total_bytes))
            .then_with(|| a.pl.name.cmp(&b.pl.name))
    });

    let summaries: Vec<DiscTitleSummary> = candidates
        .iter()
        .map(|c| DiscTitleSummary {
            id: c.pl.name.clone(),
            duration_secs: c.pl.duration_secs,
            size_bytes: c.total_bytes,
            clips_or_cells: c.pl.items.len(),
        })
        .collect();

    let best = candidates.remove(0);

    // Check first 64 KiB of the first clip for AACS scrambling.
    if let Ok(sample) = fs.read_file(&best.first_clip_path, 65536) {
        check_bd_encryption(&sample, has_aacs)?;
    }

    Ok(VirtualPlan {
        kind: DiscKind::BluRay,
        stream_ext: "m2ts",
        title_id: best.pl.name,
        duration_secs: best.pl.duration_secs,
        total_bytes: best.total_bytes,
        extents: best.extents,
        folder_segments: best.folder_segments,
        titles: summaries,
    })
}
