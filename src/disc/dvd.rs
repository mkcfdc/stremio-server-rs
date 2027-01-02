//! DVD-Video VIDEO_TS.IFO (TT_SRPT) + VTS_xx_0.IFO (PGCIT) parser,
//! longest-title picker, multi-cell VOB range mapper (skipping menu VOBs),
//! and CSS encryption detector.

use super::detect::{coalesce_ranges, ByteRange, DiscFs, SECTOR_SIZE};
use super::{DiscError, DiscKind, DiscTitleSummary, VirtualPlan};
use std::path::PathBuf;

/// Decode a 4-byte DVD BCD playback time into seconds.
pub fn parse_dvd_bcd_time(b: &[u8]) -> f64 {
    if b.len() < 4 {
        return 0.0;
    }
    let bcd = |x: u8| -> u32 { ((x >> 4) as u32) * 10 + ((x & 0x0F) as u32) };
    let h = bcd(b[0]);
    let m = bcd(b[1]);
    let s = bcd(b[2]);
    let fps = match (b[3] >> 6) & 0x03 {
        1 => 25.0,
        3 => 29.97,
        _ => 29.97,
    };
    let frames = bcd(b[3] & 0x3F) as f64;
    (h * 3600 + m * 60 + s) as f64 + (frames / fps).min(0.99)
}

#[derive(Clone, Debug)]
struct TtEntry {
    ttn: usize,
    vts: u8,
    vts_ttn: u8,
}

#[derive(Clone, Debug)]
struct CellRange {
    first_sector: u32,
    last_sector: u32,
}

/// Slice `[start_byte, end_byte)` out of a concatenated list of image extents.
fn slice_extents(vob_extents: &[ByteRange], start_byte: u64, end_byte: u64) -> Vec<ByteRange> {
    let mut out = Vec::new();
    let mut cursor = 0u64;
    for &ext in vob_extents {
        let ext_end = cursor.saturating_add(ext.len);
        if ext_end <= start_byte {
            cursor = ext_end;
            continue;
        }
        if cursor >= end_byte {
            break;
        }
        let s = start_byte.max(cursor) - cursor;
        let e = end_byte.min(ext_end) - cursor;
        if e > s {
            out.push(ByteRange {
                offset: ext.offset + s,
                len: e - s,
            });
        }
        cursor = ext_end;
    }
    out
}

/// Slice `[start_byte, end_byte)` out of a concatenated list of on-disk VOB files.
fn slice_folder_vobs(
    vob_files: &[(PathBuf, u64)],
    start_byte: u64,
    end_byte: u64,
) -> Vec<(PathBuf, u64, u64)> {
    let mut out = Vec::new();
    let mut cursor = 0u64;
    for (path, len) in vob_files {
        let ext_end = cursor.saturating_add(*len);
        if ext_end <= start_byte {
            cursor = ext_end;
            continue;
        }
        if cursor >= end_byte {
            break;
        }
        let s = start_byte.max(cursor) - cursor;
        let e = end_byte.min(ext_end) - cursor;
        if e > s {
            out.push((path.clone(), s, e - s));
        }
        cursor = ext_end;
    }
    out
}

/// Inspect the beginning of a DVD title VOB for CSS scrambling.
/// In DVD MPEG-PS packs (2048 bytes starting with `00 00 01 BA`), PES scrambling control
/// is stored in bits 5..4 of byte 20 (`(pack[20] & 0x30) != 0`).
fn check_dvd_css(sample: &[u8]) -> Result<(), DiscError> {
    let mut packs = 0usize;
    let mut scrambled = 0usize;
    for pack in sample.as_chunks::<2048>().0.iter().take(16) {
        if pack[0..4] == [0x00, 0x00, 0x01, 0xBA] && pack[14..17] == [0x00, 0x00, 0x01] {
            let stream_id = pack[17];
            // Video (0xE0..=0xEF) or Private Stream 1 (0xBD: AC3/DTS/Subpicture)
            if (0xE0..=0xEF).contains(&stream_id) || stream_id == 0xBD {
                packs += 1;
                if (pack[20] & 0x30) != 0 {
                    scrambled += 1;
                }
            }
        }
    }
    if packs > 0 && scrambled > 0 {
        return Err(DiscError::Encrypted(
            "DVD disc is CSS encrypted and cannot be decrypted".into(),
        ));
    }
    Ok(())
}

/// Analyze a DVD-Video filesystem (ISO 9660, UDF, BIN/2352, or bare VIDEO_TS folder)
/// and plan the main title stream.
pub fn plan_dvd<F: DiscFs>(fs: &mut F) -> Result<VirtualPlan, DiscError> {
    let prefix = if fs.read_file("VIDEO_TS/VIDEO_TS.IFO", 16).is_ok() {
        "VIDEO_TS"
    } else if fs.read_file("VIDEO_TS.IFO", 16).is_ok() {
        ""
    } else {
        return Err(DiscError::Invalid("VIDEO_TS.IFO not found".into()));
    };

    let join = |sub: &str| -> String {
        if prefix.is_empty() {
            sub.to_string()
        } else {
            format!("{prefix}/{sub}")
        }
    };

    let vmg = fs
        .read_file(&join("VIDEO_TS.IFO"), 512 * 1024)
        .map_err(|e| DiscError::Invalid(format!("failed to read VIDEO_TS.IFO: {e}")))?;
    if vmg.len() < 0xC8 || &vmg[0..12] != b"DVDVIDEO-VMG" {
        return Err(DiscError::Invalid("invalid VIDEO_TS.IFO magic".into()));
    }

    let tt_srpt_sec = u32::from_be_bytes([vmg[0xC4], vmg[0xC5], vmg[0xC6], vmg[0xC7]]) as usize;
    let tt_off = tt_srpt_sec * SECTOR_SIZE as usize;
    if tt_off + 8 > vmg.len() {
        return Err(DiscError::Invalid("TT_SRPT out of bounds".into()));
    }
    let nr_titles = u16::from_be_bytes([vmg[tt_off], vmg[tt_off + 1]]) as usize;
    let mut tt_entries = Vec::with_capacity(nr_titles);
    for i in 0..nr_titles {
        let eo = tt_off + 8 + i * 12;
        if eo + 12 > vmg.len() {
            break;
        }
        tt_entries.push(TtEntry {
            ttn: i + 1,
            vts: vmg[eo + 6],
            vts_ttn: vmg[eo + 7],
        });
    }

    if tt_entries.is_empty() {
        return Err(DiscError::Invalid(
            "no titles in VIDEO_TS.IFO TT_SRPT".into(),
        ));
    }

    struct Candidate {
        ttn: usize,
        vts: u8,
        duration_secs: f64,
        cells: usize,
        extents: Vec<ByteRange>,
        folder_segments: Vec<(PathBuf, u64, u64)>,
        total_bytes: u64,
        first_vob_rel: String,
    }

    let mut candidates = Vec::new();
    for t in tt_entries {
        let ifo_rel = join(&format!("VTS_{:02}_0.IFO", t.vts));
        let Ok(vtsi) = fs.read_file(&ifo_rel, 2 * 1024 * 1024) else {
            continue;
        };
        if vtsi.len() < 0xD0 || &vtsi[0..12] != b"DVDVIDEO-VTS" {
            continue;
        }
        let pgcit_sec =
            u32::from_be_bytes([vtsi[0xCC], vtsi[0xCD], vtsi[0xCE], vtsi[0xCF]]) as usize;
        let pgcit_off = pgcit_sec * SECTOR_SIZE as usize;
        if pgcit_off + 16 > vtsi.len() {
            continue;
        }
        let pgcit = &vtsi[pgcit_off..];
        let nr_srp = u16::from_be_bytes([pgcit[0], pgcit[1]]) as usize;

        // Find entry PGC for t.vts_ttn.
        let mut chosen_pgc: Option<usize> = None;
        for k in 0..nr_srp {
            let so = 8 + k * 8;
            if so + 8 > pgcit.len() {
                break;
            }
            let entry = pgcit[so];
            let pgc_rel =
                u32::from_be_bytes([pgcit[so + 4], pgcit[so + 5], pgcit[so + 6], pgcit[so + 7]])
                    as usize;
            if (entry & 0x80) != 0 && (entry & 0x7F) == t.vts_ttn {
                chosen_pgc = Some(pgc_rel);
                break;
            }
        }
        let pgc_rel = chosen_pgc.unwrap_or_else(|| {
            u32::from_be_bytes([pgcit[12], pgcit[13], pgcit[14], pgcit[15]]) as usize
        });
        if pgc_rel + 0xEC > pgcit.len() {
            continue;
        }
        let pgc = &pgcit[pgc_rel..];
        let n_cells = pgc[3] as usize;
        let duration_secs = parse_dvd_bcd_time(&pgc[4..8]);
        let cell_off = u16::from_be_bytes([pgc[0xE8], pgc[0xE9]]) as usize;

        let mut cells = Vec::new();
        for c in 0..n_cells {
            let co = cell_off + c * 24;
            if co + 24 > pgc.len() {
                break;
            }
            let cb = &pgc[co..co + 24];
            // Skip interleaved secondary angles (bits 5..4: 00=normal, 01=angle1, 10/11=other angles).
            let angle = (cb[0] >> 4) & 0x03;
            if angle == 2 || angle == 3 {
                continue;
            }
            let first = u32::from_be_bytes([cb[8], cb[9], cb[10], cb[11]]);
            let last = u32::from_be_bytes([cb[20], cb[21], cb[22], cb[23]]);
            if last >= first {
                cells.push(CellRange {
                    first_sector: first,
                    last_sector: last,
                });
            }
        }
        if cells.is_empty() {
            continue;
        }

        // Gather title VOBs VTS_xx_1.VOB ..= VTS_xx_9.VOB (skipping menu VOB VTS_xx_0.VOB).
        let mut vob_extents: Vec<ByteRange> = Vec::new();
        let mut vob_files: Vec<(PathBuf, u64)> = Vec::new();
        let mut first_vob_rel = String::new();
        for part in 1..=9u8 {
            let vob_rel = join(&format!("VTS_{:02}_{}.VOB", t.vts, part));
            if let Some(p) = fs.folder_file_path(&vob_rel) {
                let len = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
                if len > 0 {
                    if first_vob_rel.is_empty() {
                        first_vob_rel = vob_rel;
                    }
                    vob_files.push((p, len));
                }
            } else if let Ok(exts) = fs.file_extents(&vob_rel) {
                if !exts.is_empty() {
                    if first_vob_rel.is_empty() {
                        first_vob_rel = vob_rel;
                    }
                    vob_extents.extend(exts);
                }
            }
        }

        let mut extents = Vec::new();
        let mut folder_segments = Vec::new();
        for cell in &cells {
            let start_b = cell.first_sector as u64 * SECTOR_SIZE;
            let end_b = (cell.last_sector as u64 + 1) * SECTOR_SIZE;
            if !vob_files.is_empty() {
                folder_segments.extend(slice_folder_vobs(&vob_files, start_b, end_b));
            } else {
                extents.extend(slice_extents(&vob_extents, start_b, end_b));
            }
        }
        let extents = coalesce_ranges(extents);
        let total_bytes: u64 = if !folder_segments.is_empty() {
            folder_segments.iter().map(|(_, _, l)| *l).sum()
        } else {
            extents.iter().map(|r| r.len).sum()
        };
        if total_bytes > 0 {
            candidates.push(Candidate {
                ttn: t.ttn,
                vts: t.vts,
                duration_secs,
                cells: cells.len(),
                extents,
                folder_segments,
                total_bytes,
                first_vob_rel,
            });
        }
    }

    if candidates.is_empty() {
        return Err(DiscError::Invalid(
            "no DVD title mapped to readable VOB cells".into(),
        ));
    }

    // Pick longest title by playback time (tie-break by total bytes, then lowest TTN).
    candidates.sort_by(|a, b| {
        b.duration_secs
            .partial_cmp(&a.duration_secs)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| b.total_bytes.cmp(&a.total_bytes))
            .then_with(|| a.ttn.cmp(&b.ttn))
    });

    let summaries: Vec<DiscTitleSummary> = candidates
        .iter()
        .map(|c| DiscTitleSummary {
            id: format!("title-{}-vts{:02}", c.ttn, c.vts),
            duration_secs: c.duration_secs,
            size_bytes: c.total_bytes,
            clips_or_cells: c.cells,
        })
        .collect();

    let best = candidates.remove(0);

    // Check first 32 KiB of the title's VOB for CSS encryption.
    if !best.first_vob_rel.is_empty() {
        if let Ok(sample) = fs.read_file(&best.first_vob_rel, 32768) {
            check_dvd_css(&sample)?;
        }
    }

    Ok(VirtualPlan {
        kind: DiscKind::Dvd,
        stream_ext: "vob",
        title_id: format!("title-{}-vts{:02}", best.ttn, best.vts),
        duration_secs: best.duration_secs,
        total_bytes: best.total_bytes,
        extents: best.extents,
        folder_segments: best.folder_segments,
        titles: summaries,
    })
}
