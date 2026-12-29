use super::bitmap::{finish, fps, Candidate};
use super::{err, Res, Source, LIMIT};
use serde_json::Value;

// ---------- Matroska ----------

#[derive(Clone, Copy)]
struct Ebml {
    id: u32,
    start: usize,
    end: usize,
}

/// Parse an EBML header; offsets are relative to the slice.
fn ebml_header(b: &[u8], p: usize) -> Res<(u32, Option<u64>, usize)> {
    let bad = || "embedded subtitle index is invalid".to_string();
    let first = *b.get(p).ok_or_else(bad)?;
    let id_len = first.leading_zeros() as usize + 1;
    if id_len > 4 || p + id_len >= b.len() {
        return Err(bad());
    }
    let mut id = 0u32;
    for &x in &b[p..p + id_len] {
        id = (id << 8) | x as u32;
    }
    let q = p + id_len;
    let first = b[q];
    let n = first.leading_zeros() as usize + 1;
    if n > 8 || q + n > b.len() {
        return Err(bad());
    }
    let mask = if n == 8 { 0 } else { 0xffu8 >> n };
    let mut size = (first & mask) as u64;
    let mut unknown = (first & mask) == mask;
    for &x in &b[q + 1..q + n] {
        size = (size << 8) | x as u64;
        unknown &= x == 0xff;
    }
    Ok((id, if unknown { None } else { Some(size) }, q + n))
}

fn children(b: &[u8]) -> Res<Vec<Ebml>> {
    let mut out = Vec::new();
    let mut p = 0;
    while p < b.len() {
        let (id, size, start) = ebml_header(b, p)?;
        let end = match size {
            Some(n) => start
                .checked_add(
                    usize::try_from(n)
                        .map_err(|_| "embedded subtitle index is invalid".to_string())?,
                )
                .ok_or_else(|| "embedded subtitle index is invalid".to_string())?,
            None => b.len(),
        };
        if end > b.len() {
            return err("embedded subtitle index is incomplete");
        }
        out.push(Ebml { id, start, end });
        p = end;
    }
    Ok(out)
}

pub(super) fn eb_uint(b: &[u8]) -> u64 {
    b.iter().take(8).fold(0u64, |n, &x| (n << 8) | x as u64)
}

pub(super) async fn matroska(src: &mut Source) -> Res<Value> {
    let mut pos = 0u64;
    let mut segment_end = None;
    let mut scale = 1_000_000u64;
    let mut video_fps = None;
    let mut subs: Vec<u64> = Vec::new();
    let mut cues: std::collections::BTreeMap<u64, Vec<(u64, Option<u64>)>> = Default::default();

    loop {
        let limit = segment_end.unwrap_or(src.total);
        if pos >= limit {
            break;
        }
        let n = (limit - pos).min(12) as usize;
        let h = src.read(pos, n).await?;
        let (id, size, head) = ebml_header(&h, 0)?;
        let start = pos + head as u64;
        if id == 0x18538067 && segment_end.is_none() {
            let end = start.saturating_add(size.unwrap_or(src.total - start));
            if end > src.total {
                return err("embedded subtitle index is incomplete");
            }
            segment_end = Some(end);
            pos = start;
            continue;
        }
        if id == 0x1F43B675 && size.is_none() {
            return err("embedded subtitle index is incomplete");
        }
        let Some(size) = size else {
            return err("embedded subtitle index is invalid");
        };
        let end = start
            .checked_add(size)
            .filter(|e| *e <= limit)
            .ok_or_else(|| "embedded subtitle index is incomplete".to_string())?;
        if matches!(id, 0x1549A966 | 0x1654AE6B | 0x1C53BB6B) {
            if size > LIMIT as u64 {
                return err("embedded subtitle index exceeded emergency byte ceiling");
            }
            let data = src.read(start, size as usize).await?;
            match id {
                0x1549A966 => {
                    for e in children(&data)? {
                        if e.id == 0x2AD7B1 {
                            let v = eb_uint(&data[e.start..e.end]);
                            if v > 0 {
                                scale = v;
                            }
                        }
                    }
                }
                0x1654AE6B => {
                    for t in children(&data)? {
                        if t.id != 0xAE {
                            continue;
                        }
                        let track = &data[t.start..t.end];
                        let (mut number, mut kind, mut duration) = (0, 0, 0);
                        for e in children(track)? {
                            let v = eb_uint(&track[e.start..e.end]);
                            match e.id {
                                0xD7 => number = v,
                                0x83 => kind = v,
                                0x23E383 => duration = v,
                                _ => {}
                            }
                        }
                        if kind == 1 && video_fps.is_none() && duration > 0 {
                            video_fps = fps(1e9 / duration as f64);
                        }
                        if kind == 17 && number > 0 && !subs.contains(&number) {
                            subs.push(number);
                        }
                    }
                }
                _ => {
                    for point in children(&data)? {
                        if point.id != 0xBB {
                            continue;
                        }
                        let pt = &data[point.start..point.end];
                        let elems = children(pt)?;
                        let time = elems
                            .iter()
                            .rev()
                            .find(|e| e.id == 0xB3)
                            .map(|e| eb_uint(&pt[e.start..e.end]))
                            .unwrap_or(0);
                        for e in elems {
                            if e.id == 0xB7 {
                                let cp = &pt[e.start..e.end];
                                let (mut track, mut duration) = (0, None);
                                for f in children(cp)? {
                                    match f.id {
                                        0xF7 => track = eb_uint(&cp[f.start..f.end]),
                                        0xB2 => duration = Some(eb_uint(&cp[f.start..f.end])),
                                        _ => {}
                                    }
                                }
                                cues.entry(track).or_default().push((time, duration));
                            }
                        }
                    }
                }
            }
        }
        pos = end;
    }
    if segment_end.is_none() {
        return err("embedded subtitle index is incomplete");
    }
    subs.sort_unstable();
    let ms = scale as f64 / 1_000_000.0;
    let mut candidates = Vec::new();
    for track in subs {
        let Some(entries) = cues.get(&track).filter(|e| !e.is_empty()) else {
            continue;
        };
        let mut c = Candidate {
            track,
            ranges: Some(Vec::new()),
            starts: Vec::new(),
        };
        let mut previous = 0;
        let mut valid = true;
        for &(start, duration) in entries {
            if start < previous {
                valid = false;
                break;
            }
            previous = start;
            c.starts.push(start as f64 * ms);
            match duration {
                Some(d) if d > 0 => {
                    if let Some(r) = c.ranges.as_mut() {
                        r.push((start as f64 * ms, start as f64 * ms + d as f64 * ms));
                    }
                }
                _ => c.ranges = None,
            }
        }
        if valid {
            candidates.push(c);
        }
    }
    finish("matroska", candidates, video_fps)
}
