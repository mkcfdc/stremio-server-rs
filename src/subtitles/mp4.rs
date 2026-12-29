use super::bitmap::{finish, fps, Candidate};
use super::matroska::eb_uint;
use super::{err, Res, Source, DAY_MS, LIMIT};
use serde_json::Value;

// ---------- MP4 ----------

fn uint(b: &[u8], p: usize, n: usize) -> u64 {
    b.get(p..p.saturating_add(n)).map(eb_uint).unwrap_or(0)
}

#[derive(Clone, Copy, Default)]
struct Bx {
    start: usize,
    end: usize,
}

impl Bx {
    fn len(&self) -> usize {
        self.end - self.start
    }
}

fn mp4_children(b: &[u8], parent: Bx) -> Res<Vec<([u8; 4], Bx)>> {
    let mut out = Vec::new();
    let mut p = parent.start;
    let mut count = 0;
    while parent.end - p >= 8 {
        if count >= 1000 {
            return err("MP4 box table is invalid");
        }
        count += 1;
        let mut size = uint(b, p, 4);
        let mut head = 8usize;
        if size == 1 {
            if parent.end - p < 16 {
                break;
            }
            size = uint(b, p + 8, 8);
            head = 16;
        } else if size == 0 {
            size = (parent.end - p) as u64;
        }
        if size < head as u64 || size > (parent.end - p) as u64 {
            break;
        }
        let mut t = [0u8; 4];
        t.copy_from_slice(&b[p + 4..p + 8]);
        out.push((
            t,
            Bx {
                start: p + head,
                end: p + size as usize,
            },
        ));
        p += size as usize;
    }
    Ok(out)
}

fn child(list: &[([u8; 4], Bx)], name: &[u8; 4]) -> Option<Bx> {
    list.iter().find(|(t, _)| t == name).map(|(_, b)| *b)
}

fn sub(b: &[u8], parent: Option<Bx>) -> Res<Vec<([u8; 4], Bx)>> {
    match parent {
        Some(p) => mp4_children(b, p),
        None => Ok(Vec::new()),
    }
}

fn sized(b: Option<Bx>, n: usize) -> Option<Bx> {
    b.filter(|x| x.len() >= n)
}

fn mp4_header(b: &[u8], x: Option<Bx>) -> Option<(u64, u64)> {
    let x = sized(x, 20)?;
    let long = b[x.start] == 1;
    if long && x.len() < 32 {
        return None;
    }
    let p = x.start + if long { 20 } else { 12 };
    Some((uint(b, p, 4), uint(b, p + 4, if long { 8 } else { 4 })))
}

fn runs(b: &[u8], x: Option<Bx>, allow_v1: bool) -> Vec<(f64, f64)> {
    let Some(x) = sized(x, 8) else {
        return Vec::new();
    };
    let v = b[x.start];
    if v != 0 && !(allow_v1 && v == 1) {
        return Vec::new();
    }
    let count = (uint(b, x.start + 4, 4) as usize).min((x.len() - 8) / 8);
    (0..count)
        .map(|i| {
            let p = x.start + 8 + i * 8;
            (
                uint(b, p, 4) as f64,
                (uint(b, p + 4, 4) as u32 as i32) as f64,
            )
        })
        .collect()
}

fn run(r: &[(f64, f64)], i: usize, value: bool) -> f64 {
    r.get(i)
        .map(|x| if value { x.1 } else { x.0 })
        .unwrap_or(f64::NAN)
}

fn video_duration(stts: &[(f64, f64)], count: usize, media: f64) -> f64 {
    if count == 0 {
        return 0.0;
    }
    let count = count as f64;
    let (mut i, mut first, mut run_end, mut dts) = (0usize, 0.0f64, run(stts, 0, false), 0.0f64);
    loop {
        let next = if run_end >= 0.0 {
            (first + 1.0).max(run_end + 1.0)
        } else {
            count
        };
        let span = next.min(count) - first.max(1.0);
        if span > 0.0 {
            let d = run(stts, i, true);
            dts += span * if d < 0.0 { 1.0 } else { d };
        }
        if next >= count || next.is_nan() {
            break;
        }
        first = next;
        i += 1;
        run_end += run(stts, i, false);
    }
    dts + (media - dts).max(0.0)
}

struct Sizes {
    count: usize,
    fixed: u32,
    bits: u8,
    start: usize,
}

fn sample_sizes(b: &[u8], stbl: &[([u8; 4], Bx)]) -> Res<Sizes> {
    let stsz = child(stbl, b"stsz");
    let mut s = Sizes {
        count: 0,
        fixed: 0,
        bits: 0,
        start: 0,
    };
    let Some(x) = sized(stsz.or_else(|| child(stbl, b"stz2")), 12) else {
        return Ok(s);
    };
    if b[x.start] != 0 {
        return Ok(s);
    }
    s.fixed = if stsz.is_some() {
        uint(b, x.start + 4, 4) as u32
    } else {
        0
    };
    s.bits = if stsz.is_some() {
        if s.fixed != 0 {
            0
        } else {
            32
        }
    } else {
        b[x.start + 7]
    };
    if !matches!(s.bits, 0 | 4 | 8 | 16 | 32) {
        return Ok(s);
    }
    s.count = uint(b, x.start + 8, 4) as usize;
    if s.bits == 4 {
        s.count += s.count % 2;
    }
    s.start = x.start + 12;
    if s.start as u64 + (s.count as u64 * s.bits as u64).div_ceil(8) > x.end as u64 {
        return err("MP4 sample table is invalid");
    }
    Ok(s)
}

impl Sizes {
    fn get(&self, b: &[u8], i: usize) -> u32 {
        match self.bits {
            32 => uint(b, self.start + 4 * i, 4) as u32,
            16 => uint(b, self.start + 2 * i, 2) as u32,
            8 => b[self.start + i] as u32,
            4 => ((b[self.start + (i >> 1)] >> if i % 2 == 1 { 0 } else { 4 }) & 15) as u32,
            _ => self.fixed,
        }
    }
}

struct TextTrack {
    id: u64,
    timescale: u64,
    duration: u64,
    shift: Option<f64>,
    stts: Vec<(f64, f64)>,
    ctts: Option<Vec<(f64, f64)>>,
    sizes: Sizes,
}

fn text_ranges(b: &[u8], t: &TextTrack) -> Option<Vec<(f64, f64)>> {
    let shift = t.shift?;
    let n = t.sizes.count;
    let mut ranges = Vec::new();
    let (mut prev, mut dts, mut cts) = (f64::NEG_INFINITY, 0.0, 0.0);
    let (mut st_end, mut ct_end) = (-1.0f64, -1.0f64);
    let (mut st_i, mut ct_i) = (usize::MAX, usize::MAX);
    let mut add = |i: usize, cts: f64, duration: f64, prev: &mut f64| -> bool {
        if !cts.is_finite() || cts < *prev || !duration.is_finite() || duration < 0.0 {
            return false;
        }
        *prev = cts;
        if t.sizes.get(b, i) <= 2 || duration <= 0.0 {
            return true;
        }
        let s = shift + cts / t.timescale as f64 * 1000.0;
        let e = s + duration / t.timescale as f64 * 1000.0;
        if s < 0.0 || e <= s || e > DAY_MS {
            return false;
        }
        ranges.push((s, e));
        true
    };
    for i in 0..n {
        let f = i as f64;
        if f > st_end {
            st_i = st_i.wrapping_add(1);
            st_end = st_end.max(0.0) + run(&t.stts, st_i, false);
        }
        if i > 0 {
            let d = run(&t.stts, st_i, true);
            let duration = if d < 0.0 { 1.0 } else { d };
            if !add(i - 1, cts, duration, &mut prev) {
                return None;
            }
            dts += duration;
        }
        if let Some(c) = &t.ctts {
            if f >= ct_end {
                ct_i = ct_i.wrapping_add(1);
                ct_end = ct_end.max(0.0) + run(c, ct_i, false);
            }
            cts = dts + run(c, ct_i, true);
        } else {
            cts = dts;
        }
    }
    if n > 0 && !add(n - 1, cts, (t.duration as f64 - dts).max(0.0), &mut prev) {
        return None;
    }
    Some(ranges)
}

pub(super) async fn mp4(src: &mut Source) -> Res<Value> {
    let mut pos = 0u64;
    let mut ftyp = false;
    let mut moov = None;
    let mut count = 0;
    while pos < src.total {
        if count >= 1000 {
            return err("MP4 box table is invalid");
        }
        let n = (src.total - pos).min(16) as usize;
        if n < 8 {
            return err("MP4 box header is incomplete");
        }
        let h = src.read(pos, n).await?;
        let mut size = uint(&h, 0, 4);
        let mut head = 8u64;
        if size == 1 {
            if n < 16 {
                return err("MP4 extended box header is incomplete");
            }
            size = uint(&h, 8, 8);
            head = 16;
        } else if size == 0 {
            size = src.total - pos;
        }
        if &h[4..8] == b"uuid" {
            head += 16;
        }
        if size < head || size > src.total - pos {
            return err("MP4 box size is invalid");
        }
        if &h[4..8] == b"ftyp" {
            ftyp = true;
        }
        if &h[4..8] == b"moov" && moov.is_none() {
            moov = Some((pos + head, size - head));
        }
        if ftyp && moov.is_some() {
            break;
        }
        pos += size;
        count += 1;
    }
    let Some((start, len)) = moov.filter(|_| ftyp) else {
        return err("MP4 metadata is incomplete");
    };
    if len > LIMIT as u64 {
        return err("embedded subtitle index exceeded emergency byte ceiling");
    }
    let b = src.read(start, len as usize).await?;
    let m = mp4_children(
        &b,
        Bx {
            start: 0,
            end: b.len(),
        },
    )?;
    let Some((movie_scale, _)) = mp4_header(&b, child(&m, b"mvhd")) else {
        return err("MP4 metadata is incomplete");
    };
    if child(&m, b"mvex").is_some() {
        return err("fragmented MP4 has no complete subtitle sample table");
    }
    let mut video_fps = None;
    let mut found_video = false;
    let mut texts = Vec::new();
    let mut text_entries = 0usize;
    for (_, trak) in m.iter().filter(|(t, _)| t == b"trak") {
        let tr = mp4_children(&b, *trak)?;
        let mdia = sub(&b, child(&tr, b"mdia"))?;
        let minf = sub(&b, child(&mdia, b"minf"))?;
        let stbl = sub(&b, child(&minf, b"stbl"))?;
        let tkhd = mp4_header(&b, child(&tr, b"tkhd"));
        let mdhd = if child(&minf, b"stbl").is_some() {
            mp4_header(&b, child(&mdia, b"mdhd"))
        } else {
            None
        };
        let stsd = sized(child(&stbl, b"stsd"), 16);
        let (Some((id, _)), Some((timescale, duration)), Some(stsd)) = (tkhd, mdhd, stsd) else {
            continue;
        };
        if uint(&b, stsd.start + 4, 4) == 0 {
            continue;
        }
        let entry = &b[stsd.start + 12..stsd.start + 16];
        if !found_video
            && [
                b"avc1", b"avc2", b"avc3", b"avc4", b"av01", b"hvc1", b"hev1", b"encv",
            ]
            .iter()
            .any(|e| entry == e.as_slice())
        {
            found_video = true;
            let count = sample_sizes(&b, &stbl)?.count;
            let stts = runs(&b, child(&stbl, b"stts"), false);
            if timescale > 0 && count > 0 {
                let d = video_duration(&stts, count, duration as f64);
                let d = if d > 0.0 { d } else { duration as f64 };
                if d > 0.0 {
                    video_fps = fps(count as f64 * timescale as f64 / d);
                }
            }
        } else if entry == b"tx3g" {
            let edts = sub(&b, child(&tr, b"edts"))?;
            let mut edits: Vec<(f64, f64, bool)> = Vec::new();
            if let Some(e) = sized(child(&edts, b"elst"), 8) {
                let long = b[e.start] == 1;
                let size = if long { 20 } else { 12 };
                let count = (uint(&b, e.start + 4, 4) as usize).min((e.len() - 8) / size);
                if count > 345600usize.saturating_sub(text_entries) {
                    return err("MP4 sample table is invalid");
                }
                for i in 0..count {
                    let p = e.start + 8 + i * size;
                    let (seg, media) = if long {
                        (uint(&b, p, 8) as f64, uint(&b, p + 8, 8) as f64)
                    } else {
                        (
                            uint(&b, p, 4) as f64,
                            (uint(&b, p + 4, 4) as u32 as i32) as f64,
                        )
                    };
                    let normal = uint(&b, p + size - 4, 2) == 1 && uint(&b, p + size - 2, 2) == 0;
                    edits.push((seg, media, normal));
                }
            }
            let mut shift = Some(0.0);
            if !edits.is_empty() {
                let mut lead = 0.0;
                let mut media = None;
                let mut valid = true;
                for &(seg, mt, normal) in &edits {
                    if mt != -1.0 || media.is_some() {
                        if media.is_some() || !normal {
                            valid = false;
                            break;
                        }
                        media = Some(mt);
                    } else {
                        lead += seg;
                    }
                }
                shift = match media {
                    Some(mt) if valid && mt >= 0.0 => {
                        Some(lead / movie_scale as f64 * 1000.0 - mt / timescale as f64 * 1000.0)
                    }
                    _ => None,
                };
            }
            let sizes = sample_sizes(&b, &stbl)?;
            text_entries += edits.len() + sizes.count;
            if text_entries > 345600 {
                return err("MP4 sample table is invalid");
            }
            let ctts = child(&stbl, b"ctts").map(|c| runs(&b, Some(c), true));
            texts.push(TextTrack {
                id,
                timescale,
                duration,
                shift,
                stts: runs(&b, child(&stbl, b"stts"), false),
                ctts,
                sizes,
            });
        }
    }
    let mut candidates = Vec::new();
    for t in texts {
        if t.timescale == 0 {
            continue;
        }
        if let Some(r) = text_ranges(&b, &t).filter(|r| !r.is_empty()) {
            candidates.push(Candidate {
                track: t.id,
                ranges: Some(r),
                starts: Vec::new(),
            });
        }
    }
    finish("mp4", candidates, video_fps)
}
