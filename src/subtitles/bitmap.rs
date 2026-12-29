use super::{err, Res, DAY_MS};
use serde_json::{json, Value};
use std::io::Write;

#[derive(Default, Clone)]
pub(super) struct Candidate {
    pub(super) track: u64,
    pub(super) ranges: Option<Vec<(f64, f64)>>,
    pub(super) starts: Vec<f64>,
}

#[derive(Clone)]
struct Bitmap {
    track: u64,
    mode: u8,
    bitmap: Vec<u8>,
    active: usize,
}

fn set_bit(bitmap: &mut [u8], bin: usize, active: &mut usize) {
    if let Some(b) = bitmap.get_mut(bin / 8) {
        let mask = 1u8 << (bin % 8);
        if *b & mask == 0 {
            *b |= mask;
            *active += 1;
        }
    }
}

fn bitmap_ranges(track: u64, ranges: &[(f64, f64)]) -> Option<Bitmap> {
    let max = ranges.iter().fold(0.0f64, |m, r| m.max(r.1));
    if max <= 0.0 || max > DAY_MS {
        return None;
    }
    let mut bitmap = vec![0u8; (max / 250.0 / 8.0).ceil() as usize];
    let mut active = 0;
    for &(s, e) in ranges {
        let a = (s / 250.0).floor().max(0.0) as i64;
        let b = ((e - 1.0) / 250.0).floor() as i64;
        for bin in a..=b {
            if bin >= 0 {
                set_bit(&mut bitmap, bin as usize, &mut active);
            }
        }
    }
    (active >= 30).then_some(Bitmap {
        track,
        mode: 0,
        bitmap,
        active,
    })
}

fn bitmap_events(track: u64, starts: &[f64]) -> Option<Bitmap> {
    let max = starts.iter().fold(0.0f64, |m, r| m.max(*r));
    if max <= 0.0 || max > DAY_MS {
        return None;
    }
    let mut bitmap = vec![0u8; (max / 250.0 / 8.0).floor() as usize + 1];
    let mut active = 0;
    for &s in starts {
        let bin = (s / 250.0).floor();
        if bin >= 0.0 {
            set_bit(&mut bitmap, bin as usize, &mut active);
        }
    }
    (active >= 30).then_some(Bitmap {
        track,
        mode: 1,
        bitmap,
        active,
    })
}

fn coverage(ranges: &[(f64, f64)]) -> f64 {
    let (mut active, mut min, mut max, mut merged) =
        (0.0, f64::INFINITY, 0.0f64, f64::NEG_INFINITY);
    for &(s, e) in ranges {
        if s >= merged {
            active += e - s;
        } else if e > merged {
            active += e - merged;
        }
        if e > merged {
            merged = e;
        }
        if s < min {
            min = s;
        }
        if e > max {
            max = e;
        }
    }
    if max - min > 0.0 {
        active / (max - min)
    } else {
        1.0
    }
}

fn jaccard(a: &[u8], b: &[u8]) -> f64 {
    let (mut inter, mut union) = (0u32, 0u32);
    for i in 0..a.len().max(b.len()) {
        let x = *a.get(i).unwrap_or(&0);
        let y = *b.get(i).unwrap_or(&0);
        inter += (x & y).count_ones();
        union += (x | y).count_ones();
    }
    if union > 0 {
        inter as f64 / union as f64
    } else {
        0.0
    }
}

fn select(c: &[Bitmap], limit: usize) -> Vec<Bitmap> {
    let sim = |a: usize, b: usize| jaccard(&c[a].bitmap, &c[b].bitmap);
    let mut groups: Vec<Vec<usize>> = Vec::new();
    for i in 0..c.len() {
        if let Some(g) = groups
            .iter_mut()
            .find(|g| g.iter().all(|&j| sim(i, j) >= 0.85))
        {
            g.push(i);
        } else {
            groups.push(vec![i]);
        }
    }
    let max_active = |g: &Vec<usize>| g.iter().map(|&i| c[i].active).max().unwrap_or(0);
    groups.sort_by(|a, b| {
        b.len()
            .cmp(&a.len())
            .then_with(|| max_active(b).cmp(&max_active(a)))
            .then_with(|| c[a[0]].track.cmp(&c[b[0]].track))
    });
    groups
        .into_iter()
        .take(limit)
        .map(|g| {
            let score = |i: usize| g.iter().map(|&j| sim(i, j)).sum::<f64>() / g.len() as f64;
            let mut scored: Vec<(usize, f64)> = g.iter().map(|&i| (i, score(i))).collect();
            scored.sort_by(|a, b| {
                b.1.partial_cmp(&a.1)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| c[b.0].active.cmp(&c[a.0].active))
                    .then_with(|| c[a.0].track.cmp(&c[b.0].track))
            });
            c[scored[0].0].clone()
        })
        .collect()
}

fn encode(selected: &mut Vec<Bitmap>) -> Res<String> {
    use base64::Engine;
    while !selected.is_empty() {
        let mut body = vec![selected.len() as u8];
        for c in selected.iter() {
            body.push(c.mode);
            body.extend_from_slice(&(c.bitmap.len() as u32).to_be_bytes());
            body.extend_from_slice(&c.bitmap);
        }
        let mut enc =
            flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
        enc.write_all(&body)
            .map_err(|_| "subtitle signature compression failed".to_string())?;
        let data = enc
            .finish()
            .map_err(|_| "subtitle signature compression failed".to_string())?;
        let sig = format!(
            "v1.{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(data)
        );
        if sig.len() <= 6144 {
            return Ok(sig);
        }
        selected.pop();
    }
    err("complete embedded subtitle timing is too large")
}

pub(super) fn fps(f: f64) -> Option<u32> {
    if !f.is_finite() || f <= 0.0 {
        return None;
    }
    let m = (f * 1000.0).round();
    if (5000.0..=120000.0).contains(&m) {
        Some(m as u32)
    } else {
        None
    }
}

pub(super) fn finish(
    container: &str,
    candidates: Vec<Candidate>,
    video_fps: Option<u32>,
) -> Res<Value> {
    let mut ranges = Vec::new();
    let mut events = Vec::new();
    for c in candidates {
        if let Some(r) = c.ranges {
            let cov = coverage(&r);
            if cov <= 0.8 {
                ranges.extend(bitmap_ranges(c.track, &r));
            }
            if cov > 0.6 {
                let starts: Vec<f64> = r.iter().map(|x| x.0).collect();
                events.extend(bitmap_events(c.track, &starts));
            }
        } else {
            events.extend(bitmap_events(c.track, &c.starts));
        }
    }
    if ranges.is_empty() && events.is_empty() {
        return Ok(json!({"signature": null, "container": container, "videoFpsMilli": video_fps}));
    }
    ranges.sort_by_key(|c| c.track);
    events.sort_by_key(|c| c.track);
    let mut selected = select(&ranges, 4);
    selected.extend(select(&events, 2));
    let sig = encode(&mut selected)?;
    Ok(json!({
        "signature": sig,
        "resolutionMs": 250,
        "activeBins": selected.iter().map(|c| c.active).collect::<Vec<_>>(),
        "trackIds": selected.iter().map(|c| c.track).collect::<Vec<_>>(),
        "trackModes": selected.iter().map(|c| if c.mode == 1 { "event" } else { "range" }).collect::<Vec<_>>(),
        "container": container,
        "videoFpsMilli": video_fps
    }))
}
