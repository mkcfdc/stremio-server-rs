//! Subtitle auto-sync.
//!
//! - GET /subtitles/autosync.vtt?video=<media url>&from=<subtitle url>[&track=N][&offset=ms]
//! - GET /subtitles/autosync.json?video=<media url>&from=<subtitle url>[&track=N]
//!
//! Aligns an external subtitle (add-on SRT/VTT) to the media:
//! 1. Reference = embedded subtitle timing. Exact cue times come from the embedded text
//!    track (/embedded/N.vtt extraction); when the file only has bitmap subtitles
//!    (PGS/VobSub) or text extraction fails, the 250 ms timing signature from the
//!    /subtitleSignature code is used instead.
//! 2. Fallback with no embedded subtitle timing: ffsubsync-style voice-activity
//!    alignment against the audio (ffmpeg decodes a bounded slice of mono 8 kHz PCM).
//!
//! The fit is t_video = scale * t_sub + offset. Scale is 1 (constant offset) unless a
//! framerate ratio (23.976/24/25/29.97/30) clearly fits better. Results report a
//! confidence; below the threshold the original subtitle is returned unchanged.
//! Results are cached per (media, subtitle, track). URLs are never logged.

use crate::{log, query_str, query_url, random_token, Shared};
use axum::{
    extract::{RawQuery, State},
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::process::Command;

/// Confidence needed before a correction is applied.
pub(crate) const MIN_CONFIDENCE: f64 = 0.5;
/// Largest constant offset searched, seconds.
const MAX_SHIFT_S: f64 = 600.0;
/// Audio fallback: seconds of audio analysed from the start.
const AUDIO_MAX_S: f64 = 1500.0;
const AUDIO_RATE: usize = 8000;
const AUDIO_TIMEOUT: Duration = Duration::from_secs(90);
const MAX_SUB_BYTES: usize = 8 * 1024 * 1024;
const CACHE_MAX: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Cue {
    pub start: f64,
    pub end: f64,
}

#[derive(Clone, Debug)]
pub(crate) struct SyncResult {
    pub applied: bool,
    pub method: &'static str,
    pub confidence: f64,
    pub scale: f64,
    pub offset_ms: i64,
    pub matched: f64,
    pub reason: String,
    pub vtt: String,
    pub cpu_ms: u64,
    pub elapsed_ms: u64,
}

// ---------------------------------------------------------------- parsing

fn parse_stamp(t: &str) -> Option<f64> {
    let t = t.trim().replace(',', ".");
    let (hms, frac) = match t.rsplit_once('.') {
        Some((a, b)) => (a, b),
        None => (t.as_str(), "0"),
    };
    if !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let parts: Vec<&str> = hms.split(':').collect();
    let mut secs = 0f64;
    if parts.is_empty() || parts.len() > 3 {
        return None;
    }
    for p in &parts {
        if p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        secs = secs * 60.0 + p.parse::<f64>().ok()?;
    }
    let f: f64 = format!("0.{}", frac).parse().ok()?;
    Some(secs + f)
}

/// Cue intervals (seconds) from SRT, WebVTT or ASS/SSA event lines.
pub(crate) fn parse_cues(text: &str) -> Vec<Cue> {
    let mut out = Vec::new();
    for line in text.lines() {
        let line = line.trim_start_matches('\u{feff}');
        if let Some((a, rest)) = line.split_once("-->") {
            let b = rest.split_whitespace().next().unwrap_or("");
            if let (Some(s), Some(e)) = (parse_stamp(a), parse_stamp(b)) {
                if e >= s {
                    out.push(Cue { start: s, end: e });
                }
            }
        } else if let Some(rest) = line.strip_prefix("Dialogue:") {
            let f: Vec<&str> = rest.splitn(4, ',').collect();
            if f.len() >= 3 {
                if let (Some(s), Some(e)) = (parse_stamp(f[1]), parse_stamp(f[2])) {
                    out.push(Cue { start: s, end: e });
                }
            }
        }
    }
    out.sort_by(|a, b| {
        a.start
            .partial_cmp(&b.start)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    out
}

fn fmt_stamp(ms: i64) -> String {
    let ms = ms.max(0);
    format!(
        "{:02}:{:02}:{:02}.{:03}",
        ms / 3_600_000,
        (ms / 60_000) % 60,
        (ms / 1000) % 60,
        ms % 1000
    )
}

/// Rewrite every cue timing as scale * t + offset_ms. Cues ending at or before 0 are dropped.
pub(crate) fn transform_vtt(vtt: &str, scale: f64, offset_ms: i64) -> String {
    let mut out: Vec<String> = Vec::new();
    let lines: Vec<&str> = vtt.split('\n').collect();
    let mut i = 0;
    while i < lines.len() {
        let line = lines[i];
        if let Some((a, rest)) = line.split_once("-->") {
            let rest_trim = rest.trim_start();
            let (b, settings) = match rest_trim.find(|c: char| c.is_whitespace()) {
                Some(k) => (&rest_trim[..k], &rest_trim[k..]),
                None => (rest_trim, ""),
            };
            let (Some(sa), Some(sb)) = (parse_stamp(a), parse_stamp(b)) else {
                out.push(line.to_string());
                i += 1;
                continue;
            };
            let na = (sa * scale * 1000.0).round() as i64 + offset_ms;
            let nb = (sb * scale * 1000.0).round() as i64 + offset_ms;
            let mut body = Vec::new();
            let mut j = i + 1;
            while j < lines.len() && !lines[j].trim().is_empty() {
                body.push(lines[j]);
                j += 1;
            }
            if nb <= 0 {
                if let Some(prev) = out.last() {
                    if !prev.trim().is_empty() && !prev.contains("-->") && prev.trim() != "WEBVTT" {
                        out.pop();
                    }
                }
            } else {
                out.push(format!(
                    "{} --> {}{}",
                    fmt_stamp(na),
                    fmt_stamp(nb),
                    settings
                ));
                out.extend(body.iter().map(|l| l.to_string()));
            }
            i = j;
            continue;
        }
        out.push(line.to_string());
        i += 1;
    }
    out.join("\n")
}

// ---------------------------------------------------------------- alignment core

#[derive(Clone, Copy, Debug)]
pub(crate) struct Fit {
    pub scale: f64,
    pub offset: f64,
    /// Fraction of subtitle starts that land on a reference start (within tolerance).
    pub matched: f64,
    /// Second-best offset's matched fraction, excluding the neighbourhood of the best.
    pub runner_up: f64,
}

const TOL: f64 = 0.30;

fn nearest_dist(sorted: &[f64], x: f64) -> f64 {
    if sorted.is_empty() {
        return f64::INFINITY;
    }
    let i = sorted.partition_point(|&v| v < x);
    let mut d = f64::INFINITY;
    if i < sorted.len() {
        d = d.min((sorted[i] - x).abs());
    }
    if i > 0 {
        d = d.min((sorted[i - 1] - x).abs());
    }
    d
}

fn median(v: &mut [f64]) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    v[v.len() / 2]
}

/// Score offset o for mapping t -> scale*t + o: fraction of mapped subtitle starts
/// close to a reference start. Subtitles outside the reference span are ignored.
fn score_offset(reference: &[f64], subs: &[f64], scale: f64, o: f64, tol: f64) -> (f64, usize) {
    let (lo, hi) = (reference[0] - 5.0, reference[reference.len() - 1] + 5.0);
    let (mut hit, mut n) = (0usize, 0usize);
    for &s in subs {
        let t = scale * s + o;
        if t < lo || t > hi {
            continue;
        }
        n += 1;
        if nearest_dist(reference, t) <= tol {
            hit += 1;
        }
    }
    if n == 0 {
        (0.0, 0)
    } else {
        (hit as f64 / n as f64, n)
    }
}

/// Best constant offset for a fixed scale, by voting on start pairs then refining.
fn best_offset(reference: &[f64], subs: &[f64], scale: f64, tol: f64) -> Fit {
    let bin = 0.1;
    let mut votes: HashMap<i64, u32> = HashMap::new();
    // Cap pair count for very dense inputs.
    let rstep = (reference.len() / 3000).max(1);
    let sstep = (subs.len() / 3000).max(1);
    for &r in reference.iter().step_by(rstep) {
        for &s in subs.iter().step_by(sstep) {
            let o = r - scale * s;
            if o.abs() <= MAX_SHIFT_S {
                *votes.entry((o / bin).round() as i64).or_insert(0) += 1;
            }
        }
    }
    let mut cands: Vec<(i64, u32)> = votes.into_iter().collect();
    cands.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.abs().cmp(&b.0.abs())));
    cands.truncate(12);
    let mut scored: Vec<(f64, f64)> = Vec::new(); // (score, offset)
    for (k, _) in &cands {
        let o = *k as f64 * bin;
        // refine on a fine grid around the candidate
        let mut best = (score_offset(reference, subs, scale, o, tol).0, o);
        for d in -4..=4 {
            let oo = o + d as f64 * 0.025;
            let sc = score_offset(reference, subs, scale, oo, tol).0;
            if sc > best.0 + 1e-9 {
                best = (sc, oo);
            }
        }
        scored.push(best);
    }
    if scored.is_empty() {
        return Fit {
            scale,
            offset: 0.0,
            matched: 0.0,
            runner_up: 0.0,
        };
    }
    scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
    let (mut best_score, mut best_o) = scored[0];
    // Prefer no change when it scores the same.
    for &(sc, o) in &scored {
        if sc >= best_score - 1e-9 && o.abs() < best_o.abs() {
            best_o = o;
        }
    }
    // Refine offset to the median signed error of matched starts (sub-bin accuracy).
    let mut errs = Vec::new();
    for &s in subs {
        let t = scale * s + best_o;
        let i = reference.partition_point(|&v| v < t);
        let mut best: Option<f64> = None;
        for j in [i.wrapping_sub(1), i] {
            if let Some(&r) = reference.get(j) {
                if best.is_none_or(|b| (r - t).abs() < (b - t).abs()) {
                    best = Some(r);
                }
            }
        }
        if let Some(r) = best {
            if (r - t).abs() <= tol {
                errs.push(r - t);
            }
        }
    }
    let mut errs_sorted = errs.clone();
    let med = median(&mut errs_sorted);
    if med.is_finite() {
        best_o += med;
    }
    best_score = score_offset(reference, subs, scale, best_o, tol).0;
    let mut runner: f64 = 0.0;
    for &(sc, o) in &scored {
        if (o - best_o).abs() > 1.0 {
            runner = runner.max(sc);
        }
    }
    Fit {
        scale,
        offset: best_o,
        matched: best_score,
        runner_up: runner,
    }
}

const SCALES: &[f64] = &[
    1.0,
    25.0 / 23.976,
    23.976 / 25.0,
    24.0 / 23.976,
    23.976 / 24.0,
    25.0 / 24.0,
    24.0 / 25.0,
    30.0 / 29.97,
    29.97 / 30.0,
    25.0 / 29.97,
    29.97 / 25.0,
    23.976 / 29.97,
    29.97 / 23.976,
];

/// Align subtitle starts to reference starts. Returns the best fit.
pub(crate) fn align(reference: &[f64], subs: &[f64]) -> Option<Fit> {
    if reference.len() < 8 || subs.len() < 8 {
        return None;
    }
    let base = best_offset(reference, subs, 1.0, TOL);
    let mut best = base;
    for &sc in SCALES.iter().skip(1) {
        let f = best_offset(reference, subs, sc, TOL);
        // A framerate correction must be clearly better than the constant offset.
        if f.matched > best.matched + 0.08 && f.matched > base.matched + 0.08 {
            best = f;
        }
    }
    Some(best)
}

pub(crate) fn confidence(f: &Fit) -> f64 {
    let prominence = if f.matched > 0.0 {
        (1.0 - f.runner_up / f.matched).clamp(0.0, 1.0)
    } else {
        0.0
    };
    // Prominence matters: a periodic or unrelated subtitle can match many starts by chance.
    (f.matched * (0.35 + 0.65 * prominence)).clamp(0.0, 1.0)
}

// ---------------------------------------------------------------- signature decoding

/// Decode a v1 /subtitleSignature into reference start times (seconds).
pub(crate) fn signature_starts(sig: &str) -> Vec<f64> {
    use base64::Engine;
    let Some(b64) = sig.strip_prefix("v1.") else {
        return Vec::new();
    };
    let Ok(data) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(b64) else {
        return Vec::new();
    };
    let mut raw = Vec::new();
    if std::io::Read::read_to_end(&mut flate2::read::DeflateDecoder::new(&data[..]), &mut raw)
        .is_err()
    {
        return Vec::new();
    }
    if raw.is_empty() {
        return Vec::new();
    }
    let count = raw[0] as usize;
    let mut p = 1;
    let mut best_range: Vec<f64> = Vec::new();
    let mut best_event: Vec<f64> = Vec::new();
    for _ in 0..count {
        if p + 5 > raw.len() {
            break;
        }
        let mode = raw[p];
        let len = u32::from_be_bytes(raw[p + 1..p + 5].try_into().unwrap()) as usize;
        p += 5;
        if p + len > raw.len() {
            break;
        }
        let bm = &raw[p..p + len];
        p += len;
        let mut starts = Vec::new();
        let mut prev = false;
        for i in 0..len * 8 {
            let bit = bm[i / 8] & (1 << (i % 8)) != 0;
            if bit && (mode == 1 || !prev) {
                starts.push(i as f64 * 0.25);
            }
            prev = bit;
        }
        if mode == 0 {
            if starts.len() > best_range.len() {
                best_range = starts;
            }
        } else if starts.len() > best_event.len() {
            best_event = starts;
        }
    }
    if best_range.len() >= 8 {
        best_range
    } else {
        best_event
    }
}

// ---------------------------------------------------------------- voice activity

/// Speech mask at 100 Hz from mono PCM: frames louder than an adaptive threshold.
pub(crate) fn voice_activity(pcm: &[i16], rate: usize) -> Vec<bool> {
    let frame = rate / 100; // 10 ms
    if frame == 0 || pcm.len() < frame {
        return Vec::new();
    }
    let n = pcm.len() / frame;
    let mut db = Vec::with_capacity(n);
    for i in 0..n {
        let s = &pcm[i * frame..(i + 1) * frame];
        let sum: f64 = s.iter().map(|&x| (x as f64) * (x as f64)).sum();
        let rms = (sum / frame as f64).sqrt() / 32768.0;
        db.push(20.0 * (rms + 1e-9).log10());
    }
    let mut sorted = db.clone();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let noise = sorted[sorted.len() / 10];
    let loud = sorted[sorted.len() * 95 / 100];
    // Threshold between noise floor and loud speech; keep it sane for quiet mixes.
    let thr = (noise + 0.35 * (loud - noise))
        .max(noise + 6.0)
        .min(loud - 3.0);
    let mut mask: Vec<bool> = db.iter().map(|&d| d > thr && d > -55.0).collect();
    // Fill gaps shorter than 150 ms and drop bursts shorter than 80 ms.
    let fill = 15;
    let mut i = 0;
    while i < mask.len() {
        if !mask[i] {
            let mut j = i;
            while j < mask.len() && !mask[j] {
                j += 1;
            }
            if i > 0 && j < mask.len() && j - i <= fill {
                for m in mask.iter_mut().take(j).skip(i) {
                    *m = true;
                }
            }
            i = j;
        } else {
            i += 1;
        }
    }
    let mut i = 0;
    while i < mask.len() {
        if mask[i] {
            let mut j = i;
            while j < mask.len() && mask[j] {
                j += 1;
            }
            if j - i < 8 {
                for m in mask.iter_mut().take(j).skip(i) {
                    *m = false;
                }
            }
            i = j;
        } else {
            i += 1;
        }
    }
    mask
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct AudioFit {
    pub scale: f64,
    pub offset: f64,
    pub score: f64,
    pub baseline: f64,
    pub runner_up: f64,
}

/// Overlap score between the speech mask and the subtitle cues mapped by scale*t + o,
/// using prefix sums so each candidate costs O(cues).
struct Overlap<'a> {
    prefix: Vec<u32>,
    speech_total: u32,
    len: usize,
    _p: std::marker::PhantomData<&'a ()>,
}

impl<'a> Overlap<'a> {
    fn new(speech: &'a [bool]) -> Self {
        let mut prefix = Vec::with_capacity(speech.len() + 1);
        let mut acc = 0u32;
        prefix.push(0);
        for &s in speech {
            if s {
                acc += 1;
            }
            prefix.push(acc);
        }
        Overlap {
            prefix,
            speech_total: acc,
            len: speech.len(),
            _p: std::marker::PhantomData,
        }
    }

    fn score(&self, cues: &[Cue], scale: f64, o: f64) -> f64 {
        let (mut inter, mut sub_total) = (0u32, 0u32);
        let mut last_end = 0usize;
        for c in cues {
            let a = ((scale * c.start + o) * 100.0).round();
            let b = ((scale * c.end + o) * 100.0).round();
            if b <= 0.0 || a >= self.len as f64 {
                continue;
            }
            let mut a = a.max(0.0) as usize;
            let b = (b.max(0.0) as usize).min(self.len);
            // overlapping cues are counted once
            a = a.max(last_end);
            if b <= a {
                continue;
            }
            last_end = b;
            sub_total += (b - a) as u32;
            inter += self.prefix[b] - self.prefix[a];
        }
        if self.speech_total == 0 || sub_total == 0 {
            return 0.0;
        }
        2.0 * inter as f64 / (self.speech_total + sub_total) as f64
    }
}

/// ffsubsync-style search: coarse offset scan at 100 Hz, then fine scan, over scale candidates.
pub(crate) fn align_audio(speech: &[bool], cues: &[Cue]) -> Option<AudioFit> {
    if speech.len() < 3000 || cues.len() < 8 {
        return None;
    }
    let frac = speech.iter().filter(|x| **x).count() as f64 / speech.len() as f64;
    if !(0.02..=0.95).contains(&frac) {
        return None;
    }
    let ov = Overlap::new(speech);
    let scan = |scale: f64, from: f64, to: f64, step: f64| -> Vec<(f64, f64)> {
        let mut v = Vec::new();
        let mut o = from;
        while o <= to {
            v.push((ov.score(cues, scale, o), o));
            o += step;
        }
        v
    };
    let mut best: Option<AudioFit> = None;
    let mut base_score = 0.0;
    for (si, &scale) in SCALES.iter().enumerate() {
        let coarse = scan(scale, -120.0, 120.0, 0.1);
        let Some(&(cscore, co)) = coarse
            .iter()
            .max_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal))
        else {
            continue;
        };
        let fine = scan(scale, co - 0.1, co + 0.1, 0.01);
        let &(fscore, fo) = fine
            .iter()
            .max_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal))
            .unwrap_or(&(cscore, co));
        let mut runner: f64 = 0.0;
        for &(s, o) in &coarse {
            if (o - fo).abs() > 1.5 {
                runner = runner.max(s);
            }
        }
        let fit = AudioFit {
            scale,
            offset: fo,
            score: fscore,
            baseline: 0.0,
            runner_up: runner,
        };
        if si == 0 {
            base_score = fscore;
            best = Some(fit);
        } else if let Some(b) = best {
            if fscore > b.score + 0.05 && fscore > base_score + 0.05 {
                best = Some(fit);
            }
        }
    }
    let mut b = best?;
    // Baseline: average overlap at offsets far from the best.
    let coarse = scan(b.scale, -120.0, 120.0, 0.5);
    let far: Vec<f64> = coarse
        .iter()
        .filter(|(_, o)| (o - b.offset).abs() > 3.0)
        .map(|(s, _)| *s)
        .collect();
    b.baseline = if far.is_empty() {
        0.0
    } else {
        far.iter().sum::<f64>() / far.len() as f64
    };
    Some(b)
}

pub(crate) fn audio_confidence(f: &AudioFit) -> f64 {
    if f.score <= 0.0 {
        return 0.0;
    }
    let lift = ((f.score - f.baseline) / f.score).clamp(0.0, 1.0);
    let prom = ((f.score - f.runner_up) / f.score).clamp(0.0, 1.0);
    (f.score * (0.5 + 0.5 * lift) * (0.6 + 0.4 * (prom / 0.3).min(1.0))).clamp(0.0, 1.0)
}

// ---------------------------------------------------------------- cache

#[derive(Default)]
struct Cache {
    map: HashMap<String, (SyncResult, Instant)>,
}

fn cache() -> &'static Mutex<Cache> {
    static C: OnceLock<Mutex<Cache>> = OnceLock::new();
    C.get_or_init(|| Mutex::new(Cache::default()))
}

fn cache_key(media: &str, sub: &str, track: Option<usize>) -> String {
    crate::util::hash_id(&format!("{}\n{}\n{:?}", media, sub, track))
        + &crate::util::hash_id(&format!("{:?}\n{}\n{}", track, sub, media))
}

// ---------------------------------------------------------------- media access

struct TokenGuard {
    app: Shared,
    tok: String,
}

impl Drop for TokenGuard {
    fn drop(&mut self) {
        let app = self.app.clone();
        let tok = self.tok.clone();
        tokio::spawn(async move {
            app.tokens.lock().await.remove(&tok);
        });
    }
}

async fn local_src(app: &Shared, url: &str) -> (TokenGuard, String) {
    let tok = random_token();
    app.tokens.lock().await.insert(tok.clone(), url.to_string());
    let src = format!("http://127.0.0.1:{}/src/{}", app.cfg.port, tok);
    (
        TokenGuard {
            app: app.clone(),
            tok,
        },
        src,
    )
}

async fn fetch_subtitle(app: &Shared, url: &str) -> Result<String, String> {
    let resp = app
        .relay_client
        .get(url)
        .timeout(Duration::from_secs(30))
        .send()
        .await
        .map_err(|_| "subtitle fetch failed".to_string())?;
    if !resp.status().is_success() {
        return Err("subtitle upstream error".to_string());
    }
    let bytes = resp
        .bytes()
        .await
        .map_err(|_| "subtitle read failed".to_string())?;
    if bytes.len() > MAX_SUB_BYTES {
        return Err("subtitle too large".to_string());
    }
    Ok(decode_bytes(&bytes))
}

fn decode_bytes(bytes: &[u8]) -> String {
    if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        if let Ok(s) = std::str::from_utf8(&bytes[3..]) {
            return s.to_string();
        }
    }
    if bytes.starts_with(&[0xFF, 0xFE]) && bytes.len() >= 4 {
        let v: Vec<u16> = bytes[2..]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| u16::from_le_bytes([c[0], c[1]]))
            .collect();
        return String::from_utf16_lossy(&v);
    }
    if bytes.starts_with(&[0xFE, 0xFF]) && bytes.len() >= 4 {
        let v: Vec<u16> = bytes[2..]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| u16::from_be_bytes([c[0], c[1]]))
            .collect();
        return String::from_utf16_lossy(&v);
    }
    if let Ok(s) = std::str::from_utf8(bytes) {
        return s.to_string();
    }
    // Latin-1 / Windows-1252 fallback: timing lines are ASCII either way.
    bytes.iter().map(|&b| b as char).collect()
}

fn to_vtt(raw: &str) -> String {
    let norm = raw.replace("\r\n", "\n").replace('\r', "\n");
    let trimmed = norm.trim_start_matches('\u{feff}').trim_start();
    if trimmed.starts_with("WEBVTT") {
        return trimmed.to_string();
    }
    let mut out = String::with_capacity(trimmed.len() + 32);
    out.push_str("WEBVTT\n\n");
    for line in trimmed.lines() {
        if line.contains("-->") {
            out.push_str(&line.replace(',', "."));
        } else {
            out.push_str(line);
        }
        out.push('\n');
    }
    out
}

struct SubTrack {
    n: usize,
    text: bool,
    forced: bool,
}

async fn subtitle_streams(app: &Shared, src: &str) -> Vec<SubTrack> {
    let out = Command::new(&app.cfg.ffprobe)
        .args(["-v", "quiet", "-print_format", "json", "-show_streams", src])
        .output()
        .await;
    let Ok(out) = out else { return Vec::new() };
    let Ok(v) = serde_json::from_slice::<Value>(&out.stdout) else {
        return Vec::new();
    };
    let mut tracks = Vec::new();
    for s in v
        .get("streams")
        .and_then(|s| s.as_array())
        .into_iter()
        .flatten()
    {
        if s.get("codec_type").and_then(|x| x.as_str()) != Some("subtitle") {
            continue;
        }
        let codec = s.get("codec_name").and_then(|x| x.as_str()).unwrap_or("");
        let forced = s
            .get("disposition")
            .and_then(|d| d.get("forced"))
            .and_then(|v| v.as_i64())
            .unwrap_or(0)
            != 0;
        tracks.push(SubTrack {
            n: tracks.len(),
            text: !crate::routes::is_bitmap_sub(codec),
            forced,
        });
    }
    tracks
}

async fn embedded_text_cues(app: &Shared, src: &str, n: usize) -> Vec<Cue> {
    let map = format!("0:s:{}", n);
    let out = tokio::time::timeout(
        Duration::from_secs(60),
        Command::new(&app.cfg.ffmpeg)
            .args([
                "-hide_banner",
                "-loglevel",
                "error",
                "-i",
                src,
                "-map",
                &map,
                "-c:s",
                "webvtt",
                "-f",
                "webvtt",
                "pipe:1",
            ])
            .kill_on_drop(true)
            .output(),
    )
    .await;
    match out {
        Ok(Ok(o)) if o.status.success() => parse_cues(&String::from_utf8_lossy(&o.stdout)),
        _ => Vec::new(),
    }
}

async fn audio_pcm(app: &Shared, src: &str) -> Result<Vec<i16>, String> {
    let t = AUDIO_MAX_S.to_string();
    let fut = Command::new(&app.cfg.ffmpeg)
        .args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-nostdin",
            "-threads",
            "1",
            "-i",
            src,
            "-t",
            &t,
            "-vn",
            "-sn",
            "-dn",
            "-map",
            "0:a:0",
            "-ac",
            "1",
            "-ar",
            "8000",
            "-threads",
            "1",
            "-c:a",
            "pcm_s16le",
            "-f",
            "matroska",
            "pipe:1",
        ])
        .kill_on_drop(true)
        .output();
    let out = tokio::time::timeout(AUDIO_TIMEOUT, fut)
        .await
        .map_err(|_| "audio analysis timed out".to_string())?
        .map_err(|_| "ffmpeg failed".to_string())?;
    if out.stdout.len() < 2 {
        return Err("no audio decoded".to_string());
    }
    if out.stdout.starts_with(&[0x1A, 0x45, 0xDF, 0xA3]) {
        let pcm = matroska_pcm(&out.stdout);
        if pcm.is_empty() {
            return Err("no audio decoded".to_string());
        }
        return Ok(pcm);
    }
    Ok(out
        .stdout
        .as_chunks::<2>()
        .0
        .iter()
        .map(|c| i16::from_le_bytes([c[0], c[1]]))
        .collect())
}

/// CPU time (ms) used by this process and its finished children (ffmpeg/ffprobe), from /proc.
fn cpu_used_ms() -> u64 {
    let ticks = unsafe { sysconf(2) }; // _SC_CLK_TCK
    let ticks = if ticks > 0 { ticks as u64 } else { 100 };
    let mut total = 0u64;
    if let Ok(s) = std::fs::read_to_string("/proc/self/stat") {
        if let Some(rest) = s.rsplit_once(')') {
            let f: Vec<&str> = rest.1.split_whitespace().collect();
            // Fields 14..17 (1-based) are utime, stime, cutime, cstime; index 0 here is field 3.
            for i in [11usize, 12, 13, 14] {
                total += f.get(i).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
            }
        }
    }
    total * 1000 / ticks
}

extern "C" {
    fn sysconf(name: i32) -> i64;
}

/// Read an EBML variable-length integer. Returns (value, length, all_value_bits_set).
fn ebml_vint(b: &[u8], p: usize, keep_marker: bool) -> Option<(u64, usize, bool)> {
    let first = *b.get(p)?;
    if first == 0 {
        return None;
    }
    let len = first.leading_zeros() as usize + 1;
    if len > 8 || p + len > b.len() {
        return None;
    }
    let mask = if len == 8 { 0 } else { 0xffu8 >> len };
    let mut v = if keep_marker {
        first as u64
    } else {
        (first & mask) as u64
    };
    let mut all_ones = (first & mask) == mask;
    for &x in &b[p + 1..p + len] {
        v = (v << 8) | x as u64;
        all_ones &= x == 0xff;
    }
    Some((v, len, all_ones))
}

/// Extract little-endian 16-bit mono samples from a Matroska stream that carries one
/// pcm_s16le audio track. The production image's ffmpeg has no raw PCM muxer, so the
/// audio fallback asks for Matroska output instead.
pub(crate) fn matroska_pcm(b: &[u8]) -> Vec<i16> {
    let mut out = Vec::new();
    if b.len() < 4 || b[..4] != [0x1A, 0x45, 0xDF, 0xA3] {
        return out;
    }
    // Walk top-level elements to find the Segment, then walk its children.
    let mut p = 0usize;
    let mut seg: Option<(usize, usize)> = None;
    while p < b.len() {
        let Some((id, idl, _)) = ebml_vint(b, p, true) else {
            break;
        };
        let Some((size, sl, unknown)) = ebml_vint(b, p + idl, false) else {
            break;
        };
        let start = p + idl + sl;
        let end = if unknown {
            b.len()
        } else {
            (start + size as usize).min(b.len())
        };
        if id == 0x1853_8067 {
            seg = Some((start, end));
            break;
        }
        p = end;
    }
    let Some((mut p, end)) = seg else { return out };
    let mut clusters: Vec<(usize, usize)> = Vec::new();
    while p < end {
        let Some((id, idl, _)) = ebml_vint(b, p, true) else {
            break;
        };
        let Some((size, sl, unknown)) = ebml_vint(b, p + idl, false) else {
            break;
        };
        let start = p + idl + sl;
        let cend = if unknown {
            end
        } else {
            (start + size as usize).min(end)
        };
        if id == 0x1F43_B675 {
            clusters.push((start, cend));
        }
        if cend <= p {
            break;
        }
        p = cend;
    }
    for (cs, ce) in clusters {
        let mut q = cs;
        while q < ce {
            let Some((id, idl, _)) = ebml_vint(b, q, true) else {
                break;
            };
            let Some((size, sl, unknown)) = ebml_vint(b, q + idl, false) else {
                break;
            };
            let start = q + idl + sl;
            let bend = if unknown {
                ce
            } else {
                (start + size as usize).min(ce)
            };
            match id {
                0xA3 => push_block(&b[start..bend], &mut out),
                0xA0 => {
                    let mut r = start;
                    while r < bend {
                        let Some((bid, bil, _)) = ebml_vint(b, r, true) else {
                            break;
                        };
                        let Some((bs, bsl, _)) = ebml_vint(b, r + bil, false) else {
                            break;
                        };
                        let bs0 = r + bil + bsl;
                        let be = (bs0 + bs as usize).min(bend);
                        if bid == 0xA1 {
                            push_block(&b[bs0..be], &mut out);
                        }
                        if be <= r {
                            break;
                        }
                        r = be;
                    }
                }
                _ => {}
            }
            if bend <= q {
                break;
            }
            q = bend;
        }
    }
    out
}

/// A block: track vint, int16 timestamp, flags, then frame data (lacing handled).
fn push_block(blk: &[u8], out: &mut Vec<i16>) {
    let Some((_, tl, _)) = ebml_vint(blk, 0, false) else {
        return;
    };
    if blk.len() < tl + 3 {
        return;
    }
    let flags = blk[tl + 2];
    let lacing = (flags >> 1) & 0x3;
    let data = &blk[tl + 3..];
    let mut frames: Vec<&[u8]> = Vec::new();
    if lacing == 0 {
        frames.push(data);
    } else {
        if data.is_empty() {
            return;
        }
        let n = data[0] as usize + 1;
        let mut p = 1;
        let mut sizes: Vec<usize> = Vec::new();
        match lacing {
            2 => {
                // fixed-size lacing
                let each = (data.len() - p) / n;
                sizes = vec![each; n];
            }
            1 => {
                // Xiph lacing
                for _ in 0..n - 1 {
                    let mut s = 0usize;
                    while p < data.len() {
                        let v = data[p];
                        p += 1;
                        s += v as usize;
                        if v != 255 {
                            break;
                        }
                    }
                    sizes.push(s);
                }
            }
            _ => {
                // EBML lacing
                let Some((first, l, _)) = ebml_vint(data, p, false) else {
                    return;
                };
                p += l;
                sizes.push(first as usize);
                let mut prev = first as i64;
                for _ in 1..n - 1 {
                    let Some((v, l, _)) = ebml_vint(data, p, false) else {
                        return;
                    };
                    p += l;
                    let bias = (1i64 << (7 * l as i64 - 1)) - 1;
                    prev += v as i64 - bias;
                    sizes.push(prev.max(0) as usize);
                }
            }
        }
        let mut off = p;
        for s in &sizes {
            if off + s > data.len() {
                return;
            }
            frames.push(&data[off..off + s]);
            off += s;
        }
        if n > sizes.len() && off <= data.len() {
            frames.push(&data[off..]);
        }
    }
    for f in frames {
        out.extend(f.as_chunks::<2>().0.iter().map(|c| i16::from_le_bytes(*c)));
    }
}

// ---------------------------------------------------------------- orchestration

async fn compute(app: &Shared, media: &str, sub_text: &str, track: Option<usize>) -> SyncResult {
    let started = Instant::now();
    let cpu0 = cpu_used_ms();
    let original = to_vtt(sub_text);
    let sub_cues = parse_cues(sub_text);
    let mut res = SyncResult {
        applied: false,
        method: "none",
        confidence: 0.0,
        scale: 1.0,
        offset_ms: 0,
        matched: 0.0,
        reason: String::new(),
        vtt: original.clone(),
        cpu_ms: 0,
        elapsed_ms: 0,
    };
    if sub_cues.len() < 8 {
        res.reason = "subtitle has too few cues".into();
        res.elapsed_ms = started.elapsed().as_millis() as u64;
        return res;
    }
    let sub_starts: Vec<f64> = sub_cues.iter().map(|c| c.start).collect();

    let (_guard, src) = local_src(app, media).await;
    let tracks = subtitle_streams(app, &src).await;
    let mut reference: Vec<f64> = Vec::new();
    let mut method = "none";
    let order: Vec<usize> = match track {
        Some(t) => vec![t],
        None => {
            let mut v: Vec<&SubTrack> = tracks.iter().filter(|t| t.text).collect();
            v.sort_by_key(|t| t.forced);
            v.iter().map(|t| t.n).collect()
        }
    };
    for n in order {
        if tracks.get(n).is_some_and(|t| !t.text) {
            continue;
        }
        let cues = embedded_text_cues(app, &src, n).await;
        if cues.len() >= 8 {
            reference = cues.iter().map(|c| c.start).collect();
            method = "embedded";
            break;
        }
    }
    if reference.is_empty() && track.is_none() {
        // Bitmap-only (or unreadable) embedded subtitles: use the timing signature.
        if let Ok(v) = crate::subtitle_sig::inspect(app.clone(), media, None).await {
            if let Some(sig) = v.get("signature").and_then(|s| s.as_str()) {
                let st = signature_starts(sig);
                if st.len() >= 8 {
                    reference = st;
                    method = "signature";
                }
            }
        }
    }

    if !reference.is_empty() {
        reference.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        if let Some(f) = align(&reference, &sub_starts) {
            let conf = confidence(&f);
            res.method = method;
            res.confidence = conf;
            res.matched = f.matched;
            res.scale = f.scale;
            res.offset_ms = (f.offset * 1000.0).round() as i64;
            if conf >= MIN_CONFIDENCE {
                res.applied = true;
                res.vtt = transform_vtt(&original, f.scale, res.offset_ms);
                res.reason = "aligned to embedded subtitle timing".into();
            } else {
                res.reason = "low confidence; subtitle left unchanged".into();
            }
        } else {
            res.reason = "not enough timing data".into();
        }
    } else {
        // Audio fallback.
        match audio_pcm(app, &src).await {
            Ok(pcm) => {
                let speech = voice_activity(&pcm, AUDIO_RATE);
                if let Some(f) = align_audio(&speech, &sub_cues) {
                    let conf = audio_confidence(&f);
                    res.method = "audio";
                    res.confidence = conf;
                    res.matched = f.score;
                    res.scale = f.scale;
                    res.offset_ms = (f.offset * 1000.0).round() as i64;
                    if conf >= MIN_CONFIDENCE {
                        res.applied = true;
                        res.vtt = transform_vtt(&original, f.scale, res.offset_ms);
                        res.reason = "aligned to speech in the audio".into();
                    } else {
                        res.reason = "low confidence; subtitle left unchanged".into();
                    }
                } else {
                    res.method = "audio";
                    res.reason = "audio not usable for alignment".into();
                }
            }
            Err(e) => {
                res.method = "audio";
                res.reason = e;
            }
        }
    }
    if !res.applied {
        res.vtt = original;
    }
    res.cpu_ms = cpu_used_ms().saturating_sub(cpu0);
    res.elapsed_ms = started.elapsed().as_millis() as u64;
    res
}

fn result_json(r: &SyncResult, cached: bool) -> Value {
    json!({
        "applied": r.applied,
        "method": r.method,
        "confidence": (r.confidence * 1000.0).round() / 1000.0,
        "minConfidence": MIN_CONFIDENCE,
        "offsetMs": if r.applied { r.offset_ms } else { 0 },
        "scale": if r.applied { (r.scale * 1_000_000.0).round() / 1_000_000.0 } else { 1.0 },
        "matched": (r.matched * 1000.0).round() / 1000.0,
        "reason": r.reason,
        "cached": cached,
        "cpuMs": r.cpu_ms,
        "elapsedMs": r.elapsed_ms,
    })
}

async fn handle(app: Shared, q: Option<String>, want_json: bool) -> Response {
    let q = q.unwrap_or_default();
    let Some(media) = query_url(&q, &["video", "videoUrl", "mediaURL", "media"]) else {
        return (StatusCode::BAD_REQUEST, "missing video url").into_response();
    };
    let Some(sub) = query_url(&q, &["from", "sub", "subtitle"]) else {
        return (StatusCode::BAD_REQUEST, "missing from url").into_response();
    };
    let track = query_str(&q, &["track"]).and_then(|t| t.parse::<usize>().ok());
    let extra = query_str(&q, &["offset"])
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|v| v.is_finite())
        .map(|v| v.round() as i64)
        .unwrap_or(0)
        .clamp(-600_000, 600_000);
    let key = cache_key(&media, &sub, track);
    let hit = cache()
        .lock()
        .ok()
        .and_then(|c| c.map.get(&key).map(|(r, _)| r.clone()));
    let (res, cached) = match hit {
        Some(r) => (r, true),
        None => {
            let text = match fetch_subtitle(&app, &sub).await {
                Ok(t) => t,
                Err(e) => return (StatusCode::BAD_GATEWAY, e).into_response(),
            };
            let r = compute(&app, &media, &text, track).await;
            log(&format!(
                "autosync: method={} applied={} confidence={:.2} offset_ms={} scale={:.5} cpu_ms={} elapsed_ms={}",
                r.method, r.applied, r.confidence, r.offset_ms, r.scale, r.cpu_ms, r.elapsed_ms
            ));
            if let Ok(mut c) = cache().lock() {
                if c.map.len() >= CACHE_MAX {
                    if let Some(old) = c
                        .map
                        .iter()
                        .min_by_key(|(_, (_, t))| *t)
                        .map(|(k, _)| k.clone())
                    {
                        c.map.remove(&old);
                    }
                }
                c.map.insert(key, (r.clone(), Instant::now()));
            }
            (r, false)
        }
    };
    if want_json {
        let mut resp = axum::Json(result_json(&res, cached)).into_response();
        resp.headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        return resp;
    }
    let mut vtt = res.vtt.clone();
    if extra != 0 {
        vtt = crate::routes::shift_subtitles(&vtt, extra);
    }
    let mut resp = ([(header::CONTENT_TYPE, "text/vtt; charset=utf-8")], vtt).into_response();
    let h = resp.headers_mut();
    let put = |h: &mut axum::http::HeaderMap, k: &'static str, v: String| {
        if let Ok(val) = HeaderValue::from_str(&v) {
            h.insert(k, val);
        }
    };
    put(
        h,
        "x-autosync-applied",
        if res.applied { "1" } else { "0" }.into(),
    );
    put(h, "x-autosync-method", res.method.into());
    put(h, "x-autosync-confidence", format!("{:.3}", res.confidence));
    put(
        h,
        "x-autosync-offset-ms",
        (if res.applied { res.offset_ms } else { 0 }).to_string(),
    );
    put(
        h,
        "x-autosync-scale",
        format!("{:.6}", if res.applied { res.scale } else { 1.0 }),
    );
    resp
}

/// GET /subtitles/autosync.vtt
pub async fn autosync_vtt(State(app): State<Shared>, RawQuery(q): RawQuery) -> Response {
    handle(app, q, false).await
}

/// GET /subtitles/autosync.json
pub async fn autosync_json(State(app): State<Shared>, RawQuery(q): RawQuery) -> Response {
    handle(app, q, true).await
}

#[cfg(test)]
mod autosync_unit_tests {
    use crate::autosync::*;

    /// Irregular dialogue-like cue starts over dur seconds.
    fn dialogue(dur: f64, seed: u64) -> Vec<Cue> {
        let mut x = seed;
        let mut rnd = || {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((x >> 33) as f64) / ((1u64 << 31) as f64)
        };
        let mut out = Vec::new();
        let mut t = 3.0;
        while t < dur - 5.0 {
            let len = 1.2 + rnd() * 2.5;
            out.push(Cue {
                start: t,
                end: t + len,
            });
            t += len + 0.4 + rnd() * 4.0;
        }
        out
    }

    fn starts(c: &[Cue]) -> Vec<f64> {
        c.iter().map(|c| c.start).collect()
    }

    /// External subtitle whose cue at video time t is stamped (t - offset) / scale.
    fn shifted(reference: &[Cue], scale: f64, offset: f64) -> Vec<Cue> {
        reference
            .iter()
            .map(|c| Cue {
                start: (c.start - offset) / scale,
                end: (c.end - offset) / scale,
            })
            .collect()
    }

    #[test]
    fn constant_offsets_are_recovered() {
        let r = dialogue(2400.0, 7);
        for off in [2.5, -4.0, 0.0, 37.25, -95.0] {
            let s = shifted(&r, 1.0, off);
            let f = align(&starts(&r), &starts(&s)).unwrap();
            assert!(
                (f.scale - 1.0).abs() < 1e-9,
                "scale {} for {}",
                f.scale,
                off
            );
            assert!(
                (f.offset - off).abs() < 0.06,
                "offset {} want {}",
                f.offset,
                off
            );
            assert!(
                confidence(&f) >= MIN_CONFIDENCE,
                "conf {} for {}",
                confidence(&f),
                off
            );
        }
    }

    #[test]
    fn framerate_drift_is_recovered() {
        let r = dialogue(3600.0, 11);
        for scale in [25.0 / 23.976, 23.976 / 25.0, 25.0 / 24.0] {
            let s = shifted(&r, scale, 1.5);
            let f = align(&starts(&r), &starts(&s)).unwrap();
            assert!(
                (f.scale - scale).abs() < 1e-6,
                "scale {} want {}",
                f.scale,
                scale
            );
            assert!((f.offset - 1.5).abs() < 0.1, "offset {}", f.offset);
            assert!(confidence(&f) >= MIN_CONFIDENCE);
        }
    }

    #[test]
    fn partial_subtitle_still_aligns() {
        // Translation missing some lines and adding a few others.
        let r = dialogue(1800.0, 3);
        let mut s: Vec<Cue> = shifted(&r, 1.0, -2.0)
            .into_iter()
            .enumerate()
            .filter(|(i, _)| i % 5 != 0)
            .map(|(_, c)| c)
            .collect();
        s.push(Cue {
            start: 100.3,
            end: 101.0,
        });
        s.sort_by(|a, b| a.start.partial_cmp(&b.start).unwrap());
        let f = align(&starts(&r), &starts(&s)).unwrap();
        assert!((f.offset + 2.0).abs() < 0.06, "offset {}", f.offset);
        assert!(confidence(&f) >= MIN_CONFIDENCE, "conf {}", confidence(&f));
    }

    #[test]
    fn unrelated_subtitle_has_low_confidence() {
        let r = dialogue(2400.0, 5);
        let s = dialogue(2400.0, 99);
        let f = align(&starts(&r), &starts(&s)).unwrap();
        assert!(
            confidence(&f) < MIN_CONFIDENCE,
            "conf {} offset {}",
            confidence(&f),
            f.offset
        );
    }

    #[test]
    fn transform_applies_scale_and_offset() {
        let vtt = "WEBVTT\n\n1\n00:00:10.000 --> 00:00:12.000\nHi\n\n2\n00:01:00.000 --> 00:01:02.000 line:90%\nThere\n";
        let out = transform_vtt(vtt, 1.0, 2500);
        assert!(out.contains("00:00:12.500 --> 00:00:14.500"), "{}", out);
        assert!(
            out.contains("00:01:02.500 --> 00:01:04.500 line:90%"),
            "{}",
            out
        );
        let out = transform_vtt(vtt, 25.0 / 23.976, 0);
        assert!(out.contains("00:00:10.427 --> 00:00:12.513"), "{}", out);
        let out = transform_vtt(vtt, 1.0, -11000);
        assert!(out.contains("00:00:00.000 --> 00:00:01.000"), "{}", out);
        assert!(out.contains("00:00:49.000 --> 00:00:51.000"), "{}", out);
    }

    #[test]
    fn parses_srt_vtt_and_ass() {
        let s =
            "1\r\n00:00:01,000 --> 00:00:02,000\r\na\r\n\r\nWEBVTT\n\n00:03.000 --> 00:04.000\n";
        let c = parse_cues(s);
        assert_eq!(c.len(), 2);
        assert_eq!(c[1].start, 3.0);
    }

    #[test]
    fn audio_alignment_recovers_offset_and_drift() {
        let r = dialogue(1200.0, 21);
        let len = 1200 * 100;
        let mut speech = vec![false; len];
        for c in &r {
            for x in speech
                .iter_mut()
                .take(((c.end * 100.0) as usize).min(len))
                .skip((c.start * 100.0) as usize)
            {
                *x = true;
            }
        }
        for (scale, off) in [(1.0, 3.0), (1.0, -6.5), (25.0 / 23.976, 0.8)] {
            let s = shifted(&r, scale, off);
            let f = align_audio(&speech, &s).unwrap();
            assert!((f.scale - scale).abs() < 1e-6, "scale {}", f.scale);
            assert!(
                (f.offset - off).abs() < 0.08,
                "offset {} want {}",
                f.offset,
                off
            );
            assert!(
                audio_confidence(&f) >= MIN_CONFIDENCE,
                "conf {}",
                audio_confidence(&f)
            );
        }
        let other = dialogue(1200.0, 77);
        let f = align_audio(&speech, &other).unwrap();
        assert!(
            audio_confidence(&f) < MIN_CONFIDENCE,
            "conf {}",
            audio_confidence(&f)
        );
    }
}
