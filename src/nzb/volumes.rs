//! Discovery of archive volumes whose NZB file names are obfuscated, and
//! PAR2 FileDesc parsing used as a fallback for naming them.

use super::nntp::fetch_segment_with_opts;
use super::nntp::Priority;
use super::{NntpServerCfg, NzbFile};
use crate::Shared;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

/// yEnc `name=` headers seen while fetching first articles, keyed by message id.
/// Memory only; used to recover real volume names of obfuscated posts.
fn yenc_names() -> &'static Mutex<HashMap<String, String>> {
    static M: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();
    M.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(super) fn remember_yenc_name(message_id: &str, name: &str) {
    let mut m = yenc_names().lock().unwrap_or_else(|e| e.into_inner());
    if m.len() > 20_000 {
        m.clear();
    }
    m.insert(message_id.to_string(), name.to_string());
}

pub(super) fn yenc_name(message_id: &str) -> Option<String> {
    yenc_names()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(message_id)
        .cloned()
}

/// First decoded article of a file plus its yEnc name when known.
pub(super) struct Head {
    pub data: Vec<u8>,
    pub yenc_name: Option<String>,
}

pub(super) async fn fetch_head(
    app: &Shared,
    servers: &[NntpServerCfg],
    file: &NzbFile,
    affinity: Option<&Arc<std::sync::atomic::AtomicUsize>>,
) -> Result<Head, String> {
    let Some(seg) = file.segments.first() else {
        return Err("nzb file has no segments".into());
    };
    let cached = fetch_segment_with_opts(
        app,
        servers,
        &seg.message_id,
        Priority::Demand,
        (seg.bytes > 0).then_some(seg.bytes),
        affinity.cloned(),
        None,
    )
    .await?;
    let mut name = yenc_name(&seg.message_id);
    if name.is_none() {
        // Served from the disk cache, which does not store the yEnc name:
        // read the article once more to learn it.
        for srv in servers {
            if let Ok(raw) = app
                .nzb
                .pool
                .fetch_body_with_opts(srv, &seg.message_id, Priority::Demand, None, None)
                .await
            {
                if let Ok(part) = super::parser::decode_yenc_part(&raw) {
                    if let Some(n) = part.name {
                        remember_yenc_name(&seg.message_id, &n);
                        name = Some(n);
                    }
                }
                break;
            }
        }
    }
    Ok(Head {
        data: cached.data.to_vec(),
        yenc_name: name,
    })
}

#[derive(Clone, Debug)]
pub(super) struct Par2FileDesc {
    pub name: String,
    pub md5_16k: [u8; 16],
}

/// Parse PAR2 FileDesc packets from a decoded PAR2 file.
pub(super) fn parse_par2_file_descs(buf: &[u8]) -> Vec<Par2FileDesc> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos + 64 <= buf.len() {
        if &buf[pos..pos + 8] != b"PAR2\0PKT" {
            pos += 1;
            continue;
        }
        let len = u64::from_le_bytes(buf[pos + 8..pos + 16].try_into().unwrap()) as usize;
        if len < 64 || pos + len > buf.len() {
            break;
        }
        let ptype = &buf[pos + 48..pos + 64];
        if ptype == b"PAR 2.0\0FileDesc" && len >= 64 + 56 {
            let body = &buf[pos + 64..pos + len];
            let mut md5_16k = [0u8; 16];
            md5_16k.copy_from_slice(&body[32..48]);
            let name = String::from_utf8_lossy(&body[56..])
                .trim_end_matches('\0')
                .to_string();
            out.push(Par2FileDesc { name, md5_16k });
        }
        pos += len;
    }
    out
}

/// Minimal MD5 (RFC 1321), used only to match PAR2 FileDesc 16 KiB hashes.
pub(super) fn md5(input: &[u8]) -> [u8; 16] {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];
    let mut msg = input.to_vec();
    let bit_len = (input.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());
    let mut h: [u32; 4] = [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476];
    for chunk in msg.as_chunks::<64>().0 {
        let mut m = [0u32; 16];
        for (i, w) in m.iter_mut().enumerate() {
            *w = u32::from_le_bytes(chunk[i * 4..i * 4 + 4].try_into().unwrap());
        }
        let (mut a, mut b, mut c, mut d) = (h[0], h[1], h[2], h[3]);
        for i in 0..64 {
            let (f, g) = match i / 16 {
                0 => ((b & c) | (!b & d), i),
                1 => ((d & b) | (!d & c), (5 * i + 1) % 16),
                2 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | !d), (7 * i) % 16),
            };
            let tmp = d;
            d = c;
            c = b;
            b = b.wrapping_add(
                a.wrapping_add(f)
                    .wrapping_add(K[i])
                    .wrapping_add(m[g])
                    .rotate_left(S[i]),
            );
            a = tmp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
    }
    let mut out = [0u8; 16];
    for (i, v) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&v.to_le_bytes());
    }
    out
}

pub(super) fn md5_16k(data: &[u8]) -> [u8; 16] {
    md5(&data[..data.len().min(16 * 1024)])
}

pub(super) fn is_par2(data: &[u8]) -> bool {
    data.starts_with(b"PAR2\0PKT")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum HeadKind {
    Rar,
    SevenZ,
    Zip,
    Par2,
    Other,
}

pub(super) fn head_kind(data: &[u8]) -> HeadKind {
    if data.starts_with(b"Rar!\x1a\x07") {
        HeadKind::Rar
    } else if data.starts_with(&[0x37, 0x7a, 0xbc, 0xaf, 0x27, 0x1c]) {
        HeadKind::SevenZ
    } else if data.starts_with(b"PK\x03\x04") {
        HeadKind::Zip
    } else if is_par2(data) {
        HeadKind::Par2
    } else {
        HeadKind::Other
    }
}

/// Result of looking at the first articles of an NZB's files.
pub(super) struct Discovery {
    /// RAR volumes in playback order (only when the set could be ordered).
    pub rar: Vec<NzbFile>,
    /// 7z volumes in order (joined byte-wise), first volume first.
    pub sevenz: Vec<NzbFile>,
    pub zip: Vec<NzbFile>,
    /// Set when RAR volumes were found but could not be ordered.
    pub rar_unordered: Option<String>,
}

struct Cand {
    file: NzbFile,
    head: Vec<u8>,
    name: Option<String>,
}

/// Inspect files whose names do not identify them. Reads one article per file.
pub(super) async fn discover(
    app: &Shared,
    servers: &[NntpServerCfg],
    files: &[NzbFile],
    affinity: Option<&Arc<std::sync::atomic::AtomicUsize>>,
) -> Discovery {
    use futures_util::future::FutureExt;
    let mut reads = Vec::new();
    for f in files.iter().take(400) {
        let f = f.clone();
        reads.push(
            async move {
                let h = fetch_head(app, servers, &f, affinity).await.ok();
                (f, h)
            }
            .boxed(),
        );
    }
    let results = futures_util::future::join_all(reads).await;
    let mut rars = Vec::new();
    let mut sevenz = Vec::new();
    let mut zip = Vec::new();
    let mut par2: Vec<NzbFile> = Vec::new();
    for (f, h) in results {
        let Some(h) = h else { continue };
        match head_kind(&h.data) {
            HeadKind::Rar => rars.push(Cand {
                file: f,
                head: h.data,
                name: h.yenc_name,
            }),
            HeadKind::SevenZ => sevenz.push(Cand {
                file: f,
                head: h.data,
                name: h.yenc_name,
            }),
            HeadKind::Zip => zip.push(Cand {
                file: f,
                head: h.data,
                name: h.yenc_name,
            }),
            HeadKind::Par2 => par2.push(f),
            HeadKind::Other => {}
        }
    }

    let mut out = Discovery {
        rar: Vec::new(),
        sevenz: Vec::new(),
        zip: zip.into_iter().map(|c| c.file).collect(),
        rar_unordered: None,
    };

    // 7z: multi-volume parts are raw splits; only .001 starts with the signature,
    // so later parts are found by their yEnc names (.7z.NNN) or numbered names.
    if !sevenz.is_empty() {
        let mut vols: Vec<(u64, NzbFile)> = sevenz
            .into_iter()
            .map(|c| (sevenz_part_no(c.name.as_deref()).unwrap_or(1), c.file))
            .collect();
        // Later parts do not carry the signature; match them by yEnc name.
        for f in files {
            if vols.iter().any(|(_, v)| v.name == f.name) {
                continue;
            }
            if let Some(seg) = f.segments.first() {
                if let Some(n) = yenc_name(&seg.message_id) {
                    if let Some(p) = sevenz_part_no(Some(&n)) {
                        if p > 1 {
                            vols.push((p, f.clone()));
                        }
                    }
                }
            }
        }
        vols.sort_by_key(|(p, _)| *p);
        out.sevenz = vols.into_iter().map(|(_, f)| f).collect();
    }

    if rars.is_empty() {
        return out;
    }
    if rars.len() == 1 {
        out.rar = vec![rars.remove(0).file];
        return out;
    }

    // 1) yEnc names that are real RAR volume names.
    let named_by_yenc = rars.iter().all(|c| {
        c.name
            .as_deref()
            .and_then(super::parser::rar_set_key)
            .is_some()
    });
    if named_by_yenc {
        let mut v: Vec<(String, NzbFile)> = rars
            .into_iter()
            .map(|c| (c.name.unwrap_or_default(), c.file))
            .collect();
        v.sort_by_key(|(n, _)| super::parser::rar_volume_sort_key(n));
        out.rar = v.into_iter().map(|(_, f)| f).collect();
        return out;
    }

    // 2) RAR5 volume numbers from the main header.
    let infos: Vec<_> = rars
        .iter()
        .map(|c| super::rar::parse_volume(&c.head).ok())
        .collect();
    let all_rar5 = infos.iter().all(|i| {
        i.as_ref()
            .is_some_and(|h| h.format == super::rar::RarFormat::Rar5)
    });
    if all_rar5 {
        let mut v: Vec<(u64, NzbFile)> = Vec::new();
        for (c, i) in rars.iter().zip(infos.iter()) {
            let info = i.as_ref().unwrap().info;
            v.push((info.number.unwrap_or(0), c.file.clone()));
        }
        v.sort_by_key(|(n, _)| *n);
        let contiguous = v.iter().enumerate().all(|(i, (n, _))| *n == i as u64);
        if contiguous {
            out.rar = v.into_iter().map(|(_, f)| f).collect();
            return out;
        }
        out.rar_unordered = Some("incomplete RAR set: volume numbers are not contiguous".into());
        return out;
    }

    // 3) RAR4: order by the real names recorded in PAR2 FileDesc packets.
    let mut descs = Vec::new();
    for p in par2.iter().take(4) {
        if let Ok(h) = fetch_head(app, servers, p, affinity).await {
            descs.extend(parse_par2_file_descs(&h.data));
        }
        // PAR2 index files can be larger than one article; read more if needed.
        if descs.is_empty() {
            if let Ok(meta) = super::stream::probe_file(app, servers, p, affinity).await {
                if let Ok(buf) =
                    super::stream::read_bytes_at(app, servers, p, &meta, 0, 512 * 1024, affinity)
                        .await
                {
                    descs.extend(parse_par2_file_descs(&buf));
                }
            }
        }
    }
    if !descs.is_empty() {
        let mut v: Vec<(String, NzbFile)> = Vec::new();
        let mut ok = true;
        for c in &rars {
            let h = md5_16k(&c.head);
            match descs.iter().find(|d| d.md5_16k == h) {
                Some(d) if super::parser::rar_set_key(&d.name).is_some() => {
                    v.push((d.name.clone(), c.file.clone()))
                }
                _ => {
                    ok = false;
                    break;
                }
            }
        }
        if ok {
            v.sort_by_key(|(n, _)| super::parser::rar_volume_sort_key(n));
            out.rar = v.into_iter().map(|(_, f)| f).collect();
            return out;
        }
    }
    // RAR4 headers carry no volume number, so without names the order is unknown.
    out.rar_unordered = Some(
        "obfuscated RAR4 set: volume order cannot be determined from headers, yenc names or PAR2"
            .into(),
    );
    out
}

fn sevenz_part_no(name: Option<&str>) -> Option<u64> {
    let n = name?.to_ascii_lowercase();
    let idx = n.rfind(".7z.")?;
    n[idx + 4..].parse().ok()
}
