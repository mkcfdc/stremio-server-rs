use super::is_media_name;
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use tokio::process::Command;

fn default_media_regex() -> &'static regex::Regex {
    static RE: OnceLock<regex::Regex> = OnceLock::new();
    RE.get_or_init(|| {
        regex::Regex::new(r"(?i)\.mkv$|\.mp4$|\.avi$|\.ts$").expect("static media regex")
    })
}

#[derive(Clone)]
pub(super) struct CompatSelect {
    file_idx: Option<usize>,
    patterns: Vec<regex::Regex>,
    has_filter: bool,
    default_video: bool,
}

impl CompatSelect {
    pub(super) fn new(o: &Value, _archive_type: &str) -> Result<Self, String> {
        let mut patterns = Vec::new();
        let filters: Vec<String> = match o.get("fileMustInclude") {
            Some(Value::Array(a)) => a
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect(),
            Some(Value::String(s)) if !s.is_empty() => vec![s.clone()],
            _ => Vec::new(),
        };
        let has_filter = !filters.is_empty();
        for f in filters {
            let mut pat = f.clone();
            let mut flags = String::new();
            if f.len() >= 2 && f.starts_with('/') {
                if let Some(end) = f.rfind('/') {
                    if end > 0 {
                        pat = f[1..end].to_string();
                        flags = f[end + 1..].to_string();
                    }
                }
            }
            let re = regex::RegexBuilder::new(&pat)
                .case_insensitive(flags.contains('i'))
                .multi_line(flags.contains('m'))
                .dot_matches_new_line(flags.contains('s'))
                .size_limit(1024 * 1024)
                .build()
                .or_else(|e| {
                    if pat != f {
                        regex::Regex::new(&regex::escape(&f)).map_err(|e| e.to_string())
                    } else {
                        Err(e.to_string())
                    }
                })
                .map_err(|_| "invalid fileMustInclude pattern".to_string())?;
            patterns.push(re);
        }
        let idx = o.get("fileIdx").and_then(|v| {
            v.as_u64()
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        });
        let default_video = !has_filter && o.get("fileIdx").is_none();
        if default_video {
            patterns.push(default_media_regex().clone());
        }
        Ok(Self {
            file_idx: idx.map(|i| i as usize),
            patterns,
            has_filter: has_filter || default_video,
            default_video,
        })
    }

    pub(super) fn pick(&self, entries: &[(String, u64)]) -> Option<usize> {
        if self.default_video {
            // Largest non-sample video among the default media matches.
            let matches = |n: &str| self.patterns.iter().any(|p| p.is_match(n));
            let is_sample = |n: &str| crate::nzb::has_sample_token_pub(n);
            // Same order as before (first media match), but skip sample clips
            // when a non-sample match exists.
            entries
                .iter()
                .position(|(n, _)| matches(n) && !is_sample(n))
                .or_else(|| entries.iter().position(|(n, _)| matches(n)))
        } else if self.has_filter {
            entries
                .iter()
                .position(|(n, _)| self.patterns.iter().any(|p| p.is_match(n)))
        } else if let Some(i) = self.file_idx {
            (i < entries.len()).then_some(i)
        } else {
            (!entries.is_empty()).then_some(0)
        }
    }
}

fn pick_selected(
    entries: &[(String, u64)],
    file_idx: Option<usize>,
    must_include: Option<&str>,
    compat: Option<&CompatSelect>,
) -> Option<usize> {
    match compat {
        Some(c) => c.pick(entries),
        None => pick_entry(entries, file_idx, must_include),
    }
}

fn pick_entry(
    entries: &[(String, u64)],
    file_idx: Option<usize>,
    must_include: Option<&str>,
) -> Option<usize> {
    if entries.is_empty() {
        return None;
    }
    if let Some(idx) = file_idx {
        if idx < entries.len() {
            return Some(idx);
        }
    }
    if let Some(needle) = must_include {
        let low = needle.to_ascii_lowercase();
        if let Some(pos) = entries
            .iter()
            .position(|(n, _)| n.to_ascii_lowercase().contains(&low))
        {
            return Some(pos);
        }
    }
    // Prefer largest non-sample media file, else largest non-sample file
    let sample = |n: &str| crate::nzb::has_sample_token_pub(n);
    if let Some((pos, _)) = entries
        .iter()
        .enumerate()
        .filter(|(_, (n, _))| is_media_name(n) && !sample(n))
        .max_by_key(|(_, (_, sz))| *sz)
    {
        return Some(pos);
    }
    entries
        .iter()
        .enumerate()
        .filter(|(_, (n, _))| !sample(n))
        .max_by_key(|(_, (_, sz))| *sz)
        .or_else(|| entries.iter().enumerate().max_by_key(|(_, (_, sz))| *sz))
        .map(|(i, _)| i)
}

pub(super) fn extract_zip_sync(
    src: &Path,
    dst: &Path,
    file_idx: Option<usize>,
    must_include: Option<&str>,
    compat: Option<&CompatSelect>,
) -> Result<String, String> {
    let f = std::fs::File::open(src).map_err(|e| e.to_string())?;
    let mut za = zip::ZipArchive::new(f).map_err(|e| e.to_string())?;
    let mut entries = Vec::new();
    let mut index_map = Vec::new();
    for i in 0..za.len() {
        if let Ok(entry) = za.by_index(i) {
            if !entry.is_dir() {
                entries.push((entry.name().to_string(), entry.size()));
                index_map.push(i);
            }
        }
    }
    let chosen =
        pick_selected(&entries, file_idx, must_include, compat).ok_or("no files in zip")?;
    let mut inner = za.by_index(index_map[chosen]).map_err(|e| e.to_string())?;
    let name = inner.name().to_string();
    let mut out = std::fs::File::create(dst).map_err(|e| e.to_string())?;
    std::io::copy(&mut inner, &mut out).map_err(|e| e.to_string())?;
    Ok(name)
}

pub(super) fn extract_tar_sync(
    src: &Path,
    dst: &Path,
    gzip: bool,
    file_idx: Option<usize>,
    must_include: Option<&str>,
    compat: Option<&CompatSelect>,
) -> Result<String, String> {
    let list_entries = || -> Result<Vec<(String, u64)>, String> {
        let f = std::fs::File::open(src).map_err(|e| e.to_string())?;
        let mut out = Vec::new();
        if gzip {
            let dec = flate2::read::GzDecoder::new(f);
            let mut ar = tar::Archive::new(dec);
            for e in ar.entries().map_err(|e| e.to_string())? {
                let e = e.map_err(|e| e.to_string())?;
                if e.header().entry_type().is_file() {
                    let p = e
                        .path()
                        .map_err(|e| e.to_string())?
                        .to_string_lossy()
                        .into_owned();
                    out.push((p, e.size()));
                }
            }
        } else {
            let mut ar = tar::Archive::new(f);
            for e in ar.entries().map_err(|e| e.to_string())? {
                let e = e.map_err(|e| e.to_string())?;
                if e.header().entry_type().is_file() {
                    let p = e
                        .path()
                        .map_err(|e| e.to_string())?
                        .to_string_lossy()
                        .into_owned();
                    out.push((p, e.size()));
                }
            }
        }
        Ok(out)
    };
    let entries = list_entries()?;
    let chosen =
        pick_selected(&entries, file_idx, must_include, compat).ok_or("no files in tar")?;
    let target_name = entries[chosen].0.clone();

    let f = std::fs::File::open(src).map_err(|e| e.to_string())?;
    if gzip {
        let dec = flate2::read::GzDecoder::new(f);
        let mut ar = tar::Archive::new(dec);
        for e in ar.entries().map_err(|e| e.to_string())? {
            let mut e = e.map_err(|e| e.to_string())?;
            if e.header().entry_type().is_file() {
                let p = e
                    .path()
                    .map_err(|e| e.to_string())?
                    .to_string_lossy()
                    .into_owned();
                if p == target_name {
                    let mut out = std::fs::File::create(dst).map_err(|e| e.to_string())?;
                    std::io::copy(&mut e, &mut out).map_err(|e| e.to_string())?;
                    return Ok(target_name);
                }
            }
        }
    } else {
        let mut ar = tar::Archive::new(f);
        for e in ar.entries().map_err(|e| e.to_string())? {
            let mut e = e.map_err(|e| e.to_string())?;
            if e.header().entry_type().is_file() {
                let p = e
                    .path()
                    .map_err(|e| e.to_string())?
                    .to_string_lossy()
                    .into_owned();
                if p == target_name {
                    let mut out = std::fs::File::create(dst).map_err(|e| e.to_string())?;
                    std::io::copy(&mut e, &mut out).map_err(|e| e.to_string())?;
                    return Ok(target_name);
                }
            }
        }
    }
    Err("entry not found".into())
}

pub(super) async fn extract_7z_or_rar(
    src: &Path,
    work_dir: &Path,
    file_idx: Option<usize>,
    must_include: Option<&str>,
    compat: Option<&CompatSelect>,
) -> Result<(PathBuf, String), String> {
    let extract_dir = work_dir.join("extracted");
    let _ = tokio::fs::create_dir_all(&extract_dir).await;
    // Try 7zz (Debian 12 7zip package), then 7z, then unrar
    let mut ok = false;
    for bin in ["7zz", "7z"] {
        let st = Command::new(bin)
            .args(["x", "-y", &format!("-o{}", extract_dir.display())])
            .arg(src)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .await;
        if st.map(|s| s.success()).unwrap_or(false) {
            ok = true;
            break;
        }
    }
    if !ok {
        let status2 = Command::new("unrar")
            .args(["x", "-o+", "-y"])
            .arg(src)
            .arg(&extract_dir)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .await
            .map_err(|e| format!("7z/unrar unavailable: {}", e))?;
        if !status2.success() {
            return Err("archive extraction failed".into());
        }
    }
    // Walk extracted files
    let mut found: Vec<(PathBuf, String, u64)> = Vec::new();
    let mut stack = vec![extract_dir.clone()];
    while let Some(dir) = stack.pop() {
        if let Ok(mut rd) = tokio::fs::read_dir(&dir).await {
            while let Ok(Some(ent)) = rd.next_entry().await {
                let p = ent.path();
                if let Ok(meta) = ent.metadata().await {
                    if meta.is_dir() {
                        stack.push(p);
                    } else if meta.is_file() {
                        let rel = p
                            .strip_prefix(&extract_dir)
                            .unwrap_or(&p)
                            .to_string_lossy()
                            .into_owned();
                        found.push((p, rel, meta.len()));
                    }
                }
            }
        }
    }
    found.sort_by(|a, b| a.1.cmp(&b.1));
    let entries: Vec<(String, u64)> = found.iter().map(|(_, n, s)| (n.clone(), *s)).collect();
    let chosen =
        pick_selected(&entries, file_idx, must_include, compat).ok_or("no files in archive")?;
    Ok((found[chosen].0.clone(), found[chosen].1.clone()))
}
