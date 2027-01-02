//! Minimal pure-Rust ISO 9660 reader over `Read + Seek`.

use super::detect::{read_at, ByteRange, DiscFs, FsEntry, SECTOR_SIZE};
use std::io::{self, Read, Seek};

#[derive(Clone, Debug)]
struct IsoRecord {
    name: String,
    is_dir: bool,
    extents: Vec<ByteRange>,
    total_size: u64,
}

pub struct Iso9660Fs<R> {
    reader: R,
    root_lba: u32,
    root_size: u32,
}

impl<R: Read + Seek> Iso9660Fs<R> {
    pub fn open(mut reader: R) -> io::Result<Self> {
        let mut pvd = [0u8; 2048];
        let got = read_at(&mut reader, 16 * SECTOR_SIZE, &mut pvd)?;
        if got < 190 || pvd[0] != 1 || &pvd[1..6] != b"CD001" {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "not a valid ISO 9660 Primary Volume Descriptor",
            ));
        }
        let root_lba = u32::from_le_bytes([pvd[158], pvd[159], pvd[160], pvd[161]]);
        let root_size = u32::from_le_bytes([pvd[166], pvd[167], pvd[168], pvd[169]]);
        Ok(Self {
            reader,
            root_lba,
            root_size,
        })
    }

    fn read_dir_records(&mut self, lba: u32, size: u32) -> io::Result<Vec<IsoRecord>> {
        let cap = (size as usize).min(4 * 1024 * 1024);
        let mut data = vec![0u8; cap];
        let got = read_at(&mut self.reader, lba as u64 * SECTOR_SIZE, &mut data)?;
        data.truncate(got);

        let mut records: Vec<IsoRecord> = Vec::new();
        let mut off = 0usize;
        while off < data.len() {
            let rec_len = data[off] as usize;
            if rec_len == 0 {
                let next_sector = ((off / 2048) + 1) * 2048;
                if next_sector <= off {
                    break;
                }
                off = next_sector;
                continue;
            }
            if off + rec_len > data.len() || rec_len < 34 {
                break;
            }
            let rec = &data[off..off + rec_len];
            let ext_lba = u32::from_le_bytes([rec[2], rec[3], rec[4], rec[5]]) as u64;
            let ext_size = u32::from_le_bytes([rec[10], rec[11], rec[12], rec[13]]) as u64;
            let flags = rec[25];
            let is_dir = (flags & 0x02) != 0;
            let name_len = rec[32] as usize;
            if 33 + name_len <= rec.len() {
                let raw = &rec[33..33 + name_len];
                // Skip "." (0x00) and ".." (0x01) entries.
                if !(name_len == 1 && (raw[0] == 0x00 || raw[0] == 0x01)) {
                    let s: String = raw.iter().map(|&b| b as char).collect();
                    let clean = s.split(';').next().unwrap_or(&s).trim_end_matches('.');
                    let name = clean.to_string();
                    let range = ByteRange {
                        offset: ext_lba * SECTOR_SIZE,
                        len: ext_size,
                    };
                    // Multi-extent files appear as consecutive records with identical name.
                    if let Some(prev) = records.last_mut() {
                        if !is_dir && !prev.is_dir && prev.name.eq_ignore_ascii_case(&name) {
                            prev.extents.push(range);
                            prev.total_size = prev.total_size.saturating_add(ext_size);
                            off += rec_len;
                            continue;
                        }
                    }
                    records.push(IsoRecord {
                        name,
                        is_dir,
                        extents: vec![range],
                        total_size: ext_size,
                    });
                }
            }
            off += rec_len;
        }
        Ok(records)
    }

    fn lookup(&mut self, path: &str) -> io::Result<IsoRecord> {
        let comps: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        if comps.is_empty() {
            return Ok(IsoRecord {
                name: String::new(),
                is_dir: true,
                extents: vec![ByteRange {
                    offset: self.root_lba as u64 * SECTOR_SIZE,
                    len: self.root_size as u64,
                }],
                total_size: self.root_size as u64,
            });
        }
        let mut cur_lba = self.root_lba;
        let mut cur_size = self.root_size;
        for (i, comp) in comps.iter().enumerate() {
            let entries = self.read_dir_records(cur_lba, cur_size)?;
            let found = entries
                .into_iter()
                .find(|e| e.name.eq_ignore_ascii_case(comp))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("ISO 9660 path not found: {path}"),
                    )
                })?;
            if i + 1 == comps.len() {
                return Ok(found);
            }
            if !found.is_dir {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("not a directory in ISO 9660: {comp}"),
                ));
            }
            let first = found.extents.first().copied().ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "empty directory extent")
            })?;
            cur_lba = (first.offset / SECTOR_SIZE) as u32;
            cur_size = first.len as u32;
        }
        unreachable!()
    }
}

impl<R: Read + Seek> DiscFs for Iso9660Fs<R> {
    fn list_dir(&mut self, path: &str) -> io::Result<Vec<FsEntry>> {
        let rec = self.lookup(path)?;
        if !rec.is_dir {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("not a directory: {path}"),
            ));
        }
        let first = rec
            .extents
            .first()
            .copied()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "empty dir"))?;
        let entries =
            self.read_dir_records((first.offset / SECTOR_SIZE) as u32, first.len as u32)?;
        Ok(entries
            .into_iter()
            .map(|e| FsEntry {
                name: e.name,
                is_dir: e.is_dir,
                size: e.total_size,
            })
            .collect())
    }

    fn read_file(&mut self, path: &str, max_bytes: usize) -> io::Result<Vec<u8>> {
        let rec = self.lookup(path)?;
        let want = (rec.total_size as usize).min(max_bytes);
        let mut out = Vec::with_capacity(want);
        for ext in rec.extents {
            if out.len() >= want {
                break;
            }
            let need = (want - out.len()).min(ext.len as usize);
            let mut chunk = vec![0u8; need];
            let got = read_at(&mut self.reader, ext.offset, &mut chunk)?;
            out.extend_from_slice(&chunk[..got]);
        }
        Ok(out)
    }

    fn file_extents(&mut self, path: &str) -> io::Result<Vec<ByteRange>> {
        let rec = self.lookup(path)?;
        Ok(rec.extents)
    }
}
