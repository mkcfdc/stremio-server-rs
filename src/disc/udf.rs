//! Pure-Rust UDF 1.02–2.60 reader over `Read + Seek`.
//! Supports Type 1 physical partitions, Type 2 UDF 2.50/2.60 Metadata Partitions,
//! ShortAD / LongAD / ExtAD / inline data, and Allocation Extent Descriptor (tag 258) chains.

use super::detect::{coalesce_ranges, read_at, ByteRange, DiscFs, FsEntry, SECTOR_SIZE};
use std::collections::HashMap;
use std::io::{self, Read, Seek, SeekFrom};

const TAG_AVDP: u16 = 2;
const TAG_PD: u16 = 5;
const TAG_LVD: u16 = 6;
const TAG_TERMINATING: u16 = 8;
const TAG_FSD: u16 = 256;
const TAG_FID: u16 = 257;
const TAG_AED: u16 = 258;
const TAG_FE: u16 = 261;
const TAG_EFE: u16 = 266;

#[derive(Clone, Copy, Debug)]
struct LongAd {
    len: u32,
    extent_type: u8,
    lba: u32,
    part_ref: u16,
}

#[derive(Clone, Debug)]
enum PartitionMap {
    Physical {
        part_num: u16,
    },
    Metadata {
        part_num: u16,
        metadata_file_lba: u32,
        /// Physical extents of the metadata file, populated lazily/at mount.
        meta_extents: Vec<ByteRange>,
    },
}

#[derive(Clone, Debug)]
struct ParsedFe {
    file_type: u8,
    ad_flags: u8,
    info_len: u64,
    alloc_desc: Vec<u8>,
}

pub struct UdfFs<R> {
    reader: R,
    block_size: u64,
    /// Partition number -> starting physical sector (in `block_size` units).
    partitions: HashMap<u16, u64>,
    part_maps: Vec<PartitionMap>,
    root_icb: LongAd,
}

fn tag_id(buf: &[u8]) -> Option<u16> {
    if buf.len() < 16 {
        return None;
    }
    let sum: u8 = buf[..16]
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != 4)
        .fold(0u8, |acc, (_, &b)| acc.wrapping_add(b));
    if sum != buf[4] {
        return None;
    }
    Some(u16::from_le_bytes([buf[0], buf[1]]))
}

fn parse_long_ad(b: &[u8]) -> LongAd {
    let raw_len = u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
    LongAd {
        len: raw_len & 0x3FFF_FFFF,
        extent_type: (raw_len >> 30) as u8,
        lba: u32::from_le_bytes([b[4], b[5], b[6], b[7]]),
        part_ref: u16::from_le_bytes([b[8], b[9]]),
    }
}

fn decode_osta_cs0(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return String::new();
    }
    match bytes[0] {
        8 => bytes[1..].iter().map(|&b| b as char).collect(),
        16 => {
            let mut u16s = Vec::with_capacity((bytes.len() - 1) / 2);
            let mut i = 1;
            while i + 1 < bytes.len() {
                u16s.push(u16::from_be_bytes([bytes[i], bytes[i + 1]]));
                i += 2;
            }
            String::from_utf16_lossy(&u16s)
        }
        _ => String::from_utf8_lossy(bytes).into_owned(),
    }
}

fn parse_fe(buf: &[u8]) -> io::Result<ParsedFe> {
    let tid = tag_id(buf).ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidData, "invalid UDF FE descriptor tag")
    })?;
    if tid != TAG_FE && tid != TAG_EFE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("expected FE/EFE tag (261/266), got {tid}"),
        ));
    }
    if buf.len() < 176 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated FE"));
    }
    // ICB Tag starts at offset 16: file_type at 16+11=27, flags at 16+18=34..36.
    let file_type = buf[27];
    let icb_flags = u16::from_le_bytes([buf[34], buf[35]]);
    let ad_flags = (icb_flags & 0x07) as u8;
    let info_len = u64::from_le_bytes([
        buf[56], buf[57], buf[58], buf[59], buf[60], buf[61], buf[62], buf[63],
    ]);
    let (ea_off, ad_len_off, base_hdr) = if tid == TAG_FE {
        (168usize, 172usize, 176usize)
    } else {
        (208usize, 212usize, 216usize)
    };
    if buf.len() < base_hdr {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated EFE"));
    }
    let ea_len = u32::from_le_bytes([
        buf[ea_off],
        buf[ea_off + 1],
        buf[ea_off + 2],
        buf[ea_off + 3],
    ]) as usize;
    let ad_len = u32::from_le_bytes([
        buf[ad_len_off],
        buf[ad_len_off + 1],
        buf[ad_len_off + 2],
        buf[ad_len_off + 3],
    ]) as usize;
    let ad_start = base_hdr.saturating_add(ea_len);
    let ad_end = ad_start.saturating_add(ad_len).min(buf.len());
    if ad_start > buf.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "FE allocation descriptors out of bounds",
        ));
    }
    Ok(ParsedFe {
        file_type,
        ad_flags,
        info_len,
        alloc_desc: buf[ad_start..ad_end].to_vec(),
    })
}

impl<R: Read + Seek> UdfFs<R> {
    pub fn open(mut reader: R) -> io::Result<Self> {
        let total_bytes = reader.seek(SeekFrom::End(0)).unwrap_or(0);
        let total_sectors = total_bytes / SECTOR_SIZE;

        // 1. Locate Anchor Volume Descriptor Pointer (tag 2) at sector 256, N-256, or N-1.
        let mut avdp_candidates = vec![256u64];
        if total_sectors > 256 {
            avdp_candidates.push(total_sectors - 256);
            avdp_candidates.push(total_sectors - 1);
        }
        let mut avdp = [0u8; 2048];
        let mut found_avdp = false;
        for sec in avdp_candidates {
            if read_at(&mut reader, sec * SECTOR_SIZE, &mut avdp)? >= 512
                && tag_id(&avdp) == Some(TAG_AVDP)
            {
                found_avdp = true;
                break;
            }
        }
        if !found_avdp {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "UDF Anchor Volume Descriptor Pointer not found",
            ));
        }

        // Main Volume Descriptor Sequence Extent: length at 16..20, location at 20..24.
        let vds_len = u32::from_le_bytes([avdp[16], avdp[17], avdp[18], avdp[19]]) as u64;
        let vds_loc = u32::from_le_bytes([avdp[20], avdp[21], avdp[22], avdp[23]]) as u64;
        let vds_sectors = (vds_len / SECTOR_SIZE).clamp(1, 64);

        let mut partitions: HashMap<u16, u64> = HashMap::new();
        let mut block_size: u64 = SECTOR_SIZE;
        let mut fsd_loc: Option<LongAd> = None;
        let mut part_maps: Vec<PartitionMap> = Vec::new();

        let mut sec_buf = [0u8; 2048];
        for i in 0..vds_sectors {
            let got = read_at(&mut reader, (vds_loc + i) * SECTOR_SIZE, &mut sec_buf)?;
            if got < 16 {
                break;
            }
            match tag_id(&sec_buf) {
                Some(TAG_TERMINATING) => break,
                Some(TAG_PD) => {
                    let part_num = u16::from_le_bytes([sec_buf[22], sec_buf[23]]);
                    let part_start = u32::from_le_bytes([
                        sec_buf[188],
                        sec_buf[189],
                        sec_buf[190],
                        sec_buf[191],
                    ]) as u64;
                    partitions.insert(part_num, part_start);
                }
                Some(TAG_LVD) => {
                    let bs = u32::from_le_bytes([
                        sec_buf[212],
                        sec_buf[213],
                        sec_buf[214],
                        sec_buf[215],
                    ]) as u64;
                    if (512..=65536).contains(&bs) {
                        block_size = bs;
                    }
                    fsd_loc = Some(parse_long_ad(&sec_buf[248..264]));
                    let map_table_len = u32::from_le_bytes([
                        sec_buf[264],
                        sec_buf[265],
                        sec_buf[266],
                        sec_buf[267],
                    ]) as usize;
                    let num_maps = u32::from_le_bytes([
                        sec_buf[268],
                        sec_buf[269],
                        sec_buf[270],
                        sec_buf[271],
                    ]) as usize;
                    part_maps.clear();
                    let mut mo = 440usize;
                    let end = (440 + map_table_len).min(sec_buf.len());
                    for _ in 0..num_maps {
                        if mo + 2 > end {
                            break;
                        }
                        let mtype = sec_buf[mo];
                        let mlen = sec_buf[mo + 1] as usize;
                        if mlen < 2 || mo + mlen > end {
                            break;
                        }
                        let m = &sec_buf[mo..mo + mlen];
                        if mtype == 1 && mlen >= 6 {
                            let part_num = u16::from_le_bytes([m[4], m[5]]);
                            part_maps.push(PartitionMap::Physical { part_num });
                        } else if mtype == 2 && mlen >= 48 {
                            // UDF 2.50/2.60 Metadata Partition Map: EntityID at 4..36.
                            let part_num = u16::from_le_bytes([m[38], m[39]]);
                            let meta_lba = u32::from_le_bytes([m[40], m[41], m[42], m[43]]);
                            part_maps.push(PartitionMap::Metadata {
                                part_num,
                                metadata_file_lba: meta_lba,
                                meta_extents: Vec::new(),
                            });
                        }
                        mo += mlen;
                    }
                }
                _ => {}
            }
        }

        if part_maps.is_empty() {
            // Fallback: map partition ref 0 to partition 0.
            let p0 = partitions.keys().copied().min().unwrap_or(0);
            part_maps.push(PartitionMap::Physical { part_num: p0 });
        }

        let fsd_ad = fsd_loc.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "UDF Logical Volume Descriptor missing",
            )
        })?;

        let mut udf = Self {
            reader,
            block_size,
            partitions,
            part_maps,
            root_icb: LongAd {
                len: 0,
                extent_type: 0,
                lba: 0,
                part_ref: 0,
            },
        };

        // Populate any UDF 2.50/2.60 Metadata Partition extents from the Metadata File FE.
        let meta_indices: Vec<(usize, u16, u32)> = udf
            .part_maps
            .iter()
            .enumerate()
            .filter_map(|(i, pm)| match pm {
                PartitionMap::Metadata {
                    part_num,
                    metadata_file_lba,
                    ..
                } => Some((i, *part_num, *metadata_file_lba)),
                _ => None,
            })
            .collect();
        for (idx, part_num, meta_lba) in meta_indices {
            if let Some(&part_start) = udf.partitions.get(&part_num) {
                let phys_off = (part_start + meta_lba as u64) * udf.block_size;
                let mut fe_buf = vec![0u8; udf.block_size as usize];
                if read_at(&mut udf.reader, phys_off, &mut fe_buf)? >= 176 {
                    if let Ok(fe) = parse_fe(&fe_buf) {
                        if let Ok(exts) = udf.resolve_fe_extents(&fe, part_num, false) {
                            if let PartitionMap::Metadata { meta_extents, .. } =
                                &mut udf.part_maps[idx]
                            {
                                *meta_extents = exts;
                            }
                        }
                    }
                }
            }
        }

        // Read File Set Descriptor (tag 256) to get root directory ICB.
        let fsd_off = udf.map_block(fsd_ad.part_ref, fsd_ad.lba)?;
        let mut fsd_buf = vec![0u8; udf.block_size as usize];
        read_at(&mut udf.reader, fsd_off, &mut fsd_buf)?;
        if tag_id(&fsd_buf) != Some(TAG_FSD) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "UDF File Set Descriptor tag mismatch",
            ));
        }
        udf.root_icb = parse_long_ad(&fsd_buf[400..416]);
        Ok(udf)
    }

    /// Translate (partition_ref, logical_block) into an absolute byte offset in the image.
    fn map_block(&self, part_ref: u16, lba: u32) -> io::Result<u64> {
        let pm = self
            .part_maps
            .get(part_ref as usize)
            .or_else(|| self.part_maps.first())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing partition map"))?;
        match pm {
            PartitionMap::Physical { part_num } => {
                let start = self.partitions.get(part_num).copied().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "unknown UDF partition")
                })?;
                Ok((start + lba as u64) * self.block_size)
            }
            PartitionMap::Metadata {
                part_num,
                meta_extents,
                ..
            } => {
                let byte_pos = lba as u64 * self.block_size;
                let mut cur = 0u64;
                for ext in meta_extents {
                    if byte_pos >= cur && byte_pos < cur + ext.len {
                        return Ok(ext.offset + (byte_pos - cur));
                    }
                    cur += ext.len;
                }
                // Fallback to physical partition if metadata extents were empty.
                let start = self.partitions.get(part_num).copied().unwrap_or(0);
                Ok((start + lba as u64) * self.block_size)
            }
        }
    }

    fn read_fe_at(&mut self, icb: LongAd) -> io::Result<ParsedFe> {
        let off = self.map_block(icb.part_ref, icb.lba)?;
        let mut buf = vec![0u8; self.block_size as usize];
        let got = read_at(&mut self.reader, off, &mut buf)?;
        buf.truncate(got);
        parse_fe(&buf)
    }

    /// Resolve a File Entry's allocation descriptors into absolute image byte ranges.
    /// When `is_part_ref` is false, `default_part` is a physical partition number (for Metadata File).
    fn resolve_fe_extents(
        &mut self,
        fe: &ParsedFe,
        default_part: u16,
        is_part_ref: bool,
    ) -> io::Result<Vec<ByteRange>> {
        if fe.ad_flags == 3 {
            // Inline data: not backed by separate image extents.
            return Ok(Vec::new());
        }
        let mut ranges = Vec::new();
        let mut ad_bytes = fe.alloc_desc.clone();
        let mut hops = 0usize;

        'chain: loop {
            if hops > 64 {
                break;
            }
            hops += 1;
            let mut off = 0usize;
            match fe.ad_flags {
                0 => {
                    // Short AD: 8 bytes (len u32, pos u32)
                    while off + 8 <= ad_bytes.len() {
                        let raw_len = u32::from_le_bytes([
                            ad_bytes[off],
                            ad_bytes[off + 1],
                            ad_bytes[off + 2],
                            ad_bytes[off + 3],
                        ]);
                        let pos = u32::from_le_bytes([
                            ad_bytes[off + 4],
                            ad_bytes[off + 5],
                            ad_bytes[off + 6],
                            ad_bytes[off + 7],
                        ]);
                        off += 8;
                        let ext_type = (raw_len >> 30) as u8;
                        let len = (raw_len & 0x3FFF_FFFF) as u64;
                        if len == 0 {
                            break;
                        }
                        if ext_type == 3 {
                            // Continuation extent (Allocation Extent Descriptor, tag 258).
                            let aed_off = if is_part_ref {
                                self.map_block(default_part, pos)?
                            } else {
                                let start =
                                    self.partitions.get(&default_part).copied().unwrap_or(0);
                                (start + pos as u64) * self.block_size
                            };
                            let mut aed = vec![0u8; (len as usize).min(256 * 1024)];
                            let got = read_at(&mut self.reader, aed_off, &mut aed)?;
                            if got >= 24 && tag_id(&aed) == Some(TAG_AED) {
                                let next_len =
                                    u32::from_le_bytes([aed[20], aed[21], aed[22], aed[23]])
                                        as usize;
                                let end = (24 + next_len).min(got);
                                ad_bytes = aed[24..end].to_vec();
                                continue 'chain;
                            }
                            break 'chain;
                        }
                        if ext_type == 0 {
                            let abs_off = if is_part_ref {
                                self.map_block(default_part, pos)?
                            } else {
                                let start =
                                    self.partitions.get(&default_part).copied().unwrap_or(0);
                                (start + pos as u64) * self.block_size
                            };
                            ranges.push(ByteRange {
                                offset: abs_off,
                                len,
                            });
                        }
                    }
                }
                1 => {
                    // Long AD: 16 bytes
                    while off + 16 <= ad_bytes.len() {
                        let lad = parse_long_ad(&ad_bytes[off..off + 16]);
                        off += 16;
                        if lad.len == 0 {
                            break;
                        }
                        if lad.extent_type == 3 {
                            let aed_off = self.map_block(lad.part_ref, lad.lba)?;
                            let mut aed = vec![0u8; (lad.len as usize).min(256 * 1024)];
                            let got = read_at(&mut self.reader, aed_off, &mut aed)?;
                            if got >= 24 && tag_id(&aed) == Some(TAG_AED) {
                                let next_len =
                                    u32::from_le_bytes([aed[20], aed[21], aed[22], aed[23]])
                                        as usize;
                                let end = (24 + next_len).min(got);
                                ad_bytes = aed[24..end].to_vec();
                                continue 'chain;
                            }
                            break 'chain;
                        }
                        if lad.extent_type == 0 {
                            let abs_off = self.map_block(lad.part_ref, lad.lba)?;
                            ranges.push(ByteRange {
                                offset: abs_off,
                                len: lad.len as u64,
                            });
                        }
                    }
                }
                2 => {
                    // Extended AD: 20 bytes (extent_len u32, recorded_len u32, info_len u32, lba u32, part u16, impl u16)
                    while off + 20 <= ad_bytes.len() {
                        let raw_len = u32::from_le_bytes([
                            ad_bytes[off],
                            ad_bytes[off + 1],
                            ad_bytes[off + 2],
                            ad_bytes[off + 3],
                        ]);
                        let lba = u32::from_le_bytes([
                            ad_bytes[off + 12],
                            ad_bytes[off + 13],
                            ad_bytes[off + 14],
                            ad_bytes[off + 15],
                        ]);
                        let part = u16::from_le_bytes([ad_bytes[off + 16], ad_bytes[off + 17]]);
                        off += 20;
                        let ext_type = (raw_len >> 30) as u8;
                        let len = (raw_len & 0x3FFF_FFFF) as u64;
                        if len == 0 {
                            break;
                        }
                        if ext_type == 0 {
                            let abs_off = self.map_block(part, lba)?;
                            ranges.push(ByteRange {
                                offset: abs_off,
                                len,
                            });
                        }
                    }
                }
                _ => {}
            }
            break;
        }

        // Clamp total extent length to fe.info_len.
        let mut remaining = fe.info_len;
        let mut clamped = Vec::with_capacity(ranges.len());
        for r in ranges {
            if remaining == 0 {
                break;
            }
            let take = r.len.min(remaining);
            clamped.push(ByteRange {
                offset: r.offset,
                len: take,
            });
            remaining -= take;
        }
        Ok(coalesce_ranges(clamped))
    }

    fn read_fe_bytes(
        &mut self,
        fe: &ParsedFe,
        part_ref: u16,
        max_bytes: usize,
    ) -> io::Result<Vec<u8>> {
        let want = (fe.info_len as usize).min(max_bytes);
        if fe.ad_flags == 3 {
            return Ok(fe.alloc_desc[..want.min(fe.alloc_desc.len())].to_vec());
        }
        let exts = self.resolve_fe_extents(fe, part_ref, true)?;
        let mut out = Vec::with_capacity(want);
        for ext in exts {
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

    fn read_dir_fids(&mut self, dir_icb: LongAd) -> io::Result<Vec<(String, bool, LongAd)>> {
        let fe = self.read_fe_at(dir_icb)?;
        if fe.file_type != 4 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "UDF ICB is not a directory",
            ));
        }
        let data = self.read_fe_bytes(&fe, dir_icb.part_ref, 4 * 1024 * 1024)?;
        let mut out = Vec::new();
        let mut off = 0usize;
        while off + 38 <= data.len() {
            if tag_id(&data[off..]) != Some(TAG_FID) {
                break;
            }
            let characteristics = data[off + 18];
            let name_len = data[off + 19] as usize;
            let icb = parse_long_ad(&data[off + 20..off + 36]);
            let imp_len = u16::from_le_bytes([data[off + 36], data[off + 37]]) as usize;
            let name_start = off + 38 + imp_len;
            let name_end = name_start + name_len;
            if name_end > data.len() {
                break;
            }
            let is_deleted = (characteristics & 0x04) != 0;
            let is_parent = (characteristics & 0x08) != 0;
            let is_dir = (characteristics & 0x02) != 0;
            if !is_deleted && !is_parent && name_len > 0 {
                let name = decode_osta_cs0(&data[name_start..name_end]);
                if !name.is_empty() {
                    out.push((name, is_dir, icb));
                }
            }
            // FID is padded to a 4-byte boundary.
            let raw_len = 38 + imp_len + name_len;
            let padded = (raw_len + 3) & !3;
            off += padded;
        }
        Ok(out)
    }

    fn lookup_icb(&mut self, path: &str) -> io::Result<LongAd> {
        let mut cur = self.root_icb;
        for comp in path.split('/').filter(|s| !s.is_empty()) {
            let fids = self.read_dir_fids(cur)?;
            let (_, _, next) = fids
                .into_iter()
                .find(|(name, _, _)| name.eq_ignore_ascii_case(comp))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("UDF path not found: {path}"),
                    )
                })?;
            cur = next;
        }
        Ok(cur)
    }
}

impl<R: Read + Seek> DiscFs for UdfFs<R> {
    fn list_dir(&mut self, path: &str) -> io::Result<Vec<FsEntry>> {
        let icb = self.lookup_icb(path)?;
        let fids = self.read_dir_fids(icb)?;
        let mut out = Vec::with_capacity(fids.len());
        for (name, is_dir, child_icb) in fids {
            let size = if is_dir {
                0
            } else {
                self.read_fe_at(child_icb)
                    .map(|fe| fe.info_len)
                    .unwrap_or(0)
            };
            out.push(FsEntry { name, is_dir, size });
        }
        Ok(out)
    }

    fn read_file(&mut self, path: &str, max_bytes: usize) -> io::Result<Vec<u8>> {
        let icb = self.lookup_icb(path)?;
        let fe = self.read_fe_at(icb)?;
        self.read_fe_bytes(&fe, icb.part_ref, max_bytes)
    }

    fn file_extents(&mut self, path: &str) -> io::Result<Vec<ByteRange>> {
        let icb = self.lookup_icb(path)?;
        let fe = self.read_fe_at(icb)?;
        self.resolve_fe_extents(&fe, icb.part_ref, true)
    }
}
