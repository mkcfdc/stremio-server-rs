//! Unit and integration tests for the disc-image streaming layer.

use super::bluray::{parse_mpls, plan_bluray};
use super::detect::{
    detect_folder, is_disc_extension, sniff_image, BinSectorMap, BinSectorReader, FolderKind,
    ImageFormat, LocalFolderFs, RAW_SECTOR_SIZE, SECTOR_SIZE,
};
use super::dvd::{parse_dvd_bcd_time, plan_dvd};
use super::{plan_image_reader, DiscError, DISC_ERROR_HEADER};
use axum::http::{header, StatusCode};
use std::io::{Cursor, Read};
use std::path::PathBuf;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "stremio-rs-disc-{}-{}-{}",
        tag,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Build a valid synthetic MPLS playlist referencing `clips: &[(&str, u32)]` (clip_id, duration_secs).
fn build_mpls(clips: &[(&str, u32)]) -> Vec<u8> {
    let mut out = vec![0u8; 40];
    out[0..8].copy_from_slice(b"MPLS0200");
    let pl_start: u32 = 40;
    out[8..12].copy_from_slice(&pl_start.to_be_bytes());
    // PlayList header: length(4), reserved(2), num_items(2), num_subpaths(2)
    let mut pl = Vec::new();
    pl.extend_from_slice(&0u32.to_be_bytes());
    pl.extend_from_slice(&0u16.to_be_bytes());
    pl.extend_from_slice(&(clips.len() as u16).to_be_bytes());
    pl.extend_from_slice(&0u16.to_be_bytes());
    for &(cid, dur_s) in clips {
        let mut item = vec![0u8; 20];
        item[0..5].copy_from_slice(cid.as_bytes());
        item[5..9].copy_from_slice(b"M2TS");
        let in_t: u32 = 45_000;
        let out_t: u32 = in_t + dur_s * 45_000;
        item[12..16].copy_from_slice(&in_t.to_be_bytes());
        item[16..20].copy_from_slice(&out_t.to_be_bytes());
        pl.extend_from_slice(&(item.len() as u16).to_be_bytes());
        pl.extend_from_slice(&item);
    }
    let pl_len = (pl.len() - 4) as u32;
    pl[0..4].copy_from_slice(&pl_len.to_be_bytes());
    out.extend_from_slice(&pl);
    out
}

/// Build an unscrambled (or scrambled) 192-byte BDAV M2TS packet sequence.
fn build_m2ts_clip(num_packets: usize, tag_byte: u8, scrambled: bool) -> Vec<u8> {
    let mut out = vec![0u8; num_packets * 192];
    for i in 0..num_packets {
        let p = &mut out[i * 192..(i + 1) * 192];
        p[4] = 0x47; // TS sync byte
        p[5] = 0x01;
        p[6] = 0x00;
        p[7] = if scrambled { 0xC0 } else { 0x10 };
        p[8] = tag_byte;
        p[9] = (i & 0xFF) as u8;
    }
    out
}

/// Build a 2048-byte DVD MPEG-PS pack (unscrambled or CSS-scrambled).
fn build_vob_sector(tag_byte: u8, seq: u8, css_scrambled: bool) -> [u8; 2048] {
    let mut sec = [0u8; 2048];
    sec[0..4].copy_from_slice(&[0x00, 0x00, 0x01, 0xBA]); // pack header
    sec[14..18].copy_from_slice(&[0x00, 0x00, 0x01, 0xE0]); // video PES
    sec[20] = if css_scrambled { 0xB0 } else { 0x80 };
    sec[24] = tag_byte;
    sec[25] = seq;
    sec
}

fn encode_bcd_time(h: u8, m: u8, s: u8) -> [u8; 4] {
    let bcd = |v: u8| ((v / 10) << 4) | (v % 10);
    [bcd(h), bcd(m), bcd(s), 0xC0] // 29.97 fps, 0 frames
}

/// Build a synthetic VIDEO_TS.IFO with given titles: `&[(vts, vts_ttn)]`.
fn build_vmg_ifo(titles: &[(u8, u8)]) -> Vec<u8> {
    let mut out = vec![0u8; 4096];
    out[0..12].copy_from_slice(b"DVDVIDEO-VMG");
    out[0xC4..0xC8].copy_from_slice(&1u32.to_be_bytes()); // TT_SRPT at sector 1
    let tt = &mut out[2048..4096];
    tt[0..2].copy_from_slice(&(titles.len() as u16).to_be_bytes());
    for (i, &(vts, vts_ttn)) in titles.iter().enumerate() {
        let eo = 8 + i * 12;
        tt[eo + 1] = 1; // 1 angle
        tt[eo + 2..eo + 4].copy_from_slice(&1u16.to_be_bytes());
        tt[eo + 6] = vts;
        tt[eo + 7] = vts_ttn;
    }
    out
}

/// Build a synthetic VTS_xx_0.IFO with one or more PGCs: `&[(vts_ttn, (h, m, s), &[(angle_flags, first_sec, last_sec)])]`.
type PgcSpec<'a> = (u8, (u8, u8, u8), &'a [(u8, u32, u32)]);

fn build_vts_ifo(pgcs: &[PgcSpec<'_>]) -> Vec<u8> {
    let mut out = vec![0u8; 6144];
    out[0..12].copy_from_slice(b"DVDVIDEO-VTS");
    out[0xCC..0xD0].copy_from_slice(&1u32.to_be_bytes()); // PGCIT at sector 1
    let pgcit = &mut out[2048..];
    pgcit[0..2].copy_from_slice(&(pgcs.len() as u16).to_be_bytes());
    let mut cur_pgc_off = 8 + pgcs.len() * 8;
    for (k, &(vts_ttn, (h, m, s), cells)) in pgcs.iter().enumerate() {
        let so = 8 + k * 8;
        pgcit[so] = 0x80 | vts_ttn; // entry PGC for vts_ttn
        pgcit[so + 4..so + 8].copy_from_slice(&(cur_pgc_off as u32).to_be_bytes());

        let pgc = &mut pgcit[cur_pgc_off..];
        pgc[2] = cells.len() as u8;
        pgc[3] = cells.len() as u8;
        pgc[4..8].copy_from_slice(&encode_bcd_time(h, m, s));
        let cell_off: u16 = 0xEC;
        pgc[0xE8..0xEA].copy_from_slice(&cell_off.to_be_bytes());
        for (ci, &(flags, first, last)) in cells.iter().enumerate() {
            let co = cell_off as usize + ci * 24;
            pgc[co] = flags;
            pgc[co + 8..co + 12].copy_from_slice(&first.to_be_bytes());
            pgc[co + 20..co + 24].copy_from_slice(&last.to_be_bytes());
        }
        cur_pgc_off += cell_off as usize + cells.len() * 24 + 16;
    }
    out
}

/// Build a tiny valid ISO 9660 DVD image in memory with VIDEO_TS/{VIDEO_TS.IFO, VTS_01_0.IFO, VTS_01_1.VOB}.
fn build_minimal_dvd_iso(vmg: &[u8], vts_ifo: &[u8], vob: &[u8]) -> Vec<u8> {
    // Sector layout:
    // 16: PVD
    // 17: root dir
    // 18: VIDEO_TS dir
    // 20..: VIDEO_TS.IFO, VTS_01_0.IFO, VTS_01_1.VOB
    let vmg_lba = 20u32;
    let vmg_secs = (vmg.len() as u32).div_ceil(2048);
    let vts_lba = vmg_lba + vmg_secs;
    let vts_secs = (vts_ifo.len() as u32).div_ceil(2048);
    let vob_lba = vts_lba + vts_secs;
    let vob_secs = (vob.len() as u32).div_ceil(2048);
    let total_secs = (vob_lba + vob_secs + 4) as usize;

    let mut img = vec![0u8; total_secs * 2048];
    // PVD at sector 16
    let pvd = &mut img[16 * 2048..17 * 2048];
    pvd[0] = 1;
    pvd[1..6].copy_from_slice(b"CD001");
    pvd[6] = 1;
    pvd[158..162].copy_from_slice(&17u32.to_le_bytes()); // root_lba
    pvd[166..170].copy_from_slice(&2048u32.to_le_bytes()); // root_size

    fn write_dir_rec(dst: &mut [u8], lba: u32, size: u32, is_dir: bool, name: &[u8]) -> usize {
        let mut rec_len = 33 + name.len();
        if rec_len % 2 == 1 {
            rec_len += 1;
        }
        dst[0] = rec_len as u8;
        dst[2..6].copy_from_slice(&lba.to_le_bytes());
        dst[10..14].copy_from_slice(&size.to_le_bytes());
        dst[25] = if is_dir { 0x02 } else { 0x00 };
        dst[32] = name.len() as u8;
        dst[33..33 + name.len()].copy_from_slice(name);
        rec_len
    }

    // Root dir at sector 17
    write_dir_rec(&mut img[17 * 2048..], 18, 2048, true, b"VIDEO_TS");

    // VIDEO_TS dir at sector 18
    let mut off = 18 * 2048;
    off += write_dir_rec(
        &mut img[off..],
        vmg_lba,
        vmg.len() as u32,
        false,
        b"VIDEO_TS.IFO;1",
    );
    off += write_dir_rec(
        &mut img[off..],
        vts_lba,
        vts_ifo.len() as u32,
        false,
        b"VTS_01_0.IFO;1",
    );
    let _ = write_dir_rec(
        &mut img[off..],
        vob_lba,
        vob.len() as u32,
        false,
        b"VTS_01_1.VOB;1",
    );

    // File data
    img[vmg_lba as usize * 2048..vmg_lba as usize * 2048 + vmg.len()].copy_from_slice(vmg);
    img[vts_lba as usize * 2048..vts_lba as usize * 2048 + vts_ifo.len()].copy_from_slice(vts_ifo);
    img[vob_lba as usize * 2048..vob_lba as usize * 2048 + vob.len()].copy_from_slice(vob);
    img
}

/// Wrap a 2048-byte ISO image into a raw 2352-byte MODE1 BIN image.
fn wrap_as_bin2352(iso: &[u8]) -> Vec<u8> {
    let n_sec = iso.len() / 2048;
    let mut out = vec![0u8; n_sec * 2352];
    let sync = [
        0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x00,
    ];
    for s in 0..n_sec {
        let raw = &mut out[s * 2352..(s + 1) * 2352];
        raw[0..12].copy_from_slice(&sync);
        raw[15] = 1; // MODE1
        raw[16..16 + 2048].copy_from_slice(&iso[s * 2048..(s + 1) * 2048]);
    }
    out
}

#[test]
fn detect_iso_bin_and_extensions() {
    assert!(is_disc_extension("movie.iso"));
    assert!(is_disc_extension("movie.IMG"));
    assert!(is_disc_extension("disc.bin?foo=1"));
    assert!(!is_disc_extension("movie.mkv"));

    let vmg = build_vmg_ifo(&[(1, 1)]);
    let vts = build_vts_ifo(&[(1, (0, 10, 0), &[(0, 0, 1)])]);
    let mut vob = Vec::new();
    vob.extend_from_slice(&build_vob_sector(0x11, 0, false));
    vob.extend_from_slice(&build_vob_sector(0x22, 1, false));
    let iso = build_minimal_dvd_iso(&vmg, &vts, &vob);

    let mut cur = Cursor::new(iso.as_slice());
    assert_eq!(sniff_image(&mut cur).unwrap(), Some(ImageFormat::Iso9660));

    let bin = wrap_as_bin2352(&iso);
    let mut bcur = Cursor::new(bin.as_slice());
    assert_eq!(
        sniff_image(&mut bcur).unwrap(),
        Some(ImageFormat::Bin2352(BinSectorMap { data_offset: 16 }))
    );

    // Unwrapping BIN reproduces the exact ISO byte-for-byte.
    let mut reader =
        BinSectorReader::new(Cursor::new(bin), BinSectorMap { data_offset: 16 }).unwrap();
    let mut unwrapped = Vec::new();
    reader.read_to_end(&mut unwrapped).unwrap();
    assert_eq!(unwrapped, iso);

    // Plan DVD from both ISO and BIN and verify identical total bytes and duration.
    let plan_iso = plan_image_reader(Cursor::new(iso.as_slice()), ImageFormat::Iso9660).unwrap();
    let plan_bin = plan_image_reader(
        Cursor::new(wrap_as_bin2352(&iso)),
        ImageFormat::Bin2352(BinSectorMap { data_offset: 16 }),
    )
    .unwrap();
    assert_eq!(plan_iso.total_bytes, 4096);
    assert_eq!(plan_bin.total_bytes, 4096);
    assert!((plan_iso.duration_secs - 600.0).abs() < 1.0);
    assert_eq!(plan_iso.extents, plan_bin.extents);
    assert_eq!(RAW_SECTOR_SIZE, 2352);
    assert_eq!(SECTOR_SIZE, 2048);
}

#[test]
fn bluray_multi_clip_picks_longest_and_joins_clips() {
    let dir = temp_dir("bd-multiclip");
    std::fs::create_dir_all(dir.join("BDMV/PLAYLIST")).unwrap();
    std::fs::create_dir_all(dir.join("BDMV/STREAM")).unwrap();

    // Extra playlist (60s, 1 clip) vs main playlist (600s, 3 clips)
    let pl_extra = build_mpls(&[("00000", 60)]);
    let pl_main = build_mpls(&[("00001", 200), ("00002", 200), ("00003", 200)]);
    assert_eq!(parse_mpls("00001.mpls", &pl_main).unwrap().items.len(), 3);

    std::fs::write(dir.join("BDMV/PLAYLIST/00000.mpls"), &pl_extra).unwrap();
    std::fs::write(dir.join("BDMV/PLAYLIST/00001.mpls"), &pl_main).unwrap();

    let c0 = build_m2ts_clip(8, 0xA0, false);
    let c1 = build_m2ts_clip(8, 0xB1, false);
    let c2 = build_m2ts_clip(8, 0xC2, false);
    let c3 = build_m2ts_clip(8, 0xD3, false);
    std::fs::write(dir.join("BDMV/STREAM/00000.m2ts"), &c0).unwrap();
    std::fs::write(dir.join("BDMV/STREAM/00001.m2ts"), &c1).unwrap();
    std::fs::write(dir.join("BDMV/STREAM/00002.m2ts"), &c2).unwrap();
    std::fs::write(dir.join("BDMV/STREAM/00003.m2ts"), &c3).unwrap();

    assert_eq!(detect_folder(&dir), Some(FolderKind::Bdmv));
    let mut fs = LocalFolderFs::new(dir.clone());
    let plan = plan_bluray(&mut fs).unwrap();
    assert_eq!(plan.title_id, "00001.mpls");
    assert!((plan.duration_secs - 600.0).abs() < 0.01);
    assert_eq!(plan.folder_segments.len(), 3);
    assert_eq!(plan.total_bytes, (c1.len() + c2.len() + c3.len()) as u64);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn dvd_multi_cell_skips_menu_vob_and_secondary_angle() {
    let dir = temp_dir("dvd-multicell");
    std::fs::create_dir_all(dir.join("VIDEO_TS")).unwrap();

    assert!((parse_dvd_bcd_time(&encode_bcd_time(1, 35, 11)) - 5711.0).abs() < 0.01);

    // Title 1 = 90s (1 cell), Title 2 = 600s (3 cells + 1 secondary angle cell to skip)
    let vmg = build_vmg_ifo(&[(1, 1), (1, 2)]);
    let vts = build_vts_ifo(&[
        (1, (0, 1, 30), &[(0x00, 0, 0)]),
        (
            2,
            (0, 10, 0),
            &[
                (0x00, 0, 1), // sectors 0..=1 (in VTS_01_1.VOB)
                (0x20, 2, 2), // secondary angle (bits 5..4 == 2) -> MUST BE SKIPPED
                (0x00, 3, 4), // sectors 3..=4 (crosses VTS_01_1.VOB -> VTS_01_2.VOB)
            ],
        ),
    ]);
    std::fs::write(dir.join("VIDEO_TS/VIDEO_TS.IFO"), &vmg).unwrap();
    std::fs::write(dir.join("VIDEO_TS/VTS_01_0.IFO"), &vts).unwrap();
    // Menu VOB (must be ignored!)
    std::fs::write(
        dir.join("VIDEO_TS/VTS_01_0.VOB"),
        build_vob_sector(0xFF, 0, false),
    )
    .unwrap();

    // VTS_01_1.VOB has 4 sectors (0..3), VTS_01_2.VOB has 2 sectors (4..5)
    let mut vob1 = Vec::new();
    for i in 0..4u8 {
        vob1.extend_from_slice(&build_vob_sector(0x10 + i, i, false));
    }
    let mut vob2 = Vec::new();
    for i in 4..6u8 {
        vob2.extend_from_slice(&build_vob_sector(0x10 + i, i, false));
    }
    std::fs::write(dir.join("VIDEO_TS/VTS_01_1.VOB"), &vob1).unwrap();
    std::fs::write(dir.join("VIDEO_TS/VTS_01_2.VOB"), &vob2).unwrap();

    assert_eq!(detect_folder(&dir), Some(FolderKind::VideoTs));
    let mut fs = LocalFolderFs::new(dir.clone());
    let plan = plan_dvd(&mut fs).unwrap();
    assert_eq!(plan.title_id, "title-2-vts01");
    assert!((plan.duration_secs - 600.0).abs() < 0.01);
    // 4 sectors total (0, 1, 3, 4) -> 8192 bytes, spanning VOB1 + VOB2!
    assert_eq!(plan.total_bytes, 4 * 2048);
    assert!(plan.folder_segments.len() >= 2);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn encrypted_aacs_and_css_discs_fail_with_encrypted_error() {
    // 1. AACS-scrambled Blu-ray
    let bd_dir = temp_dir("bd-aacs");
    std::fs::create_dir_all(bd_dir.join("BDMV/PLAYLIST")).unwrap();
    std::fs::create_dir_all(bd_dir.join("BDMV/STREAM")).unwrap();
    std::fs::write(
        bd_dir.join("BDMV/PLAYLIST/00001.mpls"),
        build_mpls(&[("00001", 120)]),
    )
    .unwrap();
    std::fs::write(
        bd_dir.join("BDMV/STREAM/00001.m2ts"),
        build_m2ts_clip(16, 0x01, true),
    )
    .unwrap();
    let mut bd_fs = LocalFolderFs::new(bd_dir.clone());
    let err = plan_bluray(&mut bd_fs).unwrap_err();
    assert!(matches!(err, DiscError::Encrypted(_)));
    let resp = err.into_response();
    assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(resp.headers().get(DISC_ERROR_HEADER).unwrap(), "encrypted");
    let _ = std::fs::remove_dir_all(&bd_dir);

    // 2. CSS-scrambled DVD
    let dvd_dir = temp_dir("dvd-css");
    std::fs::create_dir_all(dvd_dir.join("VIDEO_TS")).unwrap();
    std::fs::write(
        dvd_dir.join("VIDEO_TS/VIDEO_TS.IFO"),
        build_vmg_ifo(&[(1, 1)]),
    )
    .unwrap();
    std::fs::write(
        dvd_dir.join("VIDEO_TS/VTS_01_0.IFO"),
        build_vts_ifo(&[(1, (0, 5, 0), &[(0, 0, 1)])]),
    )
    .unwrap();
    let mut vob = Vec::new();
    vob.extend_from_slice(&build_vob_sector(0x01, 0, true));
    vob.extend_from_slice(&build_vob_sector(0x02, 1, true));
    std::fs::write(dvd_dir.join("VIDEO_TS/VTS_01_1.VOB"), &vob).unwrap();
    let mut dvd_fs = LocalFolderFs::new(dvd_dir.clone());
    let err = plan_dvd(&mut dvd_fs).unwrap_err();
    assert!(matches!(err, DiscError::Encrypted(_)));
    let _ = std::fs::remove_dir_all(&dvd_dir);
}

#[tokio::test]
async fn disc_open_and_range_stream_over_folder_and_bin() {
    let dir = temp_dir("bd-http-stream");
    std::fs::create_dir_all(dir.join("BDMV/PLAYLIST")).unwrap();
    std::fs::create_dir_all(dir.join("BDMV/STREAM")).unwrap();
    std::fs::write(
        dir.join("BDMV/PLAYLIST/00001.mpls"),
        build_mpls(&[("00001", 100), ("00002", 200)]),
    )
    .unwrap();
    let c1 = build_m2ts_clip(10, 0x31, false);
    let c2 = build_m2ts_clip(10, 0x32, false);
    std::fs::write(dir.join("BDMV/STREAM/00001.m2ts"), &c1).unwrap();
    std::fs::write(dir.join("BDMV/STREAM/00002.m2ts"), &c2).unwrap();
    let mut joined = Vec::new();
    joined.extend_from_slice(&c1);
    joined.extend_from_slice(&c2);

    let (base, _app, tmp) = crate::tests::spawn_test_server_with(|_| {}).await;
    let client = reqwest::Client::new();

    let open_url = format!("{base}/disc/open?url={}", dir.to_string_lossy());
    let resp = client.get(&open_url).send().await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let j: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(j["kind"], "bluray");
    assert_eq!(j["size"], joined.len() as u64);
    assert!((j["duration"].as_f64().unwrap() - 300.0).abs() < 0.1);
    let stream_url = j["streamUrl"].as_str().unwrap();

    // Request a byte range that spans across clip 1 -> clip 2 boundary!
    let start = c1.len() - 64;
    let end = c1.len() + 63;
    let stream_resp = client
        .get(stream_url)
        .header(header::RANGE, format!("bytes={start}-{end}"))
        .send()
        .await
        .unwrap();
    assert_eq!(stream_resp.status(), StatusCode::PARTIAL_CONTENT);
    let got = stream_resp.bytes().await.unwrap();
    assert_eq!(got.as_ref(), &joined[start..=end]);

    // Also test a 2352-byte BIN image served over HTTP Range (via /disc/open?url=http://...)
    let vmg = build_vmg_ifo(&[(1, 1)]);
    let vts = build_vts_ifo(&[(1, (0, 8, 0), &[(0, 0, 1)])]);
    let mut vob = Vec::new();
    vob.extend_from_slice(&build_vob_sector(0x55, 0, false));
    vob.extend_from_slice(&build_vob_sector(0x66, 1, false));
    let bin_bytes = wrap_as_bin2352(&build_minimal_dvd_iso(&vmg, &vts, &vob));
    let bin_path = dir.join("test_dvd.bin");
    std::fs::write(&bin_path, &bin_bytes).unwrap();

    let bin_open = client
        .get(format!(
            "{base}/disc/open?url={}",
            bin_path.to_string_lossy()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(bin_open.status(), StatusCode::OK);
    let bj: serde_json::Value = bin_open.json().await.unwrap();
    assert_eq!(bj["kind"], "dvd");
    assert_eq!(bj["size"], 4096);
    let bstream = client
        .get(bj["streamUrl"].as_str().unwrap())
        .header(header::RANGE, "bytes=1000-3000")
        .send()
        .await
        .unwrap();
    assert_eq!(bstream.status(), StatusCode::PARTIAL_CONTENT);
    let bgot = bstream.bytes().await.unwrap();
    assert_eq!(bgot.as_ref(), &vob[1000..=3000]);

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn selection_hooks_recognize_disc_images_with_normal_video_priority() {
    use crate::nzb::parser::{pick_playback_file, PlaybackPick};
    use crate::nzb::{NzbFile, NzbSegment};

    let mk = |name: &str, size: u64| NzbFile {
        name: name.to_string(),
        estimated_size: size,
        segments: vec![NzbSegment {
            number: 1,
            bytes: size,
            message_id: "m@test".into(),
        }],
    };

    // ISO picked over .nfo/.par2 when no video or RAR exists
    let iso_only = vec![
        mk("movie.nfo", 5_000),
        mk("movie.iso", 4_500_000_000),
        mk("movie.par2", 200_000_000),
    ];
    assert_eq!(pick_playback_file(&iso_only), PlaybackPick::Index(1));

    // Normal video still beats ISO if both exist
    let with_vid = vec![
        mk("movie.iso", 4_500_000_000),
        mk("movie.mkv", 2_000_000_000),
    ];
    assert_eq!(pick_playback_file(&with_vid), PlaybackPick::Index(1));

    // Archives & torrent is_media_name recognize disc images
    assert!(crate::archives::is_media_name("disc.iso"));
    assert!(crate::archives::is_media_name("disc.img"));
    assert!(crate::archives::is_media_name("disc.bin"));
    assert!(crate::torrent::util::is_media_name("movie.iso"));
    assert!(crate::torrent::util::is_media_name(
        "BDMV/STREAM/00001.m2ts"
    ));
    assert!(crate::torrent::util::is_media_name("VIDEO_TS/VTS_01_1.VOB"));
}

#[tokio::test]
async fn http_range_iso_and_bin_stream_through_disc_manager() {
    use axum::routing::get;
    use axum::Router;
    use std::sync::Arc;

    let vmg = build_vmg_ifo(&[(1, 1)]);
    let vts = build_vts_ifo(&[(1, (0, 12, 0), &[(0, 0, 1)])]);
    let mut vob = Vec::new();
    vob.extend_from_slice(&build_vob_sector(0x71, 0, false));
    vob.extend_from_slice(&build_vob_sector(0x72, 1, false));
    let iso = Arc::new(build_minimal_dvd_iso(&vmg, &vts, &vob));
    let bin = Arc::new(wrap_as_bin2352(&iso));

    let serve_bytes = |data: Arc<Vec<u8>>| {
        move |headers: axum::http::HeaderMap| {
            let data = data.clone();
            async move {
                let total = data.len() as u64;
                if let Some(rh) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
                    if let Some((s, e)) = super::stream::parse_byte_range(rh, total) {
                        return axum::response::Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(header::ACCEPT_RANGES, "bytes")
                            .header(header::CONTENT_RANGE, format!("bytes {s}-{e}/{total}"))
                            .header(header::CONTENT_LENGTH, (e - s + 1).to_string())
                            .body(axum::body::Body::from(
                                data[s as usize..=e as usize].to_vec(),
                            ))
                            .unwrap();
                    }
                }
                axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::ACCEPT_RANGES, "bytes")
                    .header(header::CONTENT_LENGTH, total.to_string())
                    .body(axum::body::Body::from((*data).clone()))
                    .unwrap()
            }
        }
    };

    let up_router = Router::new()
        .route("/disc.iso", get(serve_bytes(iso.clone())))
        .route("/disc.bin", get(serve_bytes(bin.clone())));
    let up_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(up_listener, up_router).await.unwrap();
    });

    let (base, _app, tmp) = crate::tests::spawn_test_server_with(|_| {}).await;
    let client = reqwest::Client::new();

    for path in ["/disc.iso", "/disc.bin"] {
        let up_url = format!("http://{up_addr}{path}");
        let open = client
            .get(format!("{base}/disc/open?url={up_url}"))
            .send()
            .await
            .unwrap();
        assert_eq!(open.status(), StatusCode::OK, "path {path}");
        let j: serde_json::Value = open.json().await.unwrap();
        assert_eq!(j["kind"], "dvd");
        assert_eq!(j["size"], 4096);
        assert!((j["duration"].as_f64().unwrap() - 720.0).abs() < 0.1);

        let stream_url = j["streamUrl"].as_str().unwrap();
        let sr = client
            .get(stream_url)
            .header(header::RANGE, "bytes=512-3583")
            .send()
            .await
            .unwrap();
        assert_eq!(sr.status(), StatusCode::PARTIAL_CONTENT);
        let got = sr.bytes().await.unwrap();
        assert_eq!(got.as_ref(), &vob[512..=3583], "range mismatch for {path}");
    }

    let _ = std::fs::remove_dir_all(&tmp);
}
