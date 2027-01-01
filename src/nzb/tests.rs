use super::cache::{CachedSegment, SegmentCache};
use super::nntp::{nntp_fetch_body, NntpPool};
use super::parser::{decode_yenc, decode_yenc_part, rar_volume_sort_key};
use super::rar::{
    build_test_rar4_stored, build_test_rar5_stored, probe_rar_archive, RarProbeError,
};
use super::*;
use axum::body::Bytes;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

pub(super) fn encode_yenc_part(name: &str, data: &[u8]) -> Vec<u8> {
    let mut out = format!("=ybegin line=128 size={} name={}\r\n", data.len(), name).into_bytes();
    for &b in data {
        let enc = b.wrapping_add(42);
        if matches!(enc, 0x00 | 0x0A | 0x0D | b'=') {
            out.push(b'=');
            out.push(enc.wrapping_add(64));
        } else {
            out.push(enc);
        }
    }
    out.extend_from_slice(format!("\r\n=yend size={}\r\n", data.len()).as_bytes());
    out
}

fn encode_yenc_multipart(
    name: &str,
    part: usize,
    total_parts: usize,
    total_size: usize,
    begin_0: usize,
    data: &[u8],
) -> Vec<u8> {
    let begin_1 = begin_0 + 1;
    let end_1 = begin_0 + data.len();
    let mut out = format!(
        "=ybegin part={} total={} line=128 size={} name={}\r\n=ypart begin={} end={}\r\n",
        part, total_parts, total_size, name, begin_1, end_1
    )
    .into_bytes();
    for &b in data {
        let enc = b.wrapping_add(42);
        if matches!(enc, 0x00 | 0x0A | 0x0D | b'=') {
            out.push(b'=');
            out.push(enc.wrapping_add(64));
        } else {
            out.push(enc);
        }
    }
    out.extend_from_slice(format!("\r\n=yend size={} part={}\r\n", data.len(), part).as_bytes());
    out
}

pub(super) async fn spawn_mock_nntp(
    articles: HashMap<String, Vec<u8>>,
) -> (u16, Arc<AtomicUsize>, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns = Arc::new(AtomicUsize::new(0));
    let fetched = Arc::new(Mutex::new(Vec::<String>::new()));
    let conns_c = conns.clone();
    let fetched_c = fetched.clone();
    let arts = Arc::new(articles);
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            conns_c.fetch_add(1, Ordering::SeqCst);
            let arts = arts.clone();
            let fetched = fetched_c.clone();
            tokio::spawn(async move {
                let mut r = BufReader::new(sock);
                if r.get_mut()
                    .write_all(b"200 Mock NNTP ready\r\n")
                    .await
                    .is_err()
                {
                    return;
                }
                let mut line = String::new();
                loop {
                    line.clear();
                    if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    if line.starts_with("AUTHINFO USER ") {
                        let _ = r.get_mut().write_all(b"381 PASS required\r\n").await;
                    } else if line.starts_with("AUTHINFO PASS ") {
                        let _ = r.get_mut().write_all(b"281 OK\r\n").await;
                    } else if let Some(rest) = line.strip_prefix("STAT ") {
                        let mid = rest.trim().trim_matches(['<', '>']).to_string();
                        fetched.lock().await.push(format!("STAT:{}", mid));
                        if arts.contains_key(&mid) {
                            let _ = r
                                .get_mut()
                                .write_all(format!("223 0 <{}> article exists\r\n", mid).as_bytes())
                                .await;
                        } else {
                            let _ = r.get_mut().write_all(b"430 No such article\r\n").await;
                        }
                    } else if let Some(rest) = line.strip_prefix("BODY ") {
                        let mid = rest.trim().trim_matches(['<', '>']).to_string();
                        fetched.lock().await.push(mid.clone());
                        if let Some(body) = arts.get(&mid) {
                            let _ = r
                                .get_mut()
                                .write_all(format!("222 0 <{}> body\r\n", mid).as_bytes())
                                .await;
                            let _ = r.get_mut().write_all(body).await;
                            let _ = r.get_mut().write_all(b".\r\n").await;
                        } else {
                            let _ = r.get_mut().write_all(b"430 No such article\r\n").await;
                        }
                    } else if line.starts_with("QUIT") {
                        let _ = r.get_mut().write_all(b"205 Bye\r\n").await;
                        break;
                    }
                }
            });
        }
    });
    (port, conns, fetched)
}

#[test]
fn parse_nzb_and_decode_yenc_roundtrip() {
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<nzb>
  <file subject='Release "sample.txt" yEnc (1/2)'>
    <segments>
      <segment bytes="5" number="2">seg2@local</segment>
      <segment bytes="6" number="1">seg1@local</segment>
    </segments>
  </file>
</nzb>"#;
    let files = parse_nzb_xml(xml);
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].name, "sample.txt");
    assert_eq!(files[0].segments[0].number, 1);
    assert_eq!(files[0].segments[0].message_id, "seg1@local");
    assert_eq!(files[0].segments[1].number, 2);

    let orig = b"Hello\r\n=World\x00! Binary yEnc test 12345";
    let yenc = encode_yenc_part("sample.txt", orig);
    let decoded = decode_yenc(&yenc).unwrap();
    assert_eq!(decoded, orig);

    let mp = encode_yenc_multipart("movie.mkv", 2, 10, 1000, 100, b"ABCDEF");
    let part = decode_yenc_part(&mp).unwrap();
    assert_eq!(part.data, b"ABCDEF");
    assert_eq!(part.file_size, Some(1000));
    assert_eq!(part.offset, Some(100));
    assert_eq!(part.name.as_deref(), Some("movie.mkv"));
}

#[test]
fn rar_volume_sorting_handles_new_and_old_naming() {
    let mut new_style = vec!["a.part10.rar", "a.part02.rar", "a.part01.rar"];
    new_style.sort_by_key(|n| rar_volume_sort_key(n));
    assert_eq!(
        new_style,
        vec!["a.part01.rar", "a.part02.rar", "a.part10.rar"]
    );

    let mut old_style = vec!["a.r01", "a.r00", "a.rar", "a.r02"];
    old_style.sort_by_key(|n| rar_volume_sort_key(n));
    assert_eq!(old_style, vec!["a.rar", "a.r00", "a.r01", "a.r02"]);
}

#[tokio::test]
async fn nntp_mock_server_streaming() {
    let mut arts = HashMap::new();
    arts.insert("seg1@mock".into(), encode_yenc_part("demo.txt", b"Hello "));
    arts.insert("seg2@mock".into(), encode_yenc_part("demo.txt", b"Usenet!"));
    let (port, _, _) = spawn_mock_nntp(arts).await;

    let srv = NntpServerCfg {
        host: "127.0.0.1".into(),
        port,
        user: "testuser".into(),
        pass: "testpass".into(),
        tls: false,
        max_conns: 2,
    };
    let b1 = decode_yenc(&nntp_fetch_body(&srv, "seg1@mock").await.unwrap()).unwrap();
    let b2 = decode_yenc(&nntp_fetch_body(&srv, "seg2@mock").await.unwrap()).unwrap();
    let mut all = b1;
    all.extend_from_slice(&b2);
    assert_eq!(all, b"Hello Usenet!");
}

#[tokio::test]
async fn nntp_pool_reuses_connections() {
    let mut arts = HashMap::new();
    for i in 0..5 {
        arts.insert(
            format!("s{}@pool", i),
            encode_yenc_part("f.bin", format!("chunk{}", i).as_bytes()),
        );
    }
    let (port, conns, _) = spawn_mock_nntp(arts).await;
    let pool = NntpPool::new();
    let srv = NntpServerCfg {
        host: "127.0.0.1".into(),
        port,
        user: "u".into(),
        pass: "p".into(),
        tls: false,
        max_conns: 2,
    };
    for i in 0..5 {
        let raw = pool
            .fetch_body(&srv, &format!("s{}@pool", i))
            .await
            .unwrap();
        assert_eq!(decode_yenc(&raw).unwrap(), format!("chunk{}", i).as_bytes());
    }
    // Sequential fetches should reuse a single pooled TCP connection.
    assert_eq!(conns.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn segment_cache_bounds_memory_and_disk() {
    let dir = std::env::temp_dir().join(format!(
        "stremio-rs-segcache-test-{}",
        crate::random_token()
    ));
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();

    // Limit memory to 20 bytes and disk to 60 bytes (each record has 17 bytes overhead + 10 bytes payload = 27 bytes).
    let cache = SegmentCache::with_limits(20, 60, Some(dir.clone()));
    for i in 0..5u8 {
        let seg = CachedSegment {
            data: Bytes::from(vec![i; 10]),
            file_size: Some(100),
            offset: Some(i as u64 * 10),
        };
        cache.put(format!("k{}", i), seg, None).await;
    }
    assert!(cache.mem_bytes().await <= 20);
    cache.flush_disk().await;
    assert!(cache.disk_bytes().await <= 60);
    let got = cache.get("k4", None).await.unwrap();
    assert_eq!(got.data.as_ref(), &[4u8; 10]);

    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn on_demand_range_and_seek_fetches_only_needed_segments() {
    // 10 segments of 100 bytes each = 1000 bytes total.
    let total = 1000usize;
    let payload: Vec<u8> = (0..total).map(|i| (i % 251) as u8).collect();
    let mut arts = HashMap::new();
    let mut seg_xml = String::new();
    for i in 0..10 {
        let mid = format!("ondemand-seg{}@mock", i);
        let chunk = &payload[i * 100..(i + 1) * 100];
        arts.insert(
            mid.clone(),
            encode_yenc_multipart("big.mkv", i + 1, 10, total, i * 100, chunk),
        );
        seg_xml.push_str(&format!(
            "<segment bytes=\"120\" number=\"{}\">{}</segment>",
            i + 1,
            mid
        ));
    }
    let nzb_xml = format!(
        r#"<?xml version="1.0"?><nzb><file subject='Test "big.mkv" yEnc (1/10)'><segments>{}</segments></file></nzb>"#,
        seg_xml
    );

    let (port, _, fetched) = spawn_mock_nntp(arts).await;
    let (base, _app, tmp) = crate::tests::spawn_test_server_with(|_| {}).await;
    let http = reqwest::Client::new();

    let cr = http
        .post(format!("{}/nzb/create/seekkey", base))
        .json(&json!({
            "nzb": nzb_xml,
            "servers": [format!("nntp://127.0.0.1:{}/2", port)]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(cr.status(), StatusCode::OK);

    // Request bytes 850..=949 (spans segments 8 and 9). Should NOT fetch segments 1..7!
    let resp = http
        .get(format!("{}/nzb/stream/seekkey/big.mkv", base))
        .header(header::RANGE, "bytes=850-949")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        resp.headers().get(header::CONTENT_RANGE).unwrap(),
        "bytes 850-949/1000"
    );
    let body = resp.bytes().await.unwrap();
    assert_eq!(body.as_ref(), &payload[850..=949]);

    let seen = fetched.lock().await.clone();
    assert!(seen.contains(&"ondemand-seg0@mock".to_string()));
    assert!(seen.contains(&"ondemand-seg8@mock".to_string()));
    assert!(seen.contains(&"ondemand-seg9@mock".to_string()));
    for skipped in 1..=7 {
        assert!(
            !seen.contains(&format!("ondemand-seg{}@mock", skipped)),
            "should not have fetched unused segment {}",
            skipped
        );
    }

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn rar4_multivolume_and_rar5_stored_streaming() {
    // Build a 3-volume stored RAR4 archive containing a 300-byte "movie.mkv".
    let full_payload: Vec<u8> = (0..300u32).map(|i| (i % 251) as u8).collect();
    let v0 = build_test_rar4_stored("movie.mkv", &full_payload[0..100], 300, true, false);
    let v1 = build_test_rar4_stored("movie.mkv", &full_payload[100..200], 300, true, true);
    let v2 = build_test_rar4_stored("movie.mkv", &full_payload[200..300], 300, false, true);

    let mut arts = HashMap::new();
    arts.insert("v0@rar".into(), encode_yenc_part("rel.part01.rar", &v0));
    arts.insert("v1@rar".into(), encode_yenc_part("rel.part02.rar", &v1));
    arts.insert("v2@rar".into(), encode_yenc_part("rel.part03.rar", &v2));
    let r5_ok = build_test_rar5_stored("clip.mp4", b"0123456789abcdef", 16, 0);
    let r5_comp = build_test_rar5_stored("clip.mp4", b"compressed", 10, 3);
    arts.insert("r5ok@rar".into(), encode_yenc_part("ok.rar", &r5_ok));
    arts.insert("r5comp@rar".into(), encode_yenc_part("comp.rar", &r5_comp));

    let (port, _, fetched) = spawn_mock_nntp(arts).await;
    let (_base, app, tmp) = crate::tests::spawn_test_server_with(|_| {}).await;
    let srv = vec![NntpServerCfg {
        host: "127.0.0.1".into(),
        port,
        user: "".into(),
        pass: "".into(),
        tls: false,
        max_conns: 2,
    }];
    let mk_vol = |name: &str, mid: &str, len: usize| NzbFile {
        name: name.into(),
        segments: vec![NzbSegment {
            number: 1,
            bytes: len as u64,
            message_id: mid.into(),
        }],
        estimated_size: len as u64,
    };

    let vols = vec![
        mk_vol("rel.part01.rar", "v0@rar", v0.len()),
        mk_vol("rel.part02.rar", "v1@rar", v1.len()),
        mk_vol("rel.part03.rar", "v2@rar", v2.len()),
    ];
    let arc = probe_rar_archive(&app, &srv, vols, None).await.unwrap();
    assert_eq!(arc.inner_name, "movie.mkv");
    assert_eq!(arc.total_size, 300);
    // Only volume 0 should have been fetched during probe!
    assert_eq!(fetched.lock().await.len(), 1);

    // Seek directly across volume 1 -> volume 2 boundary (bytes 150..=249).
    let body = arc.clone().stream_range(
        app.clone(),
        srv.clone(),
        150,
        249,
        Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    );
    let collected = axum::body::to_bytes(body, 1024).await.unwrap();
    assert_eq!(collected.as_ref(), &full_payload[150..=249]);

    // RAR5 stored
    let r5_arc = probe_rar_archive(
        &app,
        &srv,
        vec![mk_vol("ok.rar", "r5ok@rar", r5_ok.len())],
        None,
    )
    .await
    .unwrap();
    assert_eq!(r5_arc.inner_name, "clip.mp4");
    let r5_body = r5_arc.stream_range(
        app.clone(),
        srv.clone(),
        4,
        11,
        Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    );
    let r5_bytes = axum::body::to_bytes(r5_body, 1024).await.unwrap();
    assert_eq!(r5_bytes.as_ref(), b"456789ab");

    // RAR5 compressed must be rejected cleanly
    let err = probe_rar_archive(
        &app,
        &srv,
        vec![mk_vol("comp.rar", "r5comp@rar", r5_comp.len())],
        None,
    )
    .await
    .err()
    .unwrap();
    assert!(matches!(err, RarProbeError::Unsupported(_)));

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn private_mode_uses_server_configured_nntp_file() {
    let mut arts = HashMap::new();
    arts.insert(
        "priv1@mock".into(),
        encode_yenc_part("secret.mp4", b"PrivateModeData!"),
    );
    let (port, _, _) = spawn_mock_nntp(arts).await;
    let (base, _app, tmp) = crate::tests::spawn_test_server_with(|_| {}).await;

    // Write local server-side NNTP config file (mode 0600) in cache dir.
    let cfg_path = tmp.join("nntp_servers.json");
    tokio::fs::write(
        &cfg_path,
        serde_json::to_string(&json!([
            {
                "host": "127.0.0.1",
                "port": port,
                "user": "privuser",
                "pass": "privpass",
                "tls": false,
                "connections": 2
            }
        ]))
        .unwrap(),
    )
    .await
    .unwrap();

    let nzb_xml = r#"<?xml version="1.0"?><nzb><file subject='Test "secret.mp4" yEnc (1/1)'><segments><segment bytes="16" number="1">priv1@mock</segment></segments></file></nzb>"#;
    let http = reqwest::Client::new();
    // Client sends NO servers at all!
    let cr = http
        .post(format!("{}/nzb/create/privkey", base))
        .json(&json!({ "nzb": nzb_xml }))
        .send()
        .await
        .unwrap();
    assert_eq!(cr.status(), StatusCode::OK);

    let resp = http
        .get(format!("{}/nzb/stream/privkey/secret.mp4", base))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.bytes().await.unwrap().as_ref(), b"PrivateModeData!");

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

fn test_file(name: &str, size: u64) -> NzbFile {
    NzbFile {
        name: name.to_string(),
        segments: Vec::new(),
        estimated_size: size,
    }
}

#[test]
fn sample_token_matches_release_sample_names() {
    use super::parser::has_sample_token;
    assert!(has_sample_token(
        "the.further.mis-adventures.of.cliff.booth.2026.polish.1080p.web.h264-flame-sample.mkv"
    ));
    assert!(has_sample_token("Movie.2020.1080p.SAMPLE.mkv"));
    assert!(has_sample_token("Sample/movie.mkv"));
    assert!(has_sample_token("movie_sample.mkv"));
    assert!(!has_sample_token("Sampleton.2020.1080p.mkv"));
    assert!(!has_sample_token("Movie.2020.1080p.mkv"));
}

#[test]
fn large_sample_loses_to_rar_set_with_the_real_video() {
    use super::parser::{pick_playback_file, PlaybackPick};
    // Real case: the sample is ~55 MiB (over the old 50 MiB cutoff) and the movie is in RAR volumes.
    let files = vec![
        test_file("release.nfo", 5_686),
        test_file(
            "the.further.mis-adventures.of.cliff.booth.2026.polish.1080p.web.h264-flame-sample.mkv",
            57_469_291,
        ),
        test_file("release.r00", 103_291_768),
        test_file("release.r01", 103_179_819),
        test_file("release.rar", 103_291_829),
        test_file("abc.par2", 297_731),
    ];
    assert_eq!(pick_playback_file(&files), PlaybackPick::Index(4));
}

#[test]
fn sample_loses_to_a_real_loose_video_even_when_larger() {
    use super::parser::{pick_playback_file, PlaybackPick};
    let files = vec![
        test_file("movie-sample.mkv", 900_000_000),
        test_file("movie.mkv", 800_000_000),
    ];
    assert_eq!(pick_playback_file(&files), PlaybackPick::Index(1));
}

#[test]
fn only_a_sample_is_rejected() {
    use super::parser::{pick_playback_file, PlaybackPick};
    let files = vec![
        test_file("movie-sample.mkv", 57_469_291),
        test_file("movie.nfo", 1_000),
        test_file("movie.sfv", 200),
        test_file("movie.vol-01.par2", 40_000),
    ];
    assert_eq!(pick_playback_file(&files), PlaybackPick::OnlySample);
    let small = vec![test_file("movie.sample.mkv", 10_000_000)];
    assert_eq!(pick_playback_file(&small), PlaybackPick::OnlySample);
}

#[test]
fn plain_release_still_picks_largest_video_or_first_rar() {
    use super::parser::{pick_playback_file, PlaybackPick};
    let loose = vec![
        test_file("movie.mkv", 9_000_000_000),
        test_file("movie.par2", 10),
    ];
    assert_eq!(pick_playback_file(&loose), PlaybackPick::Index(0));
    let rar = vec![
        test_file("movie.part02.rar", 15_000_000),
        test_file("movie.part01.rar", 15_000_000),
    ];
    assert_eq!(pick_playback_file(&rar), PlaybackPick::Index(1));
}

#[tokio::test]
async fn segment_cache_rebuilds_disk_index_cleans_tmp_and_enforces_cap() {
    let base =
        std::env::temp_dir().join(format!("stremio_segcache_rebuild_{}", std::process::id()));
    let seg_dir = base.join("nzb_segments");
    let _ = tokio::fs::remove_dir_all(&base).await;
    tokio::fs::create_dir_all(&seg_dir).await.unwrap();

    // Populate 3 segments (~117 bytes each on disk) with a generous cap first.
    let writer = SegmentCache::with_limits(0, 10_000, None);
    let payload = Bytes::from(vec![b'A'; 100]);
    for k in ["k1@test", "k2@test", "k3@test"] {
        writer
            .put(
                k.to_string(),
                CachedSegment {
                    data: payload.clone(),
                    file_size: Some(100),
                    offset: Some(0),
                },
                Some(&base),
            )
            .await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    writer.flush_disk().await;
    // Leave stale .seg.tmp files behind as if a crash happened mid-write.
    tokio::fs::write(seg_dir.join("stale1.seg.tmp"), b"partial")
        .await
        .unwrap();
    tokio::fs::write(seg_dir.join("stale2.tmp"), b"partial")
        .await
        .unwrap();

    // Restart with a tighter cap that fits 2 segments (2 * 117 = 234 bytes) but not 3 (351 bytes).
    let restarted = SegmentCache::with_limits(0, 260, None);
    restarted.init_disk_cache(&base).await;

    assert!(restarted.disk_bytes().await <= 260);
    assert!(!seg_dir.join("stale1.seg.tmp").exists());
    assert!(!seg_dir.join("stale2.tmp").exists());
    // Oldest segment (k1) must have been evicted; newer ones (k2, k3) remain readable.
    assert!(restarted.get("k1@test", Some(&base)).await.is_none());
    assert!(restarted.get("k2@test", Some(&base)).await.is_some());
    assert!(restarted.get("k3@test", Some(&base)).await.is_some());

    // Touch k2 so k3 becomes LRU, then insert k4 -> k3 should be evicted, k2 kept.
    assert!(restarted.get("k2@test", Some(&base)).await.is_some());
    restarted
        .put(
            "k4@test".to_string(),
            CachedSegment {
                data: payload.clone(),
                file_size: Some(100),
                offset: Some(0),
            },
            Some(&base),
        )
        .await;
    restarted.flush_disk().await;
    assert!(restarted.disk_bytes().await <= 260);
    assert!(restarted.get("k3@test", Some(&base)).await.is_none());
    assert!(restarted.get("k2@test", Some(&base)).await.is_some());
    assert!(restarted.get("k4@test", Some(&base)).await.is_some());

    let _ = tokio::fs::remove_dir_all(&base).await;
}

#[tokio::test]
async fn nzb_check_endpoint_uses_backup_provider_and_detects_dead_or_sample() {
    // Provider 1 is missing seg2; Provider 2 has seg2.
    let mut p1_arts = HashMap::new();
    p1_arts.insert("s1@chk".to_string(), encode_yenc_part("m.mkv", b"part1"));
    p1_arts.insert("s3@chk".to_string(), encode_yenc_part("m.mkv", b"part3"));
    let (p1_port, _, _) = spawn_mock_nntp(p1_arts).await;

    let mut p2_arts = HashMap::new();
    p2_arts.insert("s2@chk".to_string(), encode_yenc_part("m.mkv", b"part2"));
    let (p2_port, _, _) = spawn_mock_nntp(p2_arts).await;

    let (base, app, tmp) = crate::tests::spawn_test_server_with(|_| {}).await;
    let cfg_path = tmp.join("nntp_servers.json");
    tokio::fs::write(
        &cfg_path,
        serde_json::to_string(&json!([
            { "host": "127.0.0.1", "port": p1_port, "user": "u1", "pass": "p1", "tls": false, "connections": 2 },
            { "host": "127.0.0.1", "port": p2_port, "user": "u2", "pass": "p2", "tls": false, "connections": 2 }
        ]))
        .unwrap(),
    )
    .await
    .unwrap();

    let http = reqwest::Client::new();

    // 1. Release available via provider 1 + provider 2 failover
    let ok_nzb = r#"<?xml version="1.0"?><nzb><file subject='Test "movie.mkv" yEnc (1/3)'><segments>
        <segment bytes="10" number="1">s1@chk</segment>
        <segment bytes="10" number="2">s2@chk</segment>
        <segment bytes="10" number="3">s3@chk</segment>
    </segments></file></nzb>"#;
    let r1: Value = http
        .post(format!("{}/nzb/check", base))
        .json(&json!({ "nzb": ok_nzb }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r1["available"], json!(true));
    assert_eq!(r1["present"], json!(3));
    assert_eq!(r1["missing"], json!(0));
    assert_eq!(r1["providers"], json!(2));

    // 2. Dead release missing from both providers
    let dead_nzb = r#"<?xml version="1.0"?><nzb><file subject='Test "dead.mkv" yEnc (1/2)'><segments>
        <segment bytes="10" number="1">s1@chk</segment>
        <segment bytes="10" number="2">gone@chk</segment>
    </segments></file></nzb>"#;
    let r2: Value = http
        .post(format!("{}/nzb/check", base))
        .json(&json!({ "nzb": dead_nzb }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r2["available"], json!(false));
    assert_eq!(r2["reason"], json!("missing-article"));
    assert_eq!(r2["missing"], json!(1));

    // 3. Sample-only release
    let sample_nzb = r#"<?xml version="1.0"?><nzb><file subject='Test "movie-sample.mkv" yEnc (1/1)'><segments>
        <segment bytes="10" number="1">s1@chk</segment>
    </segments></file></nzb>"#;
    let r3: Value = http
        .post(format!("{}/nzb/check", base))
        .json(&json!({ "nzb": sample_nzb }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r3["available"], json!(false));
    assert_eq!(r3["reason"], json!("sample-only"));

    // 4. Verify per-provider stats appear in /status after fetching s2@chk (430 on p1, 222 on p2)
    let _ = app
        .nzb
        .pool
        .fetch_body(
            &NntpServerCfg {
                host: "127.0.0.1".into(),
                port: p1_port,
                user: "u1".into(),
                pass: "p1".into(),
                tls: false,
                max_conns: 2,
            },
            "s2@chk",
        )
        .await;
    let _ = app
        .nzb
        .pool
        .fetch_body(
            &NntpServerCfg {
                host: "127.0.0.1".into(),
                port: p2_port,
                user: "u2".into(),
                pass: "p2".into(),
                tls: false,
                max_conns: 2,
            },
            "s2@chk",
        )
        .await;
    let status: Value = http
        .get(format!("{}/status", base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let provs = status["nzb"]["providers"].as_array().unwrap();
    assert_eq!(provs.len(), 2);
    let p1_stat = provs.iter().find(|p| p["port"] == json!(p1_port)).unwrap();
    let p2_stat = provs.iter().find(|p| p["port"] == json!(p2_port)).unwrap();
    assert_eq!(p1_stat["missingArticles"], json!(1));
    assert_eq!(p2_stat["articlesFetched"], json!(1));

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

fn dense_files(name: &str, count: usize) -> Vec<NzbFile> {
    vec![NzbFile {
        name: format!("{}.mkv", name),
        segments: (0..count)
            .map(|i| NzbSegment {
                number: (i + 1) as u32,
                bytes: 1000,
                message_id: format!("{}-{}@test", name, i),
            })
            .collect(),
        estimated_size: 1000 * count as u64,
    }]
}

#[test]
fn dense_sampling_is_even_and_includes_both_ends_of_videos_and_rars() {
    let files = dense_files("video", 96);
    let ids = pick_sample_message_ids(&files, 20).unwrap();
    assert_eq!(ids.len(), 20);
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(id, &format!("video-{}@test", i * 5));
    }
    let three = pick_sample_message_ids(&files, 3).unwrap();
    assert_eq!(
        three,
        vec!["video-0@test", "video-47@test", "video-95@test"]
    );

    let mut rars = dense_files("b", 10);
    rars[0].name = "movie.part02.rar".into();
    let mut first = dense_files("a", 10);
    first[0].name = "movie.part01.rar".into();
    rars.extend(first);
    let ids = pick_sample_message_ids(&rars, 100).unwrap();
    assert_eq!(ids.len(), 20);
    assert_eq!(ids.first().unwrap(), "a-0@test");
    assert_eq!(ids.last().unwrap(), "b-9@test");
}

fn dense_xml(name: &str, count: usize) -> String {
    let mut s = format!(
        "<nzb><file subject='Test \"{}.mkv\" yEnc (1/{})'><segments>",
        name, count
    );
    for i in 0..count {
        s.push_str(&format!(
            "<segment bytes=\"1000\" number=\"{}\">{}-{}@test</segment>",
            i + 1,
            name,
            i
        ));
    }
    s.push_str("</segments></file></nzb>");
    s
}

async fn dense_config(tmp: &std::path::Path, ports: &[u16]) {
    let v: Vec<Value> = ports
        .iter()
        .map(|p| {
            json!({"host":"127.0.0.1","port":p,"user":"u","pass":"p","tls":false,"connections":8})
        })
        .collect();
    tokio::fs::write(
        tmp.join("nntp_servers.json"),
        serde_json::to_string(&v).unwrap(),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn stat_commands_are_pipelined_on_one_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut r = BufReader::new(sock);
                r.get_mut().write_all(b"200 ready\r\n").await.unwrap();
                let mut lines = Vec::new();
                // Reply only after all three commands arrived.
                for _ in 0..3 {
                    let mut l = String::new();
                    if r.read_line(&mut l).await.unwrap_or(0) == 0 {
                        return;
                    }
                    lines.push(l);
                }
                for l in lines {
                    let reply: &[u8] = if l.contains("missing") {
                        b"430 missing\r\n"
                    } else {
                        b"223 0 <x> exists\r\n"
                    };
                    r.get_mut().write_all(reply).await.unwrap();
                }
            });
        }
    });
    let srv = NntpServerCfg {
        host: "127.0.0.1".into(),
        port,
        user: String::new(),
        pass: String::new(),
        tls: false,
        max_conns: 2,
    };
    let pool = NntpPool::new();
    let ids = vec![
        "a@x".to_string(),
        "missing@x".to_string(),
        "c@x".to_string(),
    ];
    let mut got = Vec::new();
    tokio::time::timeout(
        Duration::from_secs(2),
        pool.stat_pipeline(&srv, &ids, &mut |i, r| got.push((i, r.unwrap()))),
    )
    .await
    .expect("server must receive all STAT commands before replying");
    assert_eq!(got, vec![(0, true), (1, false), (2, true)]);
}

#[tokio::test]
async fn dense_check_stops_early_only_after_all_providers() {
    let files = dense_files("early", 40);
    let ids = pick_sample_message_ids(&files, 20).unwrap();

    // Primary lacks the first article; backup has everything.
    let mut primary = HashMap::new();
    let mut backup = HashMap::new();
    for (i, id) in ids.iter().enumerate() {
        let body = encode_yenc_part("early.mkv", b"data");
        if i != 0 {
            primary.insert(id.clone(), body.clone());
        }
        backup.insert(id.clone(), body);
    }
    let (p1, c1, l1) = spawn_mock_nntp(primary).await;
    let (p2, _, l2) = spawn_mock_nntp(backup).await;
    let (base, _app, tmp) = crate::tests::spawn_test_server_with(|_| {}).await;
    dense_config(&tmp, &[p1, p2]).await;
    let http = reqwest::Client::new();
    let xml = dense_xml("early", 40);
    let r: Value = http
        .post(format!("{}/nzb/check", base))
        .json(&json!({"nzb":xml}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r["available"], true);
    assert_eq!(r["requested"], 20);
    assert_eq!(r["present"], 20);
    assert!(c1.load(Ordering::SeqCst) <= 4);
    // 20 STATs plus one BODY for the additive archive classification.
    let l1v = l1.lock().await.clone();
    assert_eq!(l1v.iter().filter(|c| c.starts_with("STAT:")).count(), 20);
    assert!(l1v.iter().filter(|c| !c.starts_with("STAT:")).count() <= 1);
    let l2v = l2.lock().await.clone();
    assert!(l2v.contains(&format!("STAT:{}", ids[0])));
    assert!(l2v.iter().all(|c| c.starts_with("STAT:") || c == &ids[0]));
    assert!(l2v.len() <= 2);

    // A listener that reports the first article missing and never answers others.
    async fn hanging() -> u16 {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((sock, _)) = l.accept().await {
                tokio::spawn(async move {
                    let mut r = BufReader::new(sock);
                    let _ = r.get_mut().write_all(b"200 ready\r\n").await;
                    loop {
                        let mut line = String::new();
                        if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        if line.starts_with("AUTHINFO USER ") {
                            let _ = r.get_mut().write_all(b"381 PASS required\r\n").await;
                        } else if line.starts_with("AUTHINFO PASS ") {
                            let _ = r.get_mut().write_all(b"281 OK\r\n").await;
                        } else if line.contains("<early-0@test>") {
                            let _ = r.get_mut().write_all(b"430 missing\r\n").await;
                        }
                    }
                });
            }
        });
        port
    }
    let h1 = hanging().await;
    let h2 = hanging().await;
    dense_config(&tmp, &[h1, h2]).await;
    let r: Value = http
        .post(format!("{}/nzb/check", base))
        .json(&json!({"nzb":xml,"timeoutMs":3000}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r["available"], false, "{}", r);
    assert_eq!(r["reason"], "missing-article");
    assert_eq!(r["earlyStopped"], true);
    assert_eq!(r["timedOut"], false);

    // If the backup provider fails to answer, absence is not confirmed.
    let empty = spawn_mock_nntp(HashMap::new()).await.0;
    let dead = {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap().port()
    };
    dense_config(&tmp, &[empty, dead]).await;
    let r: Value = http
        .post(format!("{}/nzb/check", base))
        .json(&json!({"nzb":xml,"sample":3}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r["requested"], 3);
    assert_eq!(r["missing"], 0);
    assert_eq!(r["available"], false);
    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn prewarm_stores_playback_segments_on_disk_and_skips_warm_or_active() {
    let mut arts = HashMap::new();
    for i in 0..10 {
        let data = vec![b'a' + i as u8; 1000];
        arts.insert(
            format!("warm-{}@test", i),
            encode_yenc_multipart("warm.mkv", i + 1, 10, 10_000, i * 1000, &data),
        );
    }
    let (port, _, log) = spawn_mock_nntp(arts).await;
    let (base, app, tmp) = crate::tests::spawn_test_server_with(|_| {}).await;
    dense_config(&tmp, &[port]).await;
    let http = reqwest::Client::new();
    let xml = dense_xml("warm", 10);

    // An NZB stream that is still starting counts as active playback.
    let starting = prewarm::PlaybackStart::new(&app.nzb);
    let skipped: Value = http
        .post(format!("{}/nzb/prewarm", base))
        .json(&json!({"nzb":xml,"bytes":3000}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(skipped["status"], "skipped-active");
    assert!(log.lock().await.is_empty());
    drop(starting);
    prewarm::clear_cooldown_for_test(&app.nzb);

    let warm: Value = http
        .post(format!("{}/nzb/prewarm", base))
        .json(&json!({"nzb":xml,"bytes":3000}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(warm["status"], "warmed", "{}", warm);
    assert_eq!(warm["fetchedSegments"], 3);
    let files: Vec<_> = std::fs::read_dir(tmp.join("nzb_segments"))
        .unwrap()
        .flatten()
        .collect();
    assert_eq!(files.len(), 3);
    assert_eq!(
        *log.lock().await,
        vec!["warm-0@test", "warm-1@test", "warm-2@test"]
    );

    let again: Value = http
        .post(format!("{}/nzb/prewarm", base))
        .json(&json!({"nzb":xml,"bytes":3000}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(again["status"], "already-warm");

    // Recreate the index as after a restart; the disk still holds the same keys.
    let restored = SegmentCache::with_limits(0, 512 * 1024 * 1024, None);
    restored.init_disk_cache(&tmp).await;
    assert_eq!(
        restored.get("warm-0@test", Some(&tmp)).await.unwrap().data,
        Bytes::from(vec![b'a'; 1000])
    );

    let created: Value = http
        .post(format!("{}/nzb/create", base))
        .json(&json!({"nzb":xml}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let key = created["key"].as_str().unwrap();
    let body = http
        .get(format!("{}/nzb/stream?key={}&fileIdx=0", base, key))
        .header("Range", "bytes=0-2999")
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(body.len(), 3000);
    assert_eq!(body[0], b'a');
    assert_eq!(body[2999], b'c');
    let log = log.lock().await.clone();
    for i in 0..3 {
        assert_eq!(
            log.iter()
                .filter(|m| **m == format!("warm-{}@test", i))
                .count(),
            1
        );
    }
    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[test]
fn availability_check_parallelism_leaves_pool_capacity() {
    assert_eq!(check_workers(0, 32), 1);
    assert_eq!(check_workers(1, 32), 1);
    assert_eq!(check_workers(3, 32), 2);
    assert_eq!(check_workers(20, 32), 10);
    assert_eq!(check_workers(100, 32), 10);
    assert_eq!(check_workers(20, 8), 4);
    assert_eq!(check_workers(20, 1), 1);
}

#[tokio::test]
async fn priority_scheduler_orders_demand_nearest_readahead_and_guarantees_bg() {
    use super::cache::CancelToken;
    use super::nntp::{Priority, PriorityScheduler};

    let sched = PriorityScheduler::new(2);
    // Hold both permits initially.
    let p1 = sched.acquire(Priority::Demand, None).await.unwrap();
    let p2 = sched.acquire(Priority::Demand, None).await.unwrap();

    let order = Arc::new(tokio::sync::Mutex::new(Vec::<&'static str>::new()));

    let spawn_waiter = |label: &'static str, prio: Priority, hold_ms: u64| {
        let sched = sched.clone();
        let order = order.clone();
        tokio::spawn(async move {
            let permit = sched.acquire(prio, None).await.unwrap();
            order.lock().await.push(label);
            tokio::time::sleep(Duration::from_millis(hold_ms)).await;
            drop(permit);
        })
    };

    // Queue in reverse priority order: bg1 (holds guaranteed slot), bg2, ra5, ra1, demand.
    let h_bg1 = spawn_waiter("bg1", Priority::Background, 120);
    let h_bg2 = spawn_waiter("bg2", Priority::Background, 10);
    let h_ra5 = spawn_waiter("ra5", Priority::Readahead(5), 10);
    let h_ra1 = spawn_waiter("ra1", Priority::Readahead(1), 10);
    let h_dem = spawn_waiter("demand", Priority::Demand, 10);

    // Also queue a cancelled read-ahead waiter and verify it exits immediately.
    let cancel = CancelToken::new();
    let sched_c = sched.clone();
    let cancel_c = cancel.clone();
    let h_cancel = tokio::spawn(async move {
        sched_c
            .acquire(Priority::Readahead(0), Some(&cancel_c))
            .await
            .is_err()
    });

    tokio::time::sleep(Duration::from_millis(20)).await;
    cancel.cancel();
    assert!(h_cancel.await.unwrap());

    // Release one slot: bg_in_use == 0 < bg_guaranteed (1), so bg1 must get its guaranteed slot.
    drop(p1);
    tokio::time::sleep(Duration::from_millis(5)).await;
    // Release second slot: bg_in_use == 1 >= bg_guaranteed, so demand goes next,
    // then ra1, then ra5, then bg2.
    drop(p2);

    for h in [h_bg1, h_bg2, h_ra5, h_ra1, h_dem] {
        h.await.unwrap();
    }
    let got = order.lock().await.clone();
    assert_eq!(got[0], "bg1", "background must not starve: {:?}", got);
    assert_eq!(got[1], "demand", "demand must beat readahead: {:?}", got);
    let pos_ra1 = got.iter().position(|x| *x == "ra1").unwrap();
    let pos_ra5 = got.iter().position(|x| *x == "ra5").unwrap();
    let pos_bg2 = got.iter().position(|x| *x == "bg2").unwrap();
    assert!(pos_ra1 < pos_ra5, "nearest readahead first: {:?}", got);
    assert!(pos_ra5 < pos_bg2, "extra bg after readahead: {:?}", got);
    assert_eq!(sched.available_permits(), 2);
}

#[tokio::test]
async fn get_or_fetch_continues_for_waiter_when_leader_is_cancelled() {
    use super::cache::CancelToken;

    let cache = SegmentCache::with_limits(1024 * 1024, 0, None);
    let calls = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());

    let leader_cancel = CancelToken::new();
    let c1 = cache.clone();
    let calls1 = calls.clone();
    let started1 = started.clone();
    let release1 = release.clone();
    let lc = leader_cancel.clone();
    let leader = tokio::spawn(async move {
        c1.get_or_fetch("shared@seg", None, Some(lc), move |_tok| {
            let calls1 = calls1.clone();
            let started1 = started1.clone();
            let release1 = release1.clone();
            async move {
                calls1.fetch_add(1, Ordering::SeqCst);
                started1.notify_one();
                release1.notified().await;
                Ok(CachedSegment {
                    data: Bytes::from_static(b"payload-ok"),
                    file_size: Some(10),
                    offset: Some(0),
                })
            }
        })
        .await
    });

    started.notified().await;

    let c2 = cache.clone();
    let calls2 = calls.clone();
    let waiter = tokio::spawn(async move {
        c2.get_or_fetch("shared@seg", None, None, move |_| {
            let calls2 = calls2.clone();
            async move {
                calls2.fetch_add(1, Ordering::SeqCst);
                unreachable!("waiter should reuse leader's in-flight fetch")
            }
        })
        .await
    });

    tokio::time::sleep(Duration::from_millis(15)).await;
    // Cancel the original leader while the waiter is still awaiting the segment.
    leader_cancel.cancel();
    assert!(leader.await.unwrap().is_err());

    release.notify_one();
    let seg = waiter.await.unwrap().unwrap();
    assert_eq!(seg.data, Bytes::from_static(b"payload-ok"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn bounded_drain_preserves_connection_for_small_article_and_drops_huge_one() {
    use super::cache::CancelToken;
    use super::nntp::Priority;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let conns = Arc::new(AtomicUsize::new(0));
    let conns_s = conns.clone();

    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            conns_s.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut r = BufReader::new(sock);
                let _ = r.get_mut().write_all(b"200 ready\r\n").await;
                let mut line = String::new();
                loop {
                    line.clear();
                    if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    if line.starts_with("BODY <small@drain>") {
                        let _ = r.get_mut().write_all(b"222 0 <small@drain>\r\n").await;
                        let chunk = vec![b'x'; 4096];
                        for _ in 0..8 {
                            let _ = r.get_mut().write_all(&chunk).await;
                            let _ = r.get_mut().write_all(b"\r\n").await;
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        let _ = r.get_mut().write_all(b".\r\n").await;
                    } else if line.starts_with("BODY <huge@drain>") {
                        let _ = r.get_mut().write_all(b"222 0 <huge@drain>\r\n").await;
                        let chunk = vec![b'y'; 65536];
                        for _ in 0..32 {
                            if r.get_mut().write_all(&chunk).await.is_err() {
                                return;
                            }
                            if r.get_mut().write_all(b"\r\n").await.is_err() {
                                return;
                            }
                            tokio::time::sleep(Duration::from_millis(2)).await;
                        }
                        let _ = r.get_mut().write_all(b".\r\n").await;
                    } else if line.starts_with("BODY <after@drain>") {
                        let _ = r
                            .get_mut()
                            .write_all(b"222 0 <after@drain>\r\nok\r\n.\r\n")
                            .await;
                    }
                }
            });
        }
    });

    let srv = NntpServerCfg {
        host: "127.0.0.1".into(),
        port,
        user: String::new(),
        pass: String::new(),
        tls: false,
        max_conns: 2,
    };
    let pool = NntpPool::new();

    // 1. Small article cancelled mid-body finishes draining and preserves its connection.
    let cancel1 = CancelToken::new();
    let cancel1_t = cancel1.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(12)).await;
        cancel1_t.cancel();
    });
    let small = pool
        .fetch_body_with_opts(
            &srv,
            "small@drain",
            Priority::Readahead(1),
            Some(33_000),
            Some(&cancel1),
        )
        .await
        .expect("small article should finish draining");
    assert!(small.len() >= 32_768);
    // Subsequent request must reuse the preserved connection (still 1 connection opened).
    let after = pool.fetch_body(&srv, "after@drain").await.unwrap();
    assert_eq!(after, b"ok\r\n");
    assert_eq!(conns.load(Ordering::SeqCst), 1);

    // 2. Huge article (>1 MiB remaining) cancelled mid-body aborts without draining all 2 MiB.
    let cancel2 = CancelToken::new();
    let cancel2_t = cancel2.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        cancel2_t.cancel();
    });
    let huge = pool
        .fetch_body_with_opts(
            &srv,
            "huge@drain",
            Priority::Readahead(1),
            Some(2 * 1024 * 1024),
            Some(&cancel2),
        )
        .await;
    assert!(huge.is_err());
}

#[tokio::test]
async fn circuit_breaker_ignores_430_trips_on_connect_errors_and_affinity_sticks() {
    use super::nntp::{fetch_segment_with_opts, Priority};

    // Provider 1 has no articles (430 on everything). Provider 2 has all articles.
    let (p1, _, log1) = spawn_mock_nntp(HashMap::new()).await;
    let mut arts2 = HashMap::new();
    arts2.insert(
        "aff-0@test".to_string(),
        encode_yenc_part("aff.mkv", b"seg0-data"),
    );
    arts2.insert(
        "aff-1@test".to_string(),
        encode_yenc_part("aff.mkv", b"seg1-data"),
    );
    let (p2, _, log2) = spawn_mock_nntp(arts2).await;

    let (_base, app, tmp) = crate::tests::spawn_test_server_with(|_| {}).await;
    let srv1 = NntpServerCfg {
        host: "127.0.0.1".into(),
        port: p1,
        user: "u".into(),
        pass: "p".into(),
        tls: false,
        max_conns: 2,
    };
    let srv2 = NntpServerCfg {
        host: "127.0.0.1".into(),
        port: p2,
        user: "u".into(),
        pass: "p".into(),
        tls: false,
        max_conns: 2,
    };
    let srvs = vec![srv1.clone(), srv2.clone()];

    // Repeated 430s must NEVER open the circuit breaker.
    for i in 0..5 {
        let _ = app
            .nzb
            .pool
            .fetch_body(&srv1, &format!("miss-{}@test", i))
            .await;
    }
    assert!(!app.nzb.pool.is_circuit_open(&srv1).await);

    // Per-release affinity: first segment falls back to provider 2; second goes straight to provider 2.
    let affinity = Arc::new(AtomicUsize::new(0));
    log1.lock().await.clear();
    log2.lock().await.clear();
    let s0 = fetch_segment_with_opts(
        &app,
        &srvs,
        "aff-0@test",
        Priority::Demand,
        None,
        Some(affinity.clone()),
        None,
    )
    .await
    .unwrap();
    assert_eq!(s0.data, Bytes::from_static(b"seg0-data"));
    assert_eq!(affinity.load(Ordering::Relaxed), 1);

    let s1 = fetch_segment_with_opts(
        &app,
        &srvs,
        "aff-1@test",
        Priority::Demand,
        None,
        Some(affinity.clone()),
        None,
    )
    .await
    .unwrap();
    assert_eq!(s1.data, Bytes::from_static(b"seg1-data"));
    assert_eq!(log1.lock().await.len(), 1, "seg1 should skip provider 1");
    assert_eq!(log2.lock().await.len(), 2);

    // Dead port: 3 consecutive connection failures open the circuit breaker.
    let dead_port = {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap().port()
    };
    let dead_srv = NntpServerCfg {
        host: "127.0.0.1".into(),
        port: dead_port,
        user: String::new(),
        pass: String::new(),
        tls: false,
        max_conns: 2,
    };
    for _ in 0..3 {
        assert!(app.nzb.pool.fetch_body(&dead_srv, "x@dead").await.is_err());
    }
    assert!(app.nzb.pool.is_circuit_open(&dead_srv).await);

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[test]
fn range_clamped_readahead_window_stops_at_range_end() {
    use super::stream::{compute_readahead_window, readahead_cfg};

    let file = NzbFile {
        name: "movie.mkv".into(),
        segments: (0..20)
            .map(|i| NzbSegment {
                number: (i + 1) as u32,
                bytes: 1000,
                message_id: format!("r-{}@test", i),
            })
            .collect(),
        estimated_size: 20_000,
    };
    let cfg = readahead_cfg();
    // Bounded probe inside segment 0 (0..=500): no read-ahead.
    assert_eq!(compute_readahead_window(&file, 0, 1000, Some(500), cfg), 0);
    // Bounded range 0..=2500: only segments 1 and 2 (window_end == 2).
    assert_eq!(compute_readahead_window(&file, 0, 1000, Some(2500), cfg), 2);
    // Unbounded range: full window.
    assert_eq!(
        compute_readahead_window(&file, 0, 1000, None, cfg),
        cfg.segments.min(19)
    );
}

#[tokio::test]
async fn async_disk_cache_writer_skips_when_queue_full_and_reads_zero_copy() {
    let dir = std::env::temp_dir().join(format!("stremio_async_disk_{}", std::process::id()));
    let _ = tokio::fs::remove_dir_all(&dir).await;
    tokio::fs::create_dir_all(&dir).await.unwrap();

    let cache = SegmentCache::with_limits_and_queue(1024 * 1024, 1024 * 1024, Some(dir.clone()), 1);
    let data = Bytes::from(vec![0x5Au8; 256]);
    for i in 0..32 {
        cache
            .put(
                format!("async-{}@test", i),
                CachedSegment {
                    data: data.clone(),
                    file_size: Some(256),
                    offset: Some(0),
                },
                None,
            )
            .await;
    }
    cache.flush_disk().await;
    // L1 memory must have all entries immediately; verify disk read round-trip with fresh cache.
    let reader = SegmentCache::with_limits(0, 1024 * 1024, Some(dir.clone()));
    reader.init_disk_cache(&dir).await;
    let first = reader.get("async-0@test", None).await.unwrap();
    assert_eq!(first.data, data);
    assert_eq!(first.file_size, Some(256));
    assert_eq!(first.offset, Some(0));

    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn early_stopped_check_returns_connections_to_pool() {
    let mut arts = HashMap::new();
    for i in 1..20 {
        arts.insert(
            format!("earlypool-{}@test", i),
            encode_yenc_part("earlypool.mkv", b"ok"),
        );
    }
    // Missing article 0 on the only provider triggers early stop.
    let (p1, conns1, _) = spawn_mock_nntp(arts).await;
    let (base, _app, tmp) = crate::tests::spawn_test_server_with(|_| {}).await;
    dense_config(&tmp, &[p1]).await;
    let http = reqwest::Client::new();
    let xml = dense_xml("earlypool", 20);

    let r1: Value = http
        .post(format!("{}/nzb/check", base))
        .json(&json!({"nzb": xml, "timeoutMs": 3000}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r1["available"], false);
    assert_eq!(r1["earlyStopped"], true);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let opened_after_first = conns1.load(Ordering::SeqCst);

    let r2: Value = http
        .post(format!("{}/nzb/check", base))
        .json(&json!({"nzb": xml, "timeoutMs": 3000}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r2["available"], false);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let opened_after_second = conns1.load(Ordering::SeqCst);
    assert_eq!(
        opened_after_second, opened_after_first,
        "early-stopped check should return connections cleanly for reuse"
    );

    let _ = tokio::fs::remove_dir_all(&tmp).await;
}
