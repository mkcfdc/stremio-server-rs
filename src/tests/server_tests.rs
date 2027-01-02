use crate::config::{is_non_public_ip, Config, ProxyPolicy};
use crate::hls::ProbeCache;
use crate::util::redact_urls;
use crate::*;
use axum::{
    body::Body,
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use std::net::IpAddr;
use std::path::PathBuf;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

async fn spawn_test_server() -> (String, Shared, PathBuf) {
    spawn_test_server_with(|_| {}).await
}

pub(crate) async fn spawn_test_server_with(
    f: impl FnOnce(&mut Config),
) -> (String, Shared, PathBuf) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let tmp = std::env::temp_dir().join(format!("stremio-rs-test-{}", random_token()));
    let _ = std::fs::create_dir_all(&tmp);
    let mut cfg = Config {
        bind: "127.0.0.1".into(),
        port,
        upstream: String::new(), // standalone
        cache: tmp.clone(),
        ffmpeg: "ffmpeg".into(),
        ffprobe: "ffprobe".into(),
        encoder: "libx264".into(),
        vaapi_device: "/dev/null".into(),
        hwdecode: "auto".into(),
        preset: "ultrafast".into(),
        crf: "23".into(),
        max_width: 1280,
        idle_sec: 60,
        max_transcodes: 4,
        max_body_bytes: 2 * 1024 * 1024,
        nzb_max_bytes: crate::config::DEFAULT_NZB_MAX_BYTES,
        proxy_policy: ProxyPolicy::Open,
        metrics: true,
        segment_cache_max: 0,
        segment_cache_ttl: std::time::Duration::from_secs(86400),
        bif_cache_max: 512 * 1024 * 1024,
        bif_interval_secs: 20,
    };
    f(&mut cfg);
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let relay_client = reqwest::Client::builder().build().unwrap();
    let cache_max = cfg.segment_cache_max;
    let cache_ttl = cfg.segment_cache_ttl;
    let app: Shared = Arc::new(App {
        monitor: crate::monitor::Monitor::new(&cfg),
        bif: crate::bif::BifManager::new(&cfg.cache, cfg.bif_cache_max, cfg.bif_interval_secs),
        cfg,
        jobs: Mutex::new(HashMap::new()),
        tokens: Mutex::new(HashMap::new()),
        settings: Mutex::new(settings::default_settings(&tmp)),
        client,
        relay_client: relay_client.clone(),
        torrents: None,
        casting: casting::CastingManager::new(relay_client),
        archives: archives::ArchiveManager::new(),
        disc: Arc::new(crate::disc::DiscManager::new()),
        nzb: nzb::NzbManager::new(),
        probe_cache: hls::ProbeCache::new(),
        hw_disabled: std::sync::atomic::AtomicBool::new(false),
        fs: fs::FsManager::empty(),
        ftp: ftp::FtpManager::new(),
        seg_cache: crate::hls::segcache::SegCache::open(&tmp, cache_max, cache_ttl),
        tls: Arc::new(crate::tls::TlsManager::new(
            crate::tls::TlsConfig {
                enabled: false,
                port: 0,
                user_cert: None,
                cert_endpoint: String::new(),
            },
            tmp.clone(),
        )),
    });
    let router = build_router(app.clone());
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://127.0.0.1:{}", port), app, tmp)
}

#[tokio::test]
async fn test_core_and_samples_routes() {
    let (base, _app, tmp) = spawn_test_server().await;
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();

    // /heartbeat
    let r = http
        .get(format!("{}/heartbeat", base))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: serde_json::Value = r.json().await.unwrap();
    assert_eq!(v["success"], true);

    // /settings GET + POST + persistence
    let r = http
        .post(format!("{}/settings", base))
        .json(&serde_json::json!({ "cacheSize": 1073741824, "btMaxConnections": 42 }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: serde_json::Value = r.json().await.unwrap();
    assert_eq!(v, serde_json::json!({ "success": true }));
    let v: serde_json::Value = http
        .get(format!("{}/settings", base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v["values"]["cacheSize"], 1073741824);
    assert_eq!(v["values"]["btMaxConnections"], 42);
    assert!(tmp.join("settings.json").exists());

    // /samples/*
    for (file, mime, min_len) in [
        ("aac-6chan.wav", "audio/x-wav", 200usize),
        ("ac3-2chan.wav", "audio/x-wav", 4000usize),
        ("hevc.mkv", "video/x-matroska", 3500usize),
    ] {
        let r = http
            .get(format!("{}/samples/{}", base, file))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        assert_eq!(r.headers().get("content-type").unwrap(), mime);
        let b = r.bytes().await.unwrap();
        assert!(b.len() >= min_len);
    }
    assert_eq!(
        http.get(format!("{}/samples/nope.mp4", base))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );

    // /favicon.ico
    assert_eq!(
        http.get(format!("{}/favicon.ico", base))
            .send()
            .await
            .unwrap()
            .status(),
        204
    );

    // /local-addon/manifest.json
    let r = http
        .get(format!("{}/local-addon/manifest.json", base))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: serde_json::Value = r.json().await.unwrap();
    assert!(v["id"].is_string());

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_casting_discovery_parsers_and_player_routes() {
    let (base, app, tmp) = spawn_test_server().await;
    let http = reqwest::Client::new();

    // Empty list returns JSON array []
    let r = http.get(format!("{}/casting/", base)).send().await.unwrap();
    assert_eq!(r.status(), 200);
    let arr: serde_json::Value = r.json().await.unwrap();
    assert!(arr.is_array());
    assert_eq!(arr.as_array().unwrap().len(), 0);

    // Test UPnP XML parser
    let xml = r#"<root><device>
            <deviceType>urn:schemas-upnp-org:device:MediaRenderer:1</deviceType>
            <friendlyName>Living Room TV</friendlyName>
            <UDN>uuid:test-tv-1234</UDN>
            <serviceList><service>
                <serviceType>urn:schemas-upnp-org:service:AVTransport:1</serviceType>
                <controlURL>/upnp/control/AVTransport1</controlURL>
            </service></serviceList>
        </device></root>"#;
    let parsed = casting::parse_upnp_description("http://192.168.1.20:8060/desc.xml", xml).unwrap();
    assert_eq!(parsed.id, "test-tv-1234");
    assert_eq!(parsed.name, "Living Room TV");
    assert_eq!(parsed.facility, "SSDP");
    assert_eq!(parsed.dev_type, "tv");
    assert_eq!(
        parsed.av_transport_url.as_deref(),
        Some("http://192.168.1.20:8060/upnp/control/AVTransport1")
    );

    // Register a mock Chromecast device (no network call on player control)
    app.casting.devices.lock().await.insert(
        "cc-1".into(),
        casting::CastDevice {
            facility: "MDNS".into(),
            id: "cc-1".into(),
            name: "Living Room Chromecast".into(),
            host: "192.168.1.55".into(),
            location: "192.168.1.55".into(),
            dev_type: "chromecast".into(),
            icon: "chromecast".into(),
            port: 8009,
            av_transport_url: None,
            rendering_control_url: None,
        },
    );

    // GET /casting returns 1 device in Node-compatible shape
    let list: serde_json::Value = http
        .get(format!("{}/casting", base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(list.as_array().unwrap().len(), 1);
    assert_eq!(list[0]["id"], "cc-1");
    assert_eq!(list[0]["type"], "chromecast");
    assert_eq!(list[0]["usePlayerUI"], true);

    // GET /casting/cc-1
    let dev: serde_json::Value = http
        .get(format!("{}/casting/cc-1", base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dev["name"], "Living Room Chromecast");

    // GET /casting/missing -> 404
    assert_eq!(
        http.get(format!("{}/casting/missing", base))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );

    // Control player: play, seek, volume, pause, stop
    let st: serde_json::Value = http
            .post(format!("{}/casting/cc-1/player", base))
            .json(&serde_json::json!({ "source": "http://example.invalid/video.mp4", "volume": 75, "time": 12.5 }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
    // The mock Chromecast is unreachable, so the failure must be reported as {error},
    // which stremio-core treats as a failed cast (previously it claimed success).
    assert!(
        st["error"].as_str().unwrap_or("").contains("Chromecast"),
        "{st}"
    );

    let st2: serde_json::Value = http
        .get(format!("{}/casting/cc-1/player?paused=true", base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(st2["error"].is_string(), "{st2}");

    let st3: serde_json::Value = http
        .get(format!("{}/casting/cc-1/player?stop=1", base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(st3["error"].is_string(), "{st3}");

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_archives_zip_tar_tgz_range() {
    let (base, _app, tmp) = spawn_test_server().await;
    let http = reqwest::Client::new();
    let payload = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_STREMIO_TEST_PAYLOAD";

    // 1. Create a real ZIP file
    let zip_path = tmp.join("sample.zip");
    {
        let f = std::fs::File::create(&zip_path).unwrap();
        let mut zw = zip::ZipWriter::new(f);
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated);
        zw.start_file("readme.txt", opts).unwrap();
        std::io::Write::write_all(&mut zw, b"small").unwrap();
        zw.start_file("movie.mp4", opts).unwrap();
        std::io::Write::write_all(&mut zw, payload).unwrap();
        zw.finish().unwrap();
    }

    // POST /zip/create
    let created: serde_json::Value = http
        .post(format!("{}/zip/create", base))
        .json(&serde_json::json!([format!(
            "file://{}",
            zip_path.display()
        )]))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let key = created["key"].as_str().unwrap();

    // HEAD /zip/stream?key=...
    let h = http
        .head(format!("{}/zip/stream?key={}", base, key))
        .send()
        .await
        .unwrap();
    assert_eq!(h.status(), 204);
    assert_eq!(h.headers().get("content-type").unwrap(), "video/mp4");
    assert_eq!(
        h.headers().get("content-length").unwrap().to_str().unwrap(),
        payload.len().to_string()
    );

    // Range GET /zip/stream?key=...
    let r = http
        .get(format!("{}/zip/stream?key={}", base, key))
        .header("Range", "bytes=10-19")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 206);
    assert_eq!(
        r.headers().get("content-range").unwrap().to_str().unwrap(),
        format!("bytes 10-19/{}", payload.len())
    );
    assert_eq!(r.bytes().await.unwrap().as_ref(), &payload[10..=19]);

    // 2. Create a real TAR and TGZ
    let tar_path = tmp.join("sample.tar");
    {
        let f = std::fs::File::create(&tar_path).unwrap();
        let mut tb = tar::Builder::new(f);
        let mut hdr = tar::Header::new_gnu();
        hdr.set_size(payload.len() as u64);
        hdr.set_cksum();
        tb.append_data(&mut hdr, "clip.mkv", &payload[..]).unwrap();
        tb.finish().unwrap();
    }
    let tgz_path = tmp.join("sample.tar.gz");
    {
        let f = std::fs::File::create(&tgz_path).unwrap();
        let enc = flate2::write::GzEncoder::new(f, flate2::Compression::default());
        let mut tb = tar::Builder::new(enc);
        let mut hdr = tar::Header::new_gnu();
        hdr.set_size(payload.len() as u64);
        hdr.set_cksum();
        tb.append_data(&mut hdr, "clip.mkv", &payload[..]).unwrap();
        tb.finish().unwrap();
    }

    for (kind, path) in [("tar", &tar_path), ("tgz", &tgz_path)] {
        let c: serde_json::Value = http
            .post(format!("{}/{}/create/custom-{}", base, kind, kind))
            .json(&serde_json::json!([format!("file://{}", path.display())]))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(c["key"], format!("custom-{}", kind));
        let r = http
            .get(format!("{}/{}/stream?key=custom-{}", base, kind, kind))
            .header("Range", "bytes=0-9")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 206);
        assert_eq!(r.bytes().await.unwrap().as_ref(), &payload[0..=9]);
    }

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_ftp_create_and_range_stream() {
    let (base, _app, tmp) = spawn_test_server().await;
    let payload = b"FTP_STREAMING_RANGE_TEST_0123456789_END".to_vec();

    // Spawn minimal in-process mock FTP server supporting USER/PASS/TYPE/FEAT/SIZE/PASV/REST/RETR
    let ftp_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ftp_port = ftp_listener.local_addr().unwrap().port();
    let payload_clone = payload.clone();
    tokio::spawn(async move {
        for _ in 0..4 {
            let Ok((sock, _)) = ftp_listener.accept().await else {
                break;
            };
            let data = payload_clone.clone();
            tokio::spawn(async move {
                let (rh, mut wh) = sock.into_split();
                let mut r = BufReader::new(rh);
                let _ = wh.write_all(b"220 Mock FTP Ready\r\n").await;
                let mut rest_offset: usize = 0;
                let mut pasv_listener: Option<tokio::net::TcpListener> = None;
                loop {
                    let mut line = String::new();
                    if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    let cmd = line.trim();
                    if cmd.starts_with("USER") {
                        let _ = wh.write_all(b"331 OK\r\n").await;
                    } else if cmd.starts_with("PASS") {
                        let _ = wh.write_all(b"230 Logged in\r\n").await;
                    } else if cmd.starts_with("TYPE") {
                        let _ = wh.write_all(b"200 Binary\r\n").await;
                    } else if cmd.starts_with("FEAT") {
                        let _ = wh
                            .write_all(b"211-Features:\r\n REST STREAM\r\n211 End\r\n")
                            .await;
                    } else if cmd.starts_with("SIZE") {
                        let _ = wh
                            .write_all(format!("213 {}\r\n", data.len()).as_bytes())
                            .await;
                    } else if cmd.starts_with("PASV") {
                        let dl = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                        let dp = dl.local_addr().unwrap().port();
                        pasv_listener = Some(dl);
                        let _ = wh
                            .write_all(
                                format!(
                                    "227 Entering Passive Mode (127,0,0,1,{},{})\r\n",
                                    dp >> 8,
                                    dp & 0xff
                                )
                                .as_bytes(),
                            )
                            .await;
                    } else if let Some(off) = cmd.strip_prefix("REST ") {
                        rest_offset = off.trim().parse().unwrap_or(0);
                        let _ = wh.write_all(b"350 Restarting\r\n").await;
                    } else if cmd.starts_with("RETR") {
                        let _ = wh.write_all(b"150 Opening data\r\n").await;
                        if let Some(dl) = pasv_listener.take() {
                            if let Ok((mut ds, _)) = dl.accept().await {
                                let slice = &data[rest_offset.min(data.len())..];
                                let _ = ds.write_all(slice).await;
                                let _ = ds.shutdown().await;
                            }
                        }
                        let _ = wh.write_all(b"226 Transfer complete\r\n").await;
                    } else if cmd.starts_with("QUIT") {
                        let _ = wh.write_all(b"221 Bye\r\n").await;
                        break;
                    } else {
                        let _ = wh.write_all(b"500 Unknown\r\n").await;
                    }
                }
            });
        }
    });

    let http = reqwest::Client::new();
    let created: serde_json::Value = http
        .post(format!("{}/ftp/create/testkey", base))
        .json(&serde_json::json!({ "url": format!("ftp://127.0.0.1:{}/video.mp4", ftp_port) }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(created["key"], "testkey");

    // Full GET
    let r = http
        .get(format!("{}/ftp/stream/testkey/video.mp4", base))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.bytes().await.unwrap().as_ref(), payload.as_slice());

    // Range GET
    let r2 = http
        .get(format!("{}/ftp/stream/testkey/video.mp4", base))
        .header("Range", "bytes=4-12")
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 206);
    assert_eq!(r2.bytes().await.unwrap().as_ref(), &payload[4..=12]);

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_extras_tracks_subsig_yt_nzb_and_subtitles() {
    let (base, _app, tmp) = spawn_test_server().await;
    let http = reqwest::Client::new();

    // /tracks/:url on /samples/hevc.mkv
    let sample_url = format!("{}/samples/hevc.mkv", base);
    let enc: String = sample_url
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' => (b as char).to_string(),
            _ => format!("%{:02X}", b),
        })
        .collect();
    let tracks: serde_json::Value = http
        .get(format!("{}/tracks/{}", base, enc))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(tracks.is_array());
    assert!(!tracks.as_array().unwrap().is_empty());
    assert_eq!(tracks[0]["codec"], "hevc");

    // /subtitleSignature
    let sig_path = tmp.join("signature-test.mkv");
    std::fs::write(
        &sig_path,
        include_bytes!("../../test-fixtures/no-subs.mkvdata"),
    )
    .unwrap();
    let sig_url = crate::lz::encode(&format!("file://{}", sig_path.display()));
    let sig: serde_json::Value = http
        .get(format!("{}/subtitleSignature?videoUrl={}", base, sig_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(sig["error"].is_null(), "{}", sig);
    assert!(sig["result"].get("signature").is_some());
    assert_eq!(sig["result"]["container"], "matroska");
    assert!(sig["result"].get("videoFpsMilli").is_some());

    // /embedded-ass/
    let ass_meta: serde_json::Value = http
        .get(format!("{}/embedded-ass/?url={}", base, enc))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(ass_meta["subtitles"].is_array());
    assert!(ass_meta["fonts"].is_array());

    // /yt/bad!id.json -> 404
    assert_eq!(
        http.get(format!("{}/yt/bad!id.json", base))
            .send()
            .await
            .unwrap()
            .status(),
        404
    );

    // /nzb/create without XML -> 400
    assert_eq!(
        http.post(format!("{}/nzb/create", base))
            .send()
            .await
            .unwrap()
            .status(),
        400
    );

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_7zip_thumb_probe_proxy_and_torrent_helpers() {
    let (base, _app, tmp) = spawn_test_server().await;
    let http = reqwest::Client::new();

    // 1. Test /7zip with real 7z archive if 7z binary is present
    let raw_file = tmp.join("clip.mp4");
    let payload = b"SEVENZIP_TEST_DATA_0123456789_ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    std::fs::write(&raw_file, payload).unwrap();
    let sz_path = tmp.join("test.7z");
    let sz_ok = std::process::Command::new("7z")
        .args([
            "a",
            "-y",
            sz_path.to_str().unwrap(),
            raw_file.to_str().unwrap(),
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    if sz_ok {
        let c: serde_json::Value = http
            .post(format!("{}/7zip/create/sz1", base))
            .json(&serde_json::json!([format!(
                "file://{}",
                sz_path.display()
            )]))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(c["key"], "sz1");
        let r = http
            .get(format!("{}/7zip/stream?key=sz1", base))
            .header("Range", "bytes=9-17")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 206);
        assert_eq!(r.bytes().await.unwrap().as_ref(), &payload[9..=17]);
    }

    // 2. Test /hlsv2/probe on /samples/hevc.mkv
    let sample_url = format!("{}/samples/hevc.mkv", base);
    let enc: String = sample_url
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' => (b as char).to_string(),
            _ => format!("%{:02X}", b),
        })
        .collect();
    let probe: serde_json::Value = http
        .get(format!("{}/hlsv2/probe?mediaURL={}", base, enc))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(probe["streams"].is_array());
    assert!(probe["format"].is_object());

    // 3. Test /thumb.jpg on /samples/hevc.mkv (at=0)
    let thumb = http
        .get(format!("{}/thumb.jpg?from={}&at=0", base, enc))
        .send()
        .await
        .unwrap();
    assert_eq!(thumb.status(), 200);
    assert_eq!(thumb.headers().get("content-type").unwrap(), "image/jpeg");
    let jb = thumb.bytes().await.unwrap();
    assert!(jb.len() > 2 && jb[0] == 0xFF && jb[1] == 0xD8); // JPEG SOI

    // 4. Test /proxy?url=... (forwards upstream status & body cleanly)
    let prox = http
        .get(format!("{}/proxy?url={}", base, enc))
        .send()
        .await
        .unwrap();
    assert_eq!(prox.status(), 200);
    assert!(prox.bytes().await.unwrap().len() >= 3500);

    // 5. Test TorrentSettings parsing & subtitle detection
    let mut m = serde_json::Map::new();
    m.insert("cacheSize".into(), serde_json::json!(536870912));
    m.insert("btMaxConnections".into(), serde_json::json!(80));
    let ts = torrent::TorrentSettings::from_map(&m);
    assert_eq!(ts.cache_size, 536870912);
    assert_eq!(ts.bt_max_connections, 80);
    assert!(torrent::is_subtitle_name("movie.en.srt"));
    assert!(torrent::is_subtitle_name("track.ASS"));
    assert!(!torrent::is_subtitle_name("movie.mkv"));

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn test_probe_cache_and_nzb_http_range() {
    // 1. ProbeCache hit, LRU eviction, and hashed key (never stores URL)
    let pc = ProbeCache::new();
    let k = ProbeCache::key_for_url("https://secret.example/key=abc/video.mkv");
    assert_eq!(k.len(), 40);
    assert!(!k.contains("secret"));
    pc.put(
        k.clone(),
        serde_json::json!({"format": {"name": "matroska"}}),
    )
    .await;
    assert_eq!(pc.get(&k).await.unwrap()["format"]["name"], "matroska");

    // 2. Full HTTP /nzb/create + /nzb/stream + Range against local mock NNTP server
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let nntp_port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut body1 = b"=ybegin line=128 size=11 name=hello.txt\r\n".to_vec();
        for &b in b"Hello World" {
            body1.push(b.wrapping_add(42));
        }
        body1.extend_from_slice(b"\r\n=yend size=11\r\n");
        if let Ok((sock, _)) = listener.accept().await {
            let mut r = BufReader::new(sock);
            let _ = r.get_mut().write_all(b"200 Mock\r\n").await;
            let mut line = String::new();
            loop {
                line.clear();
                if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                    break;
                }
                if line.starts_with("BODY ") {
                    let _ = r.get_mut().write_all(b"222 0 <m1@t> body\r\n").await;
                    let _ = r.get_mut().write_all(&body1).await;
                    let _ = r.get_mut().write_all(b".\r\n").await;
                } else if line.starts_with("QUIT") {
                    let _ = r.get_mut().write_all(b"205 Bye\r\n").await;
                    break;
                }
            }
        }
    });

    let (base, _app, tmp) = spawn_test_server().await;
    let http = reqwest::Client::new();
    let nzb_xml = r#"<?xml version="1.0"?><nzb><file subject='Test "hello.txt" yEnc (1/1)'><segments><segment bytes="11" number="1">m1@t</segment></segments></file></nzb>"#;
    let cr: serde_json::Value = http
        .post(format!("{}/nzb/create/nzbtest1", base))
        .json(&serde_json::json!({
            "nzb": nzb_xml,
            "servers": [{"host": "127.0.0.1", "port": nntp_port, "tls": false}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cr["key"], "nzbtest1");
    assert_eq!(cr["files"][0]["name"], "hello.txt");

    let full = http
        .get(format!("{}/nzb/stream?key=nzbtest1", base))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(full, "Hello World");

    let part = http
        .get(format!("{}/nzb/stream/nzbtest1/hello.txt", base))
        .header("Range", "bytes=6-10")
        .send()
        .await
        .unwrap();
    assert_eq!(part.status(), 206);
    assert_eq!(part.text().await.unwrap(), "World");
    let _ = std::fs::remove_dir_all(&tmp);
}

#[path = "compat_tests.rs"]
mod compat;

#[tokio::test]
async fn test_proxy_policy_and_url_redaction() {
    assert_eq!(
        redact_urls("fetching https://api.torbox.app/v1/stream?token=secret123 done"),
        "fetching https://api.torbox.app/<redacted> done"
    );
    assert_eq!(redact_urls("plain message"), "plain message");

    assert!(is_non_public_ip("127.0.0.1".parse::<IpAddr>().unwrap()));
    assert!(is_non_public_ip("192.168.1.10".parse::<IpAddr>().unwrap()));
    assert!(is_non_public_ip("100.64.0.1".parse::<IpAddr>().unwrap()));
    assert!(is_non_public_ip(
        "169.254.169.254".parse::<IpAddr>().unwrap()
    ));
    assert!(is_non_public_ip("::1".parse::<IpAddr>().unwrap()));
    assert!(is_non_public_ip("fc00::1".parse::<IpAddr>().unwrap()));
    assert!(!is_non_public_ip("1.1.1.1".parse::<IpAddr>().unwrap()));

    let open = ProxyPolicy::Open;
    assert!(open.check_url("http://127.0.0.1:8080/a").await.is_ok());
    assert!(open.check_url("file:///etc/passwd").await.is_err());

    let block = ProxyPolicy::BlockPrivate;
    assert!(block.check_url("http://127.0.0.1:8080/a").await.is_err());
    assert!(block.check_url("http://192.168.1.1/admin").await.is_err());
    assert!(block.check_url("http://localhost/test").await.is_err());
    assert!(block.check_url("http://1.1.1.1/ok").await.is_ok());

    let allow = ProxyPolicy::Allowlist(vec!["example.com".into()]);
    assert!(allow.check_url("https://example.com/a").await.is_ok());
    assert!(allow.check_url("https://cdn.example.com/b").await.is_ok());
    assert!(allow.check_url("https://evil.org/c").await.is_err());
}

#[tokio::test]
async fn test_probe_cache_bounded_eviction() {
    let cache = ProbeCache::new();
    for i in 0..300 {
        cache
            .put(format!("k{}", i), serde_json::json!({ "i": i }))
            .await;
    }
    assert!(cache.get("k299").await.is_some());
}

/// Fake ffprobe: reports HEVC + AAC, 60 s (so video must be re-encoded).
const FAKE_FFPROBE: &str = r#"#!/bin/sh
cat <<'JSON'
{"streams":[{"codec_type":"video","codec_name":"hevc","width":1920,"pix_fmt":"yuv420p"},{"codec_type":"audio","codec_name":"aac","channels":2}],"format":{"duration":"60.0"}}
JSON
"#;

/// Fake ffmpeg: logs the encoder it was asked for. With h264_vaapi it either exits
/// (mode "exit") or hangs without writing anything (mode "hang"). With libx264 it
/// writes the first segment of the run.
fn fake_ffmpeg(mode: &str, log: &std::path::Path) -> String {
    format!(
        r#"#!/bin/sh
enc=libx264
prev=
start=0
out=
for a in "$@"; do
  case "$prev" in -c:v) enc="$a";; -start_number) start="$a";; esac
  prev="$a"
  out="$a"
done
echo "$enc" >> '{}'
if [ "$enc" = h264_vaapi ]; then
  if [ "{mode}" = exit ]; then exit 1; fi
  sleep 60
  exit 0
fi
d=$(dirname "$out")
echo seg > "$d/seg$start.ts"
"#,
        log.display()
    )
}

async fn hw_fallback_case(mode: &str) {
    use std::os::unix::fs::PermissionsExt;
    let bin = std::env::temp_dir().join(format!("stremio-rs-fake-{}-{}", mode, random_token()));
    std::fs::create_dir_all(&bin).unwrap();
    let log = bin.join("encoders.log");
    for (name, body) in [
        ("ffprobe", FAKE_FFPROBE.to_string()),
        ("ffmpeg", fake_ffmpeg(mode, &log)),
    ] {
        let p = bin.join(name);
        std::fs::write(&p, body).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let ff = bin.join("ffmpeg").to_string_lossy().into_owned();
    let fp = bin.join("ffprobe").to_string_lossy().into_owned();
    let (base, app, tmp) = spawn_test_server_with(|cfg| {
        cfg.encoder = "h264_vaapi".into();
        cfg.ffmpeg = ff;
        cfg.ffprobe = fp;
    })
    .await;
    let client = reqwest::Client::new();
    let t0 = std::time::Instant::now();
    let r = client
        .get(format!(
            "{}/roku.m3u8?mediaURL=http://127.0.0.1:9/hw-{}.mkv",
            base, mode
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200, "mode {}", mode);
    let body = r.text().await.unwrap();
    assert!(body.contains("#EXT-X-PLAYLIST-TYPE:VOD"));
    assert!(body.contains("seg0.ts"));
    assert!(app.hw_disabled.load(std::sync::atomic::Ordering::Relaxed));
    assert!(
        t0.elapsed() < Duration::from_secs(crate::hls::HW_FALLBACK_SECS + 8),
        "fallback took too long"
    );
    // A later job goes straight to libx264.
    let r = client
        .get(format!(
            "{}/roku.m3u8?mediaURL=http://127.0.0.1:9/hw-{}-2.mkv",
            base, mode
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let calls = std::fs::read_to_string(&log).unwrap();
    let calls: Vec<&str> = calls.lines().collect();
    assert_eq!(calls.first(), Some(&"h264_vaapi"), "{:?}", calls);
    assert_eq!(calls.last(), Some(&"libx264"), "{:?}", calls);
    assert_eq!(
        calls.iter().filter(|c| **c == "h264_vaapi").count(),
        1,
        "later job must not retry the failed HW encoder: {:?}",
        calls
    );
    let _ = client.get(format!("{}/stop", base)).send().await;
    let _ = std::fs::remove_dir_all(&tmp);
    let _ = std::fs::remove_dir_all(&bin);
}

#[tokio::test]
async fn test_hw_encoder_exit_falls_back_to_libx264() {
    hw_fallback_case("exit").await;
}

#[tokio::test]
async fn test_hw_encoder_hang_falls_back_to_libx264() {
    hw_fallback_case("hang").await;
}

#[cfg(unix)]
#[tokio::test]
async fn test_segment_cache_mixed_hits_and_misses() {
    use std::os::unix::fs::PermissionsExt;
    for route in ["roku", "hlsv2"] {
        let bin = std::env::temp_dir().join(format!("stremio-rs-cachetest-{}", random_token()));
        std::fs::create_dir_all(&bin).unwrap();
        let log = bin.join("starts.log");
        let fake = format!(
            r#"#!/bin/sh
prev=
start=0
out=
for a in "$@"; do
  case "$prev" in -start_number) start="$a";; esac
  prev="$a"
  out="$a"
done
echo "$start" >> '{}'
d=$(dirname "$out")
i=$start
while [ "$i" -lt 30 ]; do
  printf 'segment-%s' "$i" > "$d/seg$i.ts.tmp"
  mv "$d/seg$i.ts.tmp" "$d/seg$i.ts"
  i=$((i+1))
done
"#,
            log.display()
        );
        for (name, body) in [("ffprobe", FAKE_FFPROBE.to_string()), ("ffmpeg", fake)] {
            let p = bin.join(name);
            std::fs::write(&p, body).unwrap();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let (base, app, tmp) = spawn_test_server_with(|cfg| {
            cfg.ffmpeg = bin.join("ffmpeg").to_string_lossy().into_owned();
            cfg.ffprobe = bin.join("ffprobe").to_string_lossy().into_owned();
            cfg.segment_cache_max = 1024 * 1024;
        })
        .await;
        let client = reqwest::Client::new();
        let src = "http://127.0.0.1:9/private-video.mkv";
        let open = |sig: &'static str| {
            let client = client.clone();
            let base = base.clone();
            async move {
                let url = if route == "roku" {
                    format!("{}/roku.m3u8?url={}?signature%3D{}", base, src, sig)
                } else {
                    format!(
                        "{}/hlsv2/cachetest/video0.m3u8?mediaURL={}?signature%3D{}",
                        base, src, sig
                    )
                };
                let r = client.get(url).send().await.unwrap();
                assert_eq!(r.status(), 200);
                let body = r.text().await.unwrap();
                let first = body
                    .lines()
                    .find(|l| !l.starts_with('#') && !l.is_empty())
                    .unwrap();
                if route == "roku" {
                    format!("{}/{}", base, first.trim_end_matches("seg0.ts"))
                } else {
                    format!("{}/hlsv2/cachetest/", base)
                }
            }
        };
        let calls = || -> Vec<String> {
            std::fs::read_to_string(&log)
                .unwrap_or_default()
                .lines()
                .map(str::to_string)
                .collect()
        };

        let _ = open("one").await;
        let id = app.jobs.lock().await.keys().next().unwrap().clone();
        let key = app
            .jobs
            .lock()
            .await
            .get(&id)
            .unwrap()
            .cache_key
            .clone()
            .unwrap();
        for n in 0..30 {
            let t0 = std::time::Instant::now();
            while !tmp.join(&id).join(format!("seg{}.ts", n)).exists() {
                assert!(t0.elapsed() < Duration::from_secs(10));
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        hls::kill_all_jobs(&app, "test").await;
        assert_eq!(calls(), vec!["0"]);

        // A fully cached replay serves every segment without starting ffmpeg.
        let prefix = open("two").await;
        for n in 0..12 {
            let body = client
                .get(format!("{}seg{}.ts", prefix, n))
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            assert_eq!(body, format!("segment-{}", n));
        }
        assert_eq!(calls(), vec!["0"], "cached replay must not run ffmpeg");
        hls::kill_all_jobs(&app, "test").await;

        // Remove two separate groups to leave gaps between cached segments.
        for n in [3, 4, 8] {
            app.seg_cache.remove_for_test(&key, n).await;
        }
        let prefix = open("three").await;
        assert_eq!(calls(), vec!["0"], "segment 0 is cached");
        for n in 0..12 {
            let r = client
                .get(format!("{}seg{}.ts", prefix, n))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), 200, "segment {}", n);
            assert_eq!(r.text().await.unwrap(), format!("segment-{}", n));
        }
        let after = calls();
        assert_eq!(after.get(1).map(String::as_str), Some("2"), "{:?}", after);

        let stats: serde_json::Value = client
            .get(format!("{}/stats.json", base))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(stats["segmentCache"]["hits"].as_u64().unwrap() >= 12);
        assert!(stats["segmentCache"]["misses"].as_u64().unwrap() >= 2);
        assert!(stats["segmentCache"]["bytesServed"].as_u64().unwrap() > 0);

        hls::kill_all_jobs(&app, "test").await;
        app.seg_cache.save_index().await;
        for e in std::fs::read_dir(tmp.join(hls::segcache::CACHE_DIR_NAME)).unwrap() {
            let data = std::fs::read(e.unwrap().path()).unwrap();
            assert!(!String::from_utf8_lossy(&data).contains("private-video"));
        }
        let _ = std::fs::remove_dir_all(&tmp);
        let _ = std::fs::remove_dir_all(&bin);
    }
}

#[tokio::test]
async fn nzb_routes_have_separate_configurable_body_limit() {
    use crate::config::{parse_nzb_max_bytes, DEFAULT_NZB_MAX_BYTES};
    assert_eq!(parse_nzb_max_bytes(""), 64 * 1024 * 1024);
    assert_eq!(parse_nzb_max_bytes("invalid"), DEFAULT_NZB_MAX_BYTES);
    assert_eq!(parse_nzb_max_bytes("0"), DEFAULT_NZB_MAX_BYTES);
    assert_eq!(parse_nzb_max_bytes("3145728"), 3 * 1024 * 1024);

    fn nzb(size: usize) -> bytes::Bytes {
        let head = r#"<nzb><file subject='Test "movie.mkv" yEnc (1/1)'><segments><segment bytes="11" number="1">m1@t</segment></segments></file><!--"#;
        let tail = "--></nzb>";
        let mut xml = String::with_capacity(size);
        xml.push_str(head);
        xml.push_str(&" ".repeat(size - head.len() - tail.len()));
        xml.push_str(tail);
        bytes::Bytes::from(xml)
    }

    // Call the router directly so early rejections do not reset a TCP connection.
    async fn post(app: &Shared, path: &str, body: bytes::Bytes) -> u16 {
        use tower::ServiceExt;
        let req = axum::http::Request::builder()
            .method(Method::POST)
            .uri(path)
            .body(Body::from(body))
            .unwrap();
        build_router(app.clone())
            .oneshot(req)
            .await
            .unwrap()
            .status()
            .as_u16()
    }

    let (base, app, tmp) = spawn_test_server().await;
    let large = nzb(3 * 1024 * 1024);
    let http = reqwest::Client::new();
    for path in ["/nzb/create", "/nzb/create/large"] {
        let r = http
            .post(format!("{base}{path}"))
            .body(large.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK, "{path}");
        let v: serde_json::Value = r.json().await.unwrap();
        assert_eq!(v["files"][0]["name"], "movie.mkv");
    }
    assert_eq!(post(&app, "/settings", large.clone()).await, 413);

    let (_, custom, tmp2) = spawn_test_server_with(|c| c.nzb_max_bytes = 3 * 1024 * 1024).await;
    for path in ["/nzb/create", "/nzb/create/custom"] {
        assert_eq!(post(&custom, path, large.clone()).await, 200, "{path}");
        assert_eq!(
            post(&custom, path, nzb(3 * 1024 * 1024 + 1)).await,
            413,
            "{path}"
        );
    }
    assert_eq!(
        post(&custom, "/settings", bytes::Bytes::from_static(b"{}")).await,
        200
    );
    let _ = std::fs::remove_dir_all(tmp);
    let _ = std::fs::remove_dir_all(tmp2);
}

#[tokio::test]
async fn nzb_missing_articles_are_classified_and_cached() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let calls = Arc::new(AtomicUsize::new(0));
    let c = calls.clone();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let c = c.clone();
            tokio::spawn(async move {
                let _ = sock.write_all(b"200 Mock\r\n").await;
                let (read, mut write) = sock.split();
                let mut read = BufReader::new(read);
                let mut line = String::new();
                while read.read_line(&mut line).await.unwrap_or(0) > 0 {
                    if line.starts_with("BODY ") {
                        c.fetch_add(1, Ordering::SeqCst);
                        if write.write_all(b"430 No Such Article\r\n").await.is_err() {
                            break;
                        }
                    } else if line.starts_with("QUIT") {
                        break;
                    }
                    line.clear();
                }
            });
        }
    });
    let (base, _app, tmp) = spawn_test_server().await;
    let http = reqwest::Client::new();
    for (key, filename, expected, code) in [
        (
            "missing",
            "rTr5PiugqApQ3LBEpSdmfYlDunqMO3kH.mkv",
            StatusCode::BAD_GATEWAY,
            "missing-article",
        ),
        (
            "sevenzip",
            "movie.7z",
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported-release",
        ),
    ] {
        let nzb = format!(
            "<nzb><file subject='Test &quot;{}&quot; yEnc (1/1)'><segments><segment bytes=\"11\" number=\"1\">missing-{}@t</segment></segments></file></nzb>",
            filename, key
        );
        let r = http
            .post(format!("{base}/nzb/create/{key}"))
            .json(&serde_json::json!({
                "nzb":nzb,
                "servers":[{"host":"127.0.0.1","port":port,"tls":false}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        for method in [Method::GET, Method::HEAD] {
            let r = http
                .request(method, format!("{base}/nzb/stream?key={key}"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), expected);
            assert_eq!(r.headers()["x-nzb-error"], code);
        }
    }
    // The 7z is now inspected for stored entries, which opens the provider
    // connection(s) once; the repeat request is served from the cached failure.
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let _ = std::fs::remove_dir_all(tmp);
}

#[tokio::test]
async fn test_dovi_strip_plans_device_copy_and_roku_job_id() {
    let cfg = Config::from_env();

    // 1. Roku job ID includes relevant params, insensitive to param order
    let u = "http://127.0.0.1:9999/movie.mkv";
    let id_a = hls::roku_job_id(
        u,
        "videoCodecs=h264&videoCodecs=hevc&audioCodecs=ac3&audioCodecs=aac&maxWidth=1920",
    );
    let id_b = hls::roku_job_id(
        u,
        "audioCodecs=aac&videoCodecs=hevc,h264&audioCodecs=ac3&maxWidth=1920",
    );
    let id_c = hls::roku_job_id(u, "videoCodecs=h264&maxWidth=1280");
    let id_d = hls::roku_job_id(u, "videoCodecs=h264&maxWidth=1280&stripDoVi=1");
    assert_eq!(id_a, id_b);
    assert_ne!(id_a, id_c);
    assert_ne!(id_c, id_d);

    // 2. DV profile plans
    let mk_dv = |prof: u8, compat: u8, el: bool| hls::Probe {
        vcodec: "hevc".into(),
        vprofile: "Main 10".into(),
        vlevel: 150,
        width: 3840,
        height: 2160,
        pix_fmt: "yuv420p10le".into(),
        color_transfer: "smpte2084".into(),
        is_hdr: true,
        is_dovi: true,
        dv_profile: Some(prof),
        dv_bl_compat_id: Some(compat),
        dv_el_present: el,
        acodec: "eac3".into(),
        channels: 6,
        duration: 120.0,
        ok: true,
        ..Default::default()
    };

    assert_eq!(
        hls::dovi_strip_plan(&mk_dv(8, 1, false), "stripDoVi=1"),
        hls::DoviStripPlan::StripRpuHdr10
    );
    assert_eq!(
        hls::dovi_strip_plan(&mk_dv(7, 1, true), "stripDoVi=1"),
        hls::DoviStripPlan::SplitAndStripP7
    );
    assert_eq!(
        hls::dovi_strip_plan(&mk_dv(8, 4, false), "stripDoVi=1"),
        hls::DoviStripPlan::StripRpuHlg
    );
    assert_eq!(
        hls::dovi_strip_plan(&mk_dv(8, 2, false), "stripDoVi=1"),
        hls::DoviStripPlan::StripRpuSdr
    );
    assert_eq!(
        hls::dovi_strip_plan(&mk_dv(5, 0, false), "stripDoVi=1"),
        hls::DoviStripPlan::UnsupportedProfile5
    );
    assert_eq!(
        hls::dovi_strip_plan(&mk_dv(8, 1, false), ""),
        hls::DoviStripPlan::None
    );

    // 3. Device-aware audio-only transcode vs legacy default
    let hevc8_dts = hls::Probe {
        vcodec: "hevc".into(),
        vprofile: "Main".into(),
        vlevel: 120,
        width: 1920,
        height: 1080,
        pix_fmt: "yuv420p".into(),
        acodec: "dts".into(),
        channels: 6,
        duration: 60.0,
        ok: true,
        ..Default::default()
    };
    // Legacy default (no videoCodecs): HEVC must transcode
    assert!(!hls::video_copy_ok(&hevc8_dts, &cfg, ""));
    // With Roku HEVC cap + 1920 maxWidth: copy video, transcode audio only
    assert!(hls::video_copy_ok(
        &hevc8_dts,
        &cfg,
        "videoCodecs=h264&videoCodecs=hevc&maxWidth=1920&audioCodecs=aac,ac3,eac3"
    ));
    assert!(!hls::audio_copy_ok(
        &hevc8_dts,
        "videoCodecs=h264&videoCodecs=hevc&maxWidth=1920&audioCodecs=aac,ac3,eac3"
    ));
    // Exceeds maxWidth=1280: must transcode
    assert!(!hls::video_copy_ok(
        &hevc8_dts,
        &cfg,
        "videoCodecs=h264&videoCodecs=hevc&maxWidth=1280"
    ));
    // Explicit fallback to full encode
    assert!(!hls::video_copy_ok(
        &hevc8_dts,
        &cfg,
        "videoCodecs=hevc&maxWidth=1920&forceVideoTranscode=1"
    ));

    // HEVC 10-bit SDR requires 10-bit declaration
    let mut hevc10_sdr = hevc8_dts.clone();
    hevc10_sdr.pix_fmt = "yuv420p10le".into();
    assert!(!hls::video_copy_ok(
        &hevc10_sdr,
        &cfg,
        "videoCodecs=hevc&maxWidth=1920"
    ));
    assert!(hls::video_copy_ok(
        &hevc10_sdr,
        &cfg,
        "videoCodecs=hevc&maxBitDepth=10&maxWidth=1920"
    ));
    assert!(hls::video_copy_ok(
        &hevc10_sdr,
        &cfg,
        "videoCodecs=hevc10&maxWidth=1920"
    ));

    // VP9 is not supported in MPEG-TS, so it must not attempt copy
    let mut vp9 = hevc8_dts.clone();
    vp9.vcodec = "vp9".into();
    vp9.width = 1280;
    assert!(!hls::video_copy_ok(
        &vp9,
        &cfg,
        "videoCodecs=h264&videoCodecs=vp9&maxWidth=1280"
    ));

    // 4. Master playlist EXT-X-STREAM-INF strings
    let inf_dv81 =
        hls::master_stream_inf(&cfg, &mk_dv(8, 1, false), "stripDoVi=1&audioCodecs=eac3");
    assert!(
        inf_dv81.contains("CODECS=\"hvc1.2.4.L150.B0,ec-3\""),
        "got: {}",
        inf_dv81
    );
    assert!(inf_dv81.contains("VIDEO-RANGE=PQ"), "got: {}", inf_dv81);
    assert!(
        inf_dv81.contains("RESOLUTION=3840x2160"),
        "got: {}",
        inf_dv81
    );

    let inf_dv84 = hls::master_stream_inf(&cfg, &mk_dv(8, 4, false), "stripDoVi=1&audioCodecs=aac");
    assert!(inf_dv84.contains("VIDEO-RANGE=HLG"), "got: {}", inf_dv84);
    assert!(inf_dv84.contains("mp4a.40.2"), "got: {}", inf_dv84);

    let inf_transcode = hls::master_stream_inf(&cfg, &hevc8_dts, "maxWidth=1280");
    assert!(
        inf_transcode.contains("CODECS=\"avc1.64001f,mp4a.40.2\""),
        "got: {}",
        inf_transcode
    );
    assert!(
        inf_transcode.contains("VIDEO-RANGE=SDR"),
        "got: {}",
        inf_transcode
    );
}

#[tokio::test]
async fn test_hlsv2_capacity_probe_reuse_and_dv5_refusal() {
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!("stremio-rs-hls-feat-{}", util::random_token()));
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let count_file = dir.join("probe_count");

    // Fake ffprobe that increments count_file and emits DV 8.1 or DV 5 based on URL token/env
    let fake_probe = format!(
        r#"#!/bin/sh
echo x >> "{}"
case "$*" in
  */*) ;;
esac
if [ -f "{}" ]; then
  cat "{}"
else
  cat <<'JSON'
{{"streams":[{{"index":0,"codec_type":"video","codec_name":"hevc","profile":"Main 10","level":150,"width":3840,"height":2160,"pix_fmt":"yuv420p10le","color_transfer":"smpte2084","bit_rate":"18000000","side_data_list":[{{"side_data_type":"DOVI configuration record","dv_profile":8,"dv_level":6,"dv_bl_signal_compatibility_id":1,"el_present_flag":0}}]}},{{"index":1,"codec_type":"audio","codec_name":"eac3","channels":6,"bit_rate":"640000"}}],"format":{{"format_name":"matroska","duration":"60.0","bit_rate":"18640000"}}}}
JSON
fi
"#,
        count_file.display(),
        dir.join("probe_override.json").display(),
        dir.join("probe_override.json").display(),
    );
    let fake_ffmpeg = r#"#!/bin/sh
out=""
for a in "$@"; do out="$a"; done
d=$(dirname "$out")
printf 'TS' > "$d/seg0.ts"
sleep 30
"#;
    for (name, body) in [("ffprobe", fake_probe), ("ffmpeg", fake_ffmpeg.to_string())] {
        let p = bin.join(name);
        std::fs::write(&p, body).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let (base, app, tmp) = spawn_test_server_with(|cfg| {
        cfg.ffprobe = bin.join("ffprobe").to_string_lossy().into_owned();
        cfg.ffmpeg = bin.join("ffmpeg").to_string_lossy().into_owned();
        cfg.max_transcodes = 1;
        cfg.encoder = "libx264".into();
        cfg.segment_cache_max = 0;
    })
    .await;
    let http = reqwest::Client::new();
    let media_url = format!("{}/samples/hevc.mkv", base);
    let enc = url::form_urlencoded::byte_serialize(media_url.as_bytes()).collect::<String>();

    // 1. /hlsv2/probe populates raw probe cache and exposes dvProfile + dvBlCompatId
    let pr: serde_json::Value = http
        .get(format!("{}/hlsv2/probe?mediaURL={}", base, enc))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pr["streams"][0]["isDoVi"], true);
    assert_eq!(pr["streams"][0]["dvProfile"], 8);
    assert_eq!(pr["streams"][0]["dvBlCompatId"], 1);
    assert_eq!(pr["streams"][0]["isHdr"], true);

    // 2. /hlsv2/dvjob/master.m3u8 reuses cached probe (ffprobe still called only once!)
    let m = http
        .get(format!(
            "{}/hlsv2/dvjob/master.m3u8?mediaURL={}&stripDoVi=1&audioCodecs=eac3",
            base, enc
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(m.status(), 200);
    let master_body = m.text().await.unwrap();
    assert!(
        master_body.contains("CODECS=\"hvc1.2.4.L150.B0,ec-3\""),
        "master: {}",
        master_body
    );
    assert!(
        master_body.contains("VIDEO-RANGE=PQ"),
        "master: {}",
        master_body
    );
    assert!(
        master_body.contains("BANDWIDTH=18640000"),
        "master: {}",
        master_body
    );

    let probe_calls = std::fs::read_to_string(&count_file)
        .unwrap()
        .lines()
        .count();
    assert_eq!(
        probe_calls, 1,
        "start_job_for must reuse probe cached by /hlsv2/probe"
    );

    // 3. Capacity limit enforced on /hlsv2 routes (max_transcodes = 1)
    let over = http
        .get(format!(
            "{}/hlsv2/secondjob/master.m3u8?mediaURL={}",
            base, enc
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(over.status(), 503);

    let over_media = http
        .get(format!(
            "{}/hlsv2/thirdjob/video0.m3u8?mediaURL={}",
            base, enc
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(over_media.status(), 503);

    // Free slot
    hls::kill_all_jobs(&app, "test").await;

    // 4. DV Profile 5 refused with 422
    std::fs::write(
        dir.join("probe_override.json"),
        r#"{"streams":[{"index":0,"codec_type":"video","codec_name":"hevc","profile":"Main 10","level":150,"width":3840,"height":2160,"pix_fmt":"yuv420p10le","side_data_list":[{"side_data_type":"DOVI configuration record","dv_profile":5,"dv_bl_signal_compatibility_id":0,"el_present_flag":0}]},{"index":1,"codec_type":"audio","codec_name":"eac3","channels":6}],"format":{"format_name":"matroska","duration":"60.0"}}"#,
    )
    .unwrap();
    let media_url_p5 = format!("{}/samples/hevc.mkv?p5=1", base);
    let enc_p5 = url::form_urlencoded::byte_serialize(media_url_p5.as_bytes()).collect::<String>();
    let p5_resp = http
        .get(format!(
            "{}/hlsv2/dvp5/master.m3u8?mediaURL={}&stripDoVi=1",
            base, enc_p5
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(p5_resp.status(), 422);
    let p5_body = p5_resp.text().await.unwrap();
    assert!(p5_body.contains("Profile 5"), "p5 body: {}", p5_body);

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&tmp);
}
#[path = "core_contract_tests.rs"]
mod core_contract;

#[cfg(test)]
mod autosync_http_tests {
    use super::*;
    use crate::autosync::parse_cues;
    use axum::http::HeaderMap;

    fn stamp(t: f64, comma: bool) -> String {
        let ms = (t * 1000.0).round() as i64;
        format!(
            "{:02}:{:02}:{:02}{}{:03}",
            ms / 3_600_000,
            (ms / 60_000) % 60,
            (ms / 1000) % 60,
            if comma { "," } else { "." },
            ms % 1000
        )
    }

    fn dialogue(dur: f64, seed: u64) -> Vec<(f64, f64)> {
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
            out.push((t, t + len));
            t += len + 0.4 + rnd() * 4.0;
        }
        out
    }

    fn srt(cues: &[(f64, f64)], scale: f64, offset: f64) -> String {
        let mut s = String::new();
        for (i, (a, b)) in cues.iter().enumerate() {
            let (a, b) = ((a - offset) / scale, (b - offset) / scale);
            s.push_str(&format!(
                "{}\n{} --> {}\nLine {}\n\n",
                i + 1,
                stamp(a, true),
                stamp(b, true),
                i + 1
            ));
        }
        s
    }

    fn ffmpeg(args: &[&str]) -> bool {
        std::process::Command::new("ffmpeg")
            .args(["-v", "error", "-y"])
            .args(args)
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }

    fn wav(path: &std::path::Path, dur: f64, speech: &[(f64, f64)]) {
        let rate = 8000usize;
        let n = (dur * rate as f64) as usize;
        let mut data = Vec::with_capacity(n * 2);
        let mut x = 12345u64;
        for i in 0..n {
            let t = i as f64 / rate as f64;
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
            let noise = ((x >> 40) as f64 / 16777216.0 - 0.5) * 300.0;
            let on = speech.iter().any(|&(a, b)| t >= a && t < b);
            let v = if on {
                // syllable-like amplitude modulation
                let env = 0.6 + 0.4 * (2.0 * std::f64::consts::PI * 4.0 * t).sin();
                9000.0 * env * (2.0 * std::f64::consts::PI * 220.0 * t).sin() + noise
            } else {
                noise
            };
            data.extend_from_slice(&(v as i16).to_le_bytes());
        }
        let mut f = Vec::new();
        f.extend_from_slice(b"RIFF");
        f.extend_from_slice(&(36 + data.len() as u32).to_le_bytes());
        f.extend_from_slice(b"WAVEfmt ");
        f.extend_from_slice(&16u32.to_le_bytes());
        f.extend_from_slice(&1u16.to_le_bytes());
        f.extend_from_slice(&1u16.to_le_bytes());
        f.extend_from_slice(&(rate as u32).to_le_bytes());
        f.extend_from_slice(&(rate as u32 * 2).to_le_bytes());
        f.extend_from_slice(&2u16.to_le_bytes());
        f.extend_from_slice(&16u16.to_le_bytes());
        f.extend_from_slice(b"data");
        f.extend_from_slice(&(data.len() as u32).to_le_bytes());
        f.extend_from_slice(&data);
        std::fs::write(path, f).unwrap();
    }

    async fn serve_dir(dir: std::path::PathBuf) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let router =
            axum::Router::new().fallback(move |uri: axum::http::Uri, headers: HeaderMap| {
                let dir = dir.clone();
                async move {
                    let name = uri.path().trim_start_matches('/').to_string();
                    let Ok(data) = std::fs::read(dir.join(&name)) else {
                        return StatusCode::NOT_FOUND.into_response();
                    };
                    if let Some((a, b)) = headers
                        .get(header::RANGE)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|r| r.trim_start_matches("bytes=").split_once('-'))
                    {
                        let a: usize = a.parse().unwrap_or(0);
                        let b: usize = if b.is_empty() {
                            data.len() - 1
                        } else {
                            b.parse::<usize>()
                                .unwrap_or(data.len() - 1)
                                .min(data.len() - 1)
                        };
                        return Response::builder()
                            .status(206)
                            .header(
                                header::CONTENT_RANGE,
                                format!("bytes {}-{}/{}", a, b, data.len()),
                            )
                            .header(header::ACCEPT_RANGES, "bytes")
                            .body(Body::from(data[a..=b].to_vec()))
                            .unwrap();
                    }
                    (
                        [
                            (header::CONTENT_TYPE, "application/octet-stream"),
                            (header::ACCEPT_RANGES, "bytes"),
                        ],
                        data,
                    )
                        .into_response()
                }
            });
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        format!("http://127.0.0.1:{}", port)
    }

    fn first_cue_start(vtt: &str) -> f64 {
        parse_cues(vtt)[0].start
    }

    #[tokio::test]
    async fn autosync_generated_fixtures() {
        let (base, _app, tmp) = spawn_test_server().await;
        let dur = 1500.0;
        let reference = dialogue(dur, 42);
        std::fs::write(tmp.join("ref.srt"), srt(&reference, 1.0, 0.0)).unwrap();
        let d = dur.to_string();
        let ok = ffmpeg(&[
            "-f",
            "lavfi",
            "-i",
            &format!("color=c=black:s=64x64:r=10:d={}", d),
            "-i",
            tmp.join("ref.srt").to_str().unwrap(),
            "-map",
            "0:v",
            "-map",
            "1:s",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-c:s",
            "srt",
            tmp.join("embedded.mkv").to_str().unwrap(),
        ]) && ffmpeg(&[
            "-f",
            "lavfi",
            "-i",
            &format!("color=c=black:s=64x64:r=10:d={}", d),
            "-i",
            tmp.join("ref.srt").to_str().unwrap(),
            "-map",
            "0:v",
            "-map",
            "1:s",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-c:s",
            "mov_text",
            tmp.join("embedded.mp4").to_str().unwrap(),
        ]);
        if !ok {
            eprintln!("ffmpeg unavailable; skipping autosync fixture test");
            let _ = std::fs::remove_dir_all(tmp);
            return;
        }
        // Audio-only media: speech bursts follow the reference cues.
        wav(&tmp.join("speech.wav"), dur, &reference);
        assert!(ffmpeg(&[
            "-i",
            tmp.join("speech.wav").to_str().unwrap(),
            "-f",
            "lavfi",
            "-i",
            &format!("color=c=black:s=64x64:r=5:d={}", d),
            "-map",
            "1:v",
            "-map",
            "0:a",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-c:a",
            "aac",
            "-shortest",
            tmp.join("audio.mp4").to_str().unwrap(),
        ]));

        let cases: Vec<(&str, f64, f64)> = vec![
            ("late_2.5", 1.0, 2.5),
            ("early_4", 1.0, -4.0),
            ("aligned", 1.0, 0.0),
            ("pal_speedup", 25.0 / 23.976, 1.0),
            ("slow_down", 23.976 / 25.0, -0.5),
        ];
        for (name, scale, off) in &cases {
            std::fs::write(
                tmp.join(format!("{}.srt", name)),
                srt(&reference, *scale, *off),
            )
            .unwrap();
        }
        std::fs::write(
            tmp.join("unrelated.srt"),
            srt(&dialogue(dur, 987), 1.0, 0.0),
        )
        .unwrap();
        let up = serve_dir(tmp.clone()).await;
        let http = reqwest::Client::new();
        let mut report = Vec::new();

        for media in ["embedded.mkv", "embedded.mp4", "audio.mp4"] {
            for (name, scale, off) in cases
                .iter()
                .chain(std::iter::once(&("unrelated", 1.0, 0.0)))
            {
                let url = format!(
                    "{}/subtitles/autosync.json?video={}/{}&from={}/{}.srt",
                    base, up, media, up, name
                );
                let v: serde_json::Value =
                    http.get(&url).send().await.unwrap().json().await.unwrap();
                report.push(format!("{} {} -> {}", media, name, v));
                if *name == "unrelated" {
                    assert_eq!(v["applied"], false, "{} {}", media, v);
                    continue;
                }
                assert_eq!(v["applied"], true, "{} {} {}", media, name, v);
                let want_method = if media == "audio.mp4" {
                    "audio"
                } else {
                    "embedded"
                };
                assert_eq!(v["method"], want_method, "{}", v);
                let tol = if media == "audio.mp4" { 0.15 } else { 0.08 };
                assert!(
                    (v["offsetMs"].as_f64().unwrap() / 1000.0 - off).abs() < tol,
                    "{} {} {}",
                    media,
                    name,
                    v
                );
                assert!(
                    (v["scale"].as_f64().unwrap() - scale).abs() < 1e-4,
                    "{} {} {}",
                    media,
                    name,
                    v
                );
                // The VTT itself is shifted.
                let r = http
                    .get(format!(
                        "{}/subtitles/autosync.vtt?video={}/{}&from={}/{}.srt&offset=1000",
                        base, up, media, up, name
                    ))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(r.headers()["x-autosync-applied"], "1");
                let body = r.text().await.unwrap();
                let expect = reference[0].0 + 1.0;
                assert!(
                    (first_cue_start(&body) - expect).abs() < tol + 0.01,
                    "{} {} first {} want {}",
                    media,
                    name,
                    first_cue_start(&body),
                    expect
                );
            }
        }
        // Cached second call.
        let v: serde_json::Value = http
            .get(format!(
                "{}/subtitles/autosync.json?video={}/embedded.mkv&from={}/late_2.5.srt",
                base, up, up
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(v["cached"], true);
        // Unrelated: VTT unchanged.
        let body = http
            .get(format!(
                "{}/subtitles/autosync.vtt?video={}/embedded.mkv&from={}/unrelated.srt",
                base, up, up
            ))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let orig = std::fs::read_to_string(tmp.join("unrelated.srt")).unwrap();
        let orig_first = parse_cues(&orig)[0].start;
        assert!((first_cue_start(&body) - orig_first).abs() < 0.002);
        for line in &report {
            println!("AUTOSYNC {}", line);
        }
        let _ = std::fs::remove_dir_all(tmp);
    }
}

#[path = "ftp_compat_tests.rs"]
mod ftp_compat;

#[path = "fs_tests.rs"]
mod fs_tests;
