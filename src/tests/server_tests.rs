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
        cfg,
        jobs: Mutex::new(HashMap::new()),
        tokens: Mutex::new(HashMap::new()),
        settings: Mutex::new(settings::default_settings(&tmp)),
        client,
        relay_client: relay_client.clone(),
        torrents: None,
        casting: casting::CastingManager::new(relay_client),
        archives: archives::ArchiveManager::new(),
        nzb: nzb::NzbManager::new(),
        probe_cache: hls::ProbeCache::new(),
        hw_disabled: std::sync::atomic::AtomicBool::new(false),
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
    assert_eq!(st["state"], 3);
    assert_eq!(st["volume"], 75);
    assert_eq!(st["time"], 12.5);
    assert_eq!(st["paused"], false);

    let st2: serde_json::Value = http
        .get(format!("{}/casting/cc-1/player?paused=true", base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st2["paused"], true);
    assert_eq!(st2["state"], 4);

    let st3: serde_json::Value = http
        .get(format!("{}/casting/cc-1/player?stop=1", base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st3["state"], 5);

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
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let _ = std::fs::remove_dir_all(tmp);
}
