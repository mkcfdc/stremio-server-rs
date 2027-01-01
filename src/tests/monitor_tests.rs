use super::*;

async fn server(f: impl FnOnce(&mut Config)) -> (String, Shared, std::path::PathBuf) {
    crate::tests::spawn_test_server_with(f).await
}

async fn get_status(base: &str) -> Value {
    let r = reqwest::get(format!("{}/status", base)).await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()[header::CACHE_CONTROL], "no-store");
    r.json().await.unwrap()
}

async fn get_metrics(base: &str) -> String {
    let r = reqwest::get(format!("{}/metrics", base)).await.unwrap();
    assert_eq!(r.status(), 200);
    assert!(r.headers()[header::CONTENT_TYPE]
        .to_str()
        .unwrap()
        .starts_with("text/plain; version=0.0.4"));
    r.text().await.unwrap()
}

fn job(app: &App, name: &str, route: &'static str, encoder: &str) -> crate::hls::Job {
    crate::hls::Job {
        token: format!("token-secret-{}", name),
        dir: app.cfg.cache.join("Private Movie Title"),
        child: None,
        touched: Instant::now(),
        query: "key=secret-key".into(),
        encoder_used: encoder.into(),
        fell_back: false,
        probe: crate::hls::Probe {
            vcodec: "hevc".into(),
            ok: true,
            ..Default::default()
        },
        encode_start_seg: 0,
        last_restart: Instant::now(),
        seek_lock: Arc::new(tokio::sync::Mutex::new(())),
        pending_seek: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        cache_key: None,
        source_url: "https://addon.example/secret-key/Private.Movie.mkv".into(),
        cache_hits: 0,
        cache_misses: 0,
        last_req_seg: 0,
        cache_tracking: Mutex::new(crate::hls::CacheTracking::default()),
        route,
        copy_segments_done: false,
    }
}

#[tokio::test]
async fn status_and_metrics_report_aggregates_without_private_data() {
    let (base, app, tmp) = server(|c| c.segment_cache_max = 1024 * 1024).await;
    let initial = get_status(&base).await;
    assert_eq!(initial["healthy"], true);
    assert_eq!(initial["version"], SERVER_VERSION);
    assert_eq!(initial["streams"]["active"], 0);
    assert_eq!(initial["conversions"]["active"], 0);
    assert_eq!(initial["torrents"]["active"], 0);
    assert_eq!(initial["encoder"]["current"], "libx264");
    assert_eq!(initial["encoder"]["hardwareFallback"], false);
    assert_eq!(initial["https"]["state"], "disabled");
    assert_eq!(initial["https"]["certExpiresAt"], 0);
    assert!(initial["https"]["url"].is_null());
    if cfg!(target_os = "linux") {
        assert!(initial["process"]["rssBytes"].as_u64().unwrap() > 0);
    }

    let info_hash = "0123456789abcdef0123456789abcdef01234567";
    {
        let mut jobs = app.jobs.lock().await;
        jobs.insert(info_hash.into(), job(&app, "a", "hlsv2", "h264_vaapi"));
        jobs.insert("second".into(), job(&app, "b", "roku", "libx264"));
    }
    app.tokens.lock().await.insert(
        "secret-token".into(),
        "https://example.com/secret-key".into(),
    );
    let key = crate::hls::segcache::cache_key("source", "", "profile");
    let missing = crate::hls::segcache::cache_key("missing", "", "profile");
    app.seg_cache.put(&key, 0, b"123456789").await;
    assert!(app.seg_cache.get(&key, 0).await.is_some());
    assert!(app.seg_cache.get(&missing, 0).await.is_none());

    let v = get_status(&base).await;
    let cache: Value = reqwest::get(format!("{}/cache", base))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(v["conversions"]["active"], 2);
    assert_eq!(v["conversions"]["hlsv2"], 1);
    assert_eq!(v["conversions"]["roku"], 1);
    assert_eq!(v["streams"]["active"], 2);
    assert_eq!(v["segmentCache"]["entries"], 1);
    assert_eq!(v["segmentCache"]["bytes"], 9);
    assert_eq!(v["segmentCache"]["hitRate"], 0.5);
    for k in ["entries", "bytes", "hits", "misses", "hitRate", "maxBytes"] {
        assert_eq!(v["segmentCache"][k], cache[k], "{}", k);
    }

    app.hw_disabled.store(true, R);
    let text = get_metrics(&base).await;
    let after = get_status(&base).await;
    assert_eq!(after["encoder"]["hardwareFallback"], true);
    assert!(text.contains("stremio_rs_up 1\n"));
    assert!(text.contains("stremio_rs_conversions_active{route=\"hlsv2\"} 1\n"));
    assert!(text.contains("stremio_rs_conversions_active{route=\"roku\"} 1\n"));
    assert!(text.contains("stremio_rs_encoder_hardware_fallback 1\n"));
    assert!(text.contains("stremio_rs_segment_cache_entries 1\n"));
    assert!(text.contains("stremio_rs_segment_cache_bytes 9\n"));
    assert!(text.contains("stremio_rs_segment_cache_hit_ratio 0.5\n"));

    for output in [after.to_string(), text.clone()] {
        for secret in [
            info_hash,
            "secret",
            "Private",
            "addon.example",
            "http://",
            "https://",
            tmp.to_str().unwrap(),
            key.as_str(),
        ] {
            assert!(!output.contains(secret), "leaked {:?}: {}", secret, output);
        }
    }
    assert_valid_prometheus(&text);
    app.jobs.lock().await.clear();
    let _ = std::fs::remove_dir_all(tmp);
}

fn assert_valid_prometheus(text: &str) {
    let mut types = std::collections::HashSet::new();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let name = rest.split_whitespace().next().unwrap();
            assert!(name.starts_with("stremio_rs_"));
            assert!(types.insert(name.to_string()), "duplicate type {}", name);
        } else if line.starts_with("# HELP ") {
            continue;
        } else {
            let (sample, value) = line.rsplit_once(' ').unwrap();
            let name = sample.split('{').next().unwrap();
            assert!(types.contains(name), "missing type for {}", line);
            value.parse::<f64>().unwrap();
        }
    }
}

#[tokio::test]
async fn monitoring_does_not_wait_for_busy_components() {
    let (base, app, tmp) = server(|c| c.segment_cache_max = 1024 * 1024).await;
    let key = crate::hls::segcache::cache_key("source", "", "profile");
    app.seg_cache.put(&key, 0, b"cached").await;
    app.jobs
        .lock()
        .await
        .insert("a".into(), job(&app, "a", "hlsv2", "h264_vaapi"));
    let first = get_status(&base).await;
    assert_eq!(first["encoder"]["current"], "h264_vaapi");
    assert_eq!(first["encoder"]["hardware"], true);

    let jobs = app.jobs.lock().await;
    let cache = app.seg_cache.hold_for_test().await;
    let v = tokio::time::timeout(Duration::from_secs(2), get_status(&base))
        .await
        .expect("status must not wait for locks");
    let m = tokio::time::timeout(Duration::from_secs(2), get_metrics(&base))
        .await
        .expect("metrics must not wait for locks");
    assert_eq!(v["conversions"]["hlsv2"], 1);
    assert_eq!(v["segmentCache"]["entries"], 1);
    assert_eq!(v["segmentCache"]["bytes"], 6);
    assert!(m.contains("stremio_rs_segment_cache_bytes 6\n"));
    drop(cache);
    drop(jobs);
    app.jobs.lock().await.clear();
    let _ = std::fs::remove_dir_all(tmp);
}

#[tokio::test]
async fn disabled_monitoring_returns_not_found() {
    let (base, app, tmp) = server(|c| {
        c.metrics = false;
        // Disabled monitoring must not be forwarded to an upstream server.
        c.upstream = "http://127.0.0.1:9".into();
    })
    .await;
    for path in ["/status", "/metrics"] {
        let r = reqwest::get(format!("{}{}", base, path)).await.unwrap();
        assert_eq!(r.status(), 404);
    }
    let r = reqwest::get(format!("{}/health", base)).await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(app.monitor.counters.http_4xx.load(R), 0);
    for v in ["0", "false", "OFF", "no"] {
        assert!(!parse_enabled(v));
    }
    for v in ["1", "true", "on", ""] {
        assert!(parse_enabled(v));
    }
    let _ = std::fs::remove_dir_all(tmp);
}

#[tokio::test]
async fn direct_proxy_streams_and_http_errors_are_counted() {
    use futures_util::StreamExt;
    let (base, app, tmp) = server(|_| {}).await;
    let release = Arc::new(tokio::sync::Notify::new());
    let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = upstream.local_addr().unwrap();
    let rel = release.clone();
    let router = axum::Router::new().route(
        "/video",
        axum::routing::get(move || {
            let rel = rel.clone();
            async move {
                let first = futures_util::stream::iter(vec![Ok::<_, std::io::Error>(
                    Bytes::from_static(b"first"),
                )]);
                let last = futures_util::stream::once(async move {
                    rel.notified().await;
                    Ok::<_, std::io::Error>(Bytes::from_static(b"last"))
                });
                Body::from_stream(first.chain(last))
            }
        }),
    );
    let task = tokio::spawn(async move {
        let _ = axum::serve(upstream, router).await;
    });

    let client = reqwest::Client::new();
    let target = format!("http://{}/video?token=private", up_addr);
    let encoded: String = url::form_urlencoded::byte_serialize(target.as_bytes()).collect();
    let mut resp = client
        .get(format!("{}/proxy?url={}", base, encoded))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.chunk().await.unwrap().unwrap().as_ref(), b"first");
    let v = get_status(&base).await;
    assert_eq!(v["streams"]["direct"], 1);
    assert_eq!(v["streams"]["total"], 1);
    assert_eq!(v["streams"]["bytesSent"], 5);
    release.notify_one();
    assert_eq!(resp.bytes().await.unwrap().as_ref(), b"last");

    for _ in 0..50 {
        if app.monitor.counters.active_streams.load(R) == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let v = get_status(&base).await;
    assert_eq!(v["streams"]["direct"], 0);
    assert_eq!(v["streams"]["bytesSent"], 9);

    client
        .get(format!("{}/missing", base))
        .send()
        .await
        .unwrap();
    client
        .get(format!("{}/proxy?url=http%3A%2F%2F127.0.0.1%3A9%2Fx", base))
        .send()
        .await
        .unwrap();
    let v = get_status(&base).await;
    assert_eq!(v["errors"]["http4xx"], 1);
    assert_eq!(v["errors"]["http5xx"], 1);
    assert_eq!(v["errors"]["total"], 1);
    task.abort();
    let _ = std::fs::remove_dir_all(tmp);
}

#[tokio::test]
async fn dropped_and_failed_streams_release_active_count() {
    use http_body::Body as _;
    let c = Arc::new(Counters::default());
    let body = Body::from("012345");
    let resp = track(
        Response::builder()
            .header(header::CONTENT_LENGTH, "6")
            .body(body)
            .unwrap(),
        &c,
    );
    assert_eq!(c.active_streams.load(R), 1);
    assert_eq!(resp.body().size_hint().exact(), Some(6));
    drop(resp);
    assert_eq!(c.active_streams.load(R), 0);

    let stream = futures_util::stream::iter(vec![Err::<Bytes, _>(std::io::Error::other("broken"))]);
    let resp = track(Response::new(Body::from_stream(stream)), &c);
    let mut body = resp.into_body();
    let frame = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await;
    assert!(matches!(frame, Some(Err(_))));
    assert_eq!(c.stream_errors.load(R), 1);
    assert_eq!(c.active_streams.load(R), 0);
}

#[test]
fn direct_stream_routes_are_classified() {
    let ih = "0123456789abcdef0123456789abcdef01234567";
    for p in [
        "/proxy".to_string(),
        "/proxy/opts/x".into(),
        format!("/{}/0", ih),
        format!("/{}/1/movie.mkv", ih),
        "/zip/stream".into(),
        "/nzb/stream/key/file".into(),
        "/ftp/stream/key/file".into(),
        "/casting/transcode".into(),
    ] {
        assert!(is_direct_stream(&p), "{}", p);
    }
    for p in [
        "/status".to_string(),
        "/src/token".into(),
        "/hlsv2/id/0/seg0.ts".into(),
        format!("/{}/stats.json", ih),
        format!("/{}/0/stats.json", ih),
        format!("/{}/0/thumb.jpg", ih),
        "/ftp/create".into(),
        "/nzb/create".into(),
    ] {
        assert!(!is_direct_stream(&p), "{}", p);
    }
}

#[test]
fn process_statistics_are_parsed() {
    let stat = "42 (odd ) name) S 1 2 3 4 5 6 7 8 9 10 120 30 0 0 20 0 1 0 100 1000 10";
    assert_eq!(parse_cpu_ticks(stat), Some(150));
    assert_eq!(parse_cpu_ticks("bad"), None);
    assert_eq!(parse_rss("Name:\tx\nVmRSS:\t  2048 kB\n"), 2048 * 1024);
    assert_eq!(cpu_percent(150, Duration::from_secs(3), 100.0), 50.0);
    assert_eq!(cpu_percent(1, Duration::ZERO, 100.0), 0.0);
}
