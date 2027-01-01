use super::*;
use axum::http::{header, HeaderMap, Method, StatusCode};
use librqbit::{create_torrent, CreateTorrentOptions, ListenerOptions};
use std::net::Ipv4Addr;

pub(super) async fn make_test_engine(
    dir: PathBuf,
    cache_size: u64,
    idle_timeout: Duration,
) -> TorrentEngine {
    let _ = std::fs::create_dir_all(&dir);
    let opts = SessionOptions {
        persistence: None,
        fastresume: false,
        stream_only: true,
        dht: None,
        disable_trackers: true,
        disable_local_service_discovery: true,
        ..SessionOptions::default()
    };
    let session = Session::new_with_opts(dir, opts).await.expect("session");
    let settings = TorrentSettings {
        cache_size,
        ..TorrentSettings::default()
    };
    TorrentEngine {
        session,
        settings: StdMutex::new(settings),
        idle_timeout,
        last_used: Arc::new(StdMutex::new(HashMap::new())),
        active_streams: Arc::new(StdMutex::new(HashMap::new())),
        metrics: Arc::new(StdMutex::new(HashMap::new())),
        active_files: Arc::new(Mutex::new(HashMap::new())),
        prefetched: Arc::new(Mutex::new(HashSet::new())),
        tail_prefetched: Arc::new(Mutex::new(HashSet::new())),
    }
}

async fn start_seeder(
    src_dir: &std::path::Path,
) -> (Arc<Session>, std::net::SocketAddr, Vec<u8>, String) {
    let server_opts = SessionOptions {
        dht: None,
        persistence: None,
        disable_trackers: true,
        disable_local_service_discovery: true,
        listen: Some(ListenerOptions {
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let seeder = Session::new_with_opts(src_dir.to_path_buf(), server_opts)
        .await
        .expect("seeder");
    let addr = seeder.listen_addr().expect("listen addr");
    let spawner = librqbit::spawn_utils::BlockingSpawner::new(2);
    let created = create_torrent(
        src_dir,
        CreateTorrentOptions {
            piece_length: Some(16 * 1024),
            ..Default::default()
        },
        &spawner,
    )
    .await
    .expect("create_torrent");
    let bytes = created.as_bytes().expect("bytes").to_vec();
    let ih = created.info_hash().as_string();
    let handle = seeder
        .add_torrent(
            AddTorrent::from_bytes(bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(src_dir.to_string_lossy().into_owned()),
                ..Default::default()
            }),
        )
        .await
        .expect("add to seeder")
        .into_handle()
        .expect("handle");
    handle.wait_until_completed().await.expect("seeder ready");
    (seeder, addr, bytes, ih)
}

async fn add_seeded_to_engine(
    engine: &TorrentEngine,
    bytes: Vec<u8>,
    peer: std::net::SocketAddr,
    only_files: Option<Vec<usize>>,
) -> Arc<ManagedTorrent> {
    let started = Instant::now();
    let handle = engine
        .session
        .add_torrent(
            AddTorrent::from_bytes(bytes),
            Some(AddTorrentOptions {
                overwrite: true,
                initial_peers: Some(vec![peer]),
                only_files,
                ..Default::default()
            }),
        )
        .await
        .expect("add to client")
        .into_handle()
        .expect("handle");
    handle.wait_until_initialized().await.expect("init");
    let ih = handle.info_hash().as_string();
    engine.touch(&ih);
    engine.record_metadata_ms(&ih, started.elapsed().as_millis() as u64);
    handle
}

pub(super) async fn body_bytes(resp: Response) -> Vec<u8> {
    axum::body::to_bytes(resp.into_body(), 16 * 1024 * 1024)
        .await
        .expect("body")
        .to_vec()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn head_does_not_open_stream_and_stats_expose_new_metrics() {
    let tmp = std::env::temp_dir().join(format!("stremio_rs_t_head_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    let src = tmp.join("src");
    std::fs::create_dir_all(&src).unwrap();
    let data: Vec<u8> = (0..(64 * 1024)).map(|i| (i % 251) as u8).collect();
    std::fs::write(src.join("movie.mkv"), &data).unwrap();

    let (_seeder, addr, bytes, ih) = start_seeder(&src).await;
    let engine = make_test_engine(tmp.join("dl"), 2_000_000_000, Duration::from_secs(300)).await;
    let _h = add_seeded_to_engine(&engine, bytes, addr, Some(vec![0])).await;

    // HEAD must return metadata headers without opening any FileStream.
    let resp = engine
        .handle_stream(&ih, 0, Method::HEAD, &HeaderMap::new(), "")
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(header::CONTENT_LENGTH).unwrap(),
        &(data.len().to_string())
    );
    assert_eq!(engine.active_stream_count(&ih), 0);

    // GET streams the full file and records firstByteMs + bufferedBytes.
    let resp = engine
        .handle_stream(&ih, 0, Method::GET, &HeaderMap::new(), "")
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let got = body_bytes(resp).await;
    assert_eq!(got, data);
    assert_eq!(engine.active_stream_count(&ih), 0);

    let st_resp = engine.handle_stats_one(&ih, Some(0));
    let st: serde_json::Value = serde_json::from_slice(&body_bytes(st_resp).await).unwrap();
    assert_eq!(st["paused"], false);
    assert_eq!(st["activeStreams"], 0);
    assert!(st["metadataMs"].is_u64());
    assert!(st["firstByteMs"].is_u64());
    assert!(st["bufferedBytes"].is_u64());

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ten_concurrent_streams_do_not_deadlock() {
    let tmp = std::env::temp_dir().join(format!("stremio_rs_t_conc_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    let src = tmp.join("src");
    std::fs::create_dir_all(&src).unwrap();
    let data: Vec<u8> = (0..(128 * 1024)).map(|i| ((i * 7) % 253) as u8).collect();
    std::fs::write(src.join("clip.mp4"), &data).unwrap();

    let (_seeder, addr, bytes, ih) = start_seeder(&src).await;
    let engine =
        Arc::new(make_test_engine(tmp.join("dl"), 2_000_000_000, Duration::from_secs(300)).await);
    let _h = add_seeded_to_engine(&engine, bytes, addr, Some(vec![0])).await;

    // Open 10 concurrent GET streams (exceeds librqbit's default 8 blocking permits).
    let mut futs = Vec::new();
    for i in 0..10u64 {
        let eng = engine.clone();
        let ih_c = ih.clone();
        let start = i * 8192;
        let end = start + 8191;
        futs.push(tokio::spawn(async move {
            let mut hdrs = HeaderMap::new();
            hdrs.insert(
                header::RANGE,
                format!("bytes={}-{}", start, end).parse().unwrap(),
            );
            let resp = eng.handle_stream(&ih_c, 0, Method::GET, &hdrs, "").await;
            assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
            let got = body_bytes(resp).await;
            (start as usize, end as usize, got)
        }));
    }

    let results = tokio::time::timeout(Duration::from_secs(15), async {
        let mut out = Vec::new();
        for f in futs {
            out.push(f.await.unwrap());
        }
        out
    })
    .await
    .expect("10 concurrent streams must not deadlock");

    for (start, end, got) in results {
        assert_eq!(got, data[start..=end]);
    }
    assert_eq!(engine.active_stream_count(&ih), 0);
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_pause_resume_and_eviction_protection() {
    let tmp = std::env::temp_dir().join(format!("stremio_rs_t_idle_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    let src = tmp.join("src");
    std::fs::create_dir_all(&src).unwrap();
    let data: Vec<u8> = (0..(48 * 1024)).map(|i| (i % 199) as u8).collect();
    std::fs::write(src.join("ep1.mkv"), &data).unwrap();

    let (_seeder, addr, bytes, ih) = start_seeder(&src).await;
    // Tiny cache_size (1 byte) and short idle timeout (60 ms)
    let engine = make_test_engine(tmp.join("dl"), 1, Duration::from_millis(60)).await;
    let h = add_seeded_to_engine(&engine, bytes, addr, Some(vec![0])).await;

    // Open a stream and hold it open while calling enforce_cache_limit -> must NOT evict.
    let resp = engine
        .handle_stream(&ih, 0, Method::GET, &HeaderMap::new(), "")
        .await;
    assert_eq!(engine.active_stream_count(&ih), 1);
    engine.enforce_cache_limit(None).await;
    assert!(
        engine.find_handle(&ih).is_some(),
        "active torrent must not be evicted"
    );

    // Consume the body so the stream drops.
    let got = body_bytes(resp).await;
    assert_eq!(got, data);
    assert_eq!(engine.active_stream_count(&ih), 0);

    // Wait past idle timeout -> pause_idle_torrents pauses it while keeping it loaded.
    tokio::time::sleep(Duration::from_millis(120)).await;
    let paused_count = engine.pause_idle_torrents().await;
    assert_eq!(paused_count, 1);
    assert!(h.is_paused());

    // Next GET resumes automatically and streams cleanly.
    let mut hdrs = HeaderMap::new();
    hdrs.insert(header::RANGE, "bytes=0-1023".parse().unwrap());
    let resp2 = engine.handle_stream(&ih, 0, Method::GET, &hdrs, "").await;
    assert_eq!(resp2.status(), StatusCode::PARTIAL_CONTENT);
    assert!(!h.is_paused());
    assert_eq!(body_bytes(resp2).await, data[..1024]);

    // Now that no streams are active, enforce_cache_limit evicts the idle torrent.
    engine.enforce_cache_limit(None).await;
    assert!(engine.find_handle(&ih).is_none());

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tail_prefetch_and_next_episode_prefetch_only_after_85_percent() {
    let tmp = std::env::temp_dir().join(format!("stremio_rs_t_pf_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    let src = tmp.join("src");
    std::fs::create_dir_all(&src).unwrap();
    let ep1: Vec<u8> = (0..(96 * 1024)).map(|i| (i % 239) as u8).collect();
    let ep2: Vec<u8> = (0..(64 * 1024)).map(|i| ((i * 3) % 241) as u8).collect();
    std::fs::write(src.join("Show.S01E01.mkv"), &ep1).unwrap();
    std::fs::write(src.join("Show.S01E02.mkv"), &ep2).unwrap();

    let (_seeder, addr, bytes, ih) = start_seeder(&src).await;
    let engine = make_test_engine(tmp.join("dl"), 2_000_000_000, Duration::from_secs(300)).await;
    let h = add_seeded_to_engine(&engine, bytes, addr, Some(vec![0])).await;

    // Identify which index is E01 vs E02
    let (idx1, idx2) = h
        .with_metadata(|m| {
            let mut a = 0;
            let mut b = 1;
            for (i, f) in m.file_infos.iter().enumerate() {
                let s = f.relative_filename.to_string_lossy();
                if s.contains("E01") {
                    a = i;
                } else if s.contains("E02") {
                    b = i;
                }
            }
            (a, b)
        })
        .unwrap();

    // Reading only the first 4 KiB of E01 triggers tail prefetch of E01, NOT next-episode prefetch of E02.
    let mut hdrs = HeaderMap::new();
    hdrs.insert(header::RANGE, "bytes=0-4095".parse().unwrap());
    let resp = engine
        .handle_stream(&ih, idx1, Method::GET, &hdrs, "")
        .await;
    assert_eq!(body_bytes(resp).await, ep1[..4096]);
    assert!(
        engine
            .tail_prefetched
            .lock()
            .await
            .contains(&(ih.to_ascii_lowercase(), idx1)),
        "tail prefetch should trigger once for media file"
    );
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        !engine
            .prefetched
            .lock()
            .await
            .contains(&(ih.to_ascii_lowercase(), idx2)),
        "reading bytes 0..4096 must not trigger next-episode prefetch"
    );

    // Reading past 85% of E01 triggers next-episode prefetch of E02.
    let resp_all = engine
        .handle_stream(&ih, idx1, Method::GET, &HeaderMap::new(), "")
        .await;
    assert_eq!(body_bytes(resp_all).await, ep1);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        engine
            .prefetched
            .lock()
            .await
            .contains(&(ih.to_ascii_lowercase(), idx2)),
        "reading past 85% must trigger next-episode prefetch"
    );

    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn create_generic_blob_invalid_base64_returns_400() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let tmp = std::env::temp_dir().join(format!("stremio_rs_t_b64_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let engine = make_test_engine(tmp.clone(), 1024, Duration::from_secs(60)).await;
        let resp = engine
            .handle_create_generic(br#"{"blob":"!!!not-base64!!!"}"#, "")
            .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let _ = std::fs::remove_dir_all(&tmp);
    });
}
