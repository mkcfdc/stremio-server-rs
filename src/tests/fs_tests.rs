//! Unit and live integration tests for the unified remote-file layer (/fs/:source/*path)
//! and legacy FTP weakness fixes (pooling, EPSV/IPv6, redacted Debug, CR/LF defense, LRU).

use super::*;
use crate::fs::cache::{BlockKey, FsBlockCache, FS_BLOCK_SIZE};
use crate::fs::config::{parse_sources_json, SecretString, SourceConfig, SourceKind};
use crate::fs::path::{
    ensure_within_posix_root, join_posix_root, join_smb_root, normalize_rel_path,
    reject_control_chars, validate_source_name,
};
use crate::fs::{
    BoxFuture, DirEntry, FileStat, FsError, FsManager, ListPage, OpenHandle, PositionalFile,
    RemoteBackend,
};
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[test]
fn fs_path_normalization_and_traversal_defense() {
    assert_eq!(
        normalize_rel_path("Movies/Some%20Movie/clip.mkv", false).unwrap(),
        "Movies/Some Movie/clip.mkv"
    );
    // Double-decoding must NOT occur (%252e%252e stays literal "%2e%2e", never "..")
    assert_eq!(
        normalize_rel_path("%252e%252e/movie.mkv", false).unwrap(),
        "%2e%2e/movie.mkv"
    );
    assert!(normalize_rel_path("../secret.txt", false).is_err());
    assert!(normalize_rel_path("a/../../secret.txt", false).is_err());
    assert!(normalize_rel_path("%2e%2e/secret.txt", false).is_err());
    assert!(normalize_rel_path("a/%2f/b", false).is_err());
    assert!(normalize_rel_path("a/b%00c", false).is_err());
    assert!(normalize_rel_path("a/b%0d%0ac", false).is_err());
    assert!(normalize_rel_path("a\\b.mkv", false).is_err());
    assert_eq!(normalize_rel_path("a\\b.mkv", true).unwrap(), "a/b.mkv");
    assert!(normalize_rel_path("a\\..\\b.mkv", true).is_err());
    assert!(normalize_rel_path("", false).is_err());

    assert_eq!(
        join_posix_root("/srv/media", "sub/a.mkv"),
        "/srv/media/sub/a.mkv"
    );
    assert_eq!(join_posix_root("", "a.mkv"), "/a.mkv");
    assert_eq!(join_smb_root("Movies", "sub/a.mkv"), "Movies/sub/a.mkv");
    assert_eq!(join_smb_root("", "sub/a.mkv"), "sub/a.mkv");

    assert!(ensure_within_posix_root("/srv/media/a/b.mkv", "/srv/media").is_ok());
    assert!(ensure_within_posix_root("/srv/media", "/srv/media").is_ok());
    assert!(ensure_within_posix_root("/srv/media2/a.mkv", "/srv/media").is_err());
    assert!(ensure_within_posix_root("/etc/passwd", "/srv/media").is_err());

    assert!(validate_source_name("nas-1_main.lan").is_ok());
    assert!(validate_source_name("..").is_err());
    assert!(validate_source_name("a/b").is_err());
    assert!(validate_source_name("").is_err());
    assert!(reject_control_chars("ok-value", "x").is_ok());
    assert!(reject_control_chars("bad\r\nQUIT", "x").is_err());
    assert!(reject_control_chars("bad\0null", "x").is_err());
}

#[test]
fn fs_config_parsing_and_secret_redaction() {
    let dir = std::env::temp_dir().join(format!("stremio-fs-cfg-{}", random_token()));
    std::fs::create_dir_all(&dir).unwrap();
    let pw_file = dir.join("nas.pw");
    std::fs::write(&pw_file, "super-secret-nas-pw\n").unwrap();

    let raw = serde_json::json!({
        "sources": {
            "nas": {
                "type": "smb",
                "host": "192.168.0.10",
                "share": "media",
                "root": "Movies",
                "username": "stremio",
                "password_file": pw_file.to_str().unwrap()
            },
            "nfs1": {
                "type": "nfs",
                "host": "192.168.0.10",
                "export": "/volume1/media",
                "version": "3"
            }
        }
    })
    .to_string();

    let parsed = parse_sources_json(&raw).unwrap();
    assert_eq!(parsed.len(), 2);
    let nas = &parsed["nas"];
    assert_eq!(nas.kind, SourceKind::Smb);
    assert_eq!(nas.port, 445);
    assert_eq!(
        nas.password.as_ref().unwrap().expose(),
        "super-secret-nas-pw"
    );

    // Debug and Display MUST NEVER expose secrets
    let dbg = format!("{:?}", nas);
    assert!(
        !dbg.contains("super-secret-nas-pw"),
        "secret leaked in Debug: {}",
        dbg
    );
    assert!(dbg.contains("[REDACTED]"));
    assert_eq!(format!("{}", nas.password.as_ref().unwrap()), "[REDACTED]");

    // Validation errors
    assert!(parse_sources_json(r#"{"sources":{"bad":{"type":"smb","host":"1.2.3.4"}}}"#).is_err());
    assert!(parse_sources_json(r#"{"sources":{"bad":{"type":"nfs","host":"1.2.3.4"}}}"#).is_err());
    assert!(
        parse_sources_json(r#"{"sources":{"../bad":{"type":"ftp","host":"1.2.3.4"}}}"#).is_err()
    );
    assert!(
        parse_sources_json(r#"{"sources":{"bad":{"type":"ftp","host":"1.2.3.4\r\nQUIT"}}}"#)
            .is_err()
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn ftp_spec_debug_redacts_password_and_url_checks_ipv6_and_crlf() {
    let spec = crate::ftp::FtpSpec {
        host: "127.0.0.1".into(),
        port: 21,
        user: "alice".into(),
        pass: SecretString::new("top-secret-ftp-pass"),
        filepath: "/movie.mp4".into(),
        size: 100,
        supports_seek: true,
        stream_url: "/ftp/stream/k/movie.mp4".into(),
        ftps: false,
    };
    let dbg = format!("{:?}", spec);
    assert!(
        !dbg.contains("top-secret-ftp-pass"),
        "FtpSpec Debug leaked password: {}",
        dbg
    );
    assert!(dbg.contains("[REDACTED]"));

    // IPv6 URL support
    let (host, port, user, pass, path, ftps) =
        crate::ftp::parse_ftp_url("ftps://u:p@[::1]:2121/dir/v.mkv").unwrap();
    assert_eq!(host, "::1");
    assert_eq!(port, 2121);
    assert_eq!(user, "u");
    assert_eq!(pass, "p");
    assert_eq!(path, "/dir/v.mkv");
    assert!(ftps);

    // CR/LF injection rejected
    assert!(crate::ftp::parse_ftp_url("ftp://127.0.0.1:21/ok%0d%0aQUIT").is_err());
    assert!(crate::ftp::parse_ftp_url("ftp://u%0d%0a:p@127.0.0.1:21/file").is_err());
}

#[tokio::test]
async fn ftp_manager_uses_lru_eviction_instead_of_clear() {
    let mgr = crate::ftp::FtpManager::new();
    for i in 0..70u64 {
        let key = format!("k{:02}", i);
        mgr.insert_spec(
            key.clone(),
            crate::ftp::FtpSpec {
                host: "127.0.0.1".into(),
                port: 21,
                user: "u".into(),
                pass: SecretString::new("p"),
                filepath: format!("/{}.mp4", i),
                size: i,
                supports_seek: true,
                stream_url: format!("/ftp/stream/{}/{}.mp4", key, i),
                ftps: false,
            },
        )
        .await;
        // Touch k00 right before eviction to verify LRU keeps recently used entries
        if i == 63 {
            let _ = mgr.get_spec("k00").await;
        }
    }
    let map_len = mgr.streams.lock().await.len();
    assert_eq!(map_len, 64, "LRU must retain 64 entries, not clear all");
    assert!(
        mgr.get_spec("k00").await.is_some(),
        "recently touched k00 must survive LRU"
    );
    assert!(
        mgr.get_spec("k69").await.is_some(),
        "newest entry k69 must survive"
    );
    assert!(
        mgr.get_spec("k01").await.is_none(),
        "oldest untouched k01 must be evicted"
    );
}

#[tokio::test]
async fn fs_block_cache_single_flight_invalidation_and_head_tail_pinning() {
    let cache = FsBlockCache::new(6 * FS_BLOCK_SIZE as usize);
    let fetches = Arc::new(AtomicUsize::new(0));

    let k0 = BlockKey {
        source: "s".into(),
        path: "m.mkv".into(),
        size: 10 * 1024 * 1024,
        mtime: Some(1000),
        file_id: Some("1".into()),
        block_index: 0, // head (pinned)
    };

    // 8 concurrent callers -> exactly 1 backend fetch (single-flight)
    let mut handles = Vec::new();
    for _ in 0..8 {
        let c = cache.clone();
        let k = k0.clone();
        let f = fetches.clone();
        handles.push(tokio::spawn(async move {
            c.get_or_fetch(k, move || async move {
                f.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                Ok(Bytes::from(vec![0xAB; FS_BLOCK_SIZE as usize]))
            })
            .await
            .unwrap()
        }));
    }
    for h in handles {
        assert_eq!(h.await.unwrap().len(), FS_BLOCK_SIZE as usize);
    }
    assert_eq!(fetches.load(Ordering::SeqCst), 1);

    // Different mtime -> cache miss (prevents mixing blocks from a replaced file)
    let mut k0_new = k0.clone();
    k0_new.mtime = Some(2000);
    assert!(cache.get(&k0_new).await.is_none());

    // Fill cache with non-pinned middle blocks (indices 10..20) and verify pinned head block k0 survives
    for idx in 10..20u64 {
        let km = BlockKey {
            block_index: idx,
            ..k0.clone()
        };
        cache
            .put(km, Bytes::from(vec![idx as u8; FS_BLOCK_SIZE as usize]))
            .await;
    }
    assert!(
        cache.get(&k0).await.is_some(),
        "head block (first 1 MiB) should be preferentially retained over middle blocks"
    );
}

struct MockPosBackend {
    data: Arc<Vec<u8>>,
    reads: Arc<AtomicUsize>,
    fail_once: Arc<AtomicUsize>,
    short_read_cap: usize,
}

struct MockPosFile {
    data: Arc<Vec<u8>>,
    reads: Arc<AtomicUsize>,
    fail_once: Arc<AtomicUsize>,
    short_read_cap: usize,
}

impl PositionalFile for MockPosFile {
    fn stat(&self) -> FileStat {
        FileStat {
            size: self.data.len() as u64,
            mtime: Some(1700000000),
            file_id: Some("mock-1".into()),
            is_dir: false,
            supports_seek: true,
        }
    }

    fn max_read_size(&self) -> usize {
        self.short_read_cap
    }

    fn read_at(&self, offset: u64, len: usize) -> BoxFuture<'_, Result<Bytes, FsError>> {
        let data = self.data.clone();
        let reads = self.reads.clone();
        let fail_once = self.fail_once.clone();
        let cap = self.short_read_cap;
        Box::pin(async move {
            reads.fetch_add(1, Ordering::SeqCst);
            if fail_once.load(Ordering::SeqCst) > 0
                && fail_once
                    .compare_exchange(1, 0, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                return Err(FsError::Io("simulated transient disconnect".into()));
            }
            let start = (offset as usize).min(data.len());
            // Return half-size short read to test short-read gap filling
            let take = len.min(cap / 2 + 1).min(data.len() - start);
            Ok(Bytes::copy_from_slice(&data[start..start + take]))
        })
    }
}

impl RemoteBackend for MockPosBackend {
    fn kind(&self) -> SourceKind {
        SourceKind::Smb
    }

    fn stat(&self, _rel_path: &str) -> BoxFuture<'_, Result<FileStat, FsError>> {
        let len = self.data.len() as u64;
        Box::pin(async move {
            Ok(FileStat {
                size: len,
                mtime: Some(1700000000),
                file_id: Some("mock-1".into()),
                is_dir: false,
                supports_seek: true,
            })
        })
    }

    fn open(&self, _rel_path: &str) -> BoxFuture<'_, Result<OpenHandle, FsError>> {
        let f = MockPosFile {
            data: self.data.clone(),
            reads: self.reads.clone(),
            fail_once: self.fail_once.clone(),
            short_read_cap: self.short_read_cap,
        };
        Box::pin(async move { Ok(OpenHandle::Positional(Arc::new(f))) })
    }

    fn list(
        &self,
        _rel_path: &str,
        _cursor: Option<&str>,
        _limit: usize,
    ) -> BoxFuture<'_, Result<ListPage, FsError>> {
        Box::pin(async move {
            Ok(ListPage {
                entries: vec![DirEntry {
                    name: "movie.bin".into(),
                    is_dir: false,
                    size: 0,
                    mtime: None,
                }],
                next_cursor: None,
            })
        })
    }
}

#[tokio::test]
async fn fs_readahead_handles_short_reads_unaligned_ranges_and_retry() {
    let data: Vec<u8> = (0..(2 * 1024 * 1024u32))
        .map(|i| ((i.wrapping_mul(31) + 7) & 0xff) as u8)
        .collect();
    let reads = Arc::new(AtomicUsize::new(0));
    let fail_once = Arc::new(AtomicUsize::new(1));
    let backend: Arc<dyn RemoteBackend> = Arc::new(MockPosBackend {
        data: Arc::new(data.clone()),
        reads: reads.clone(),
        fail_once,
        short_read_cap: 64 * 1024,
    });
    let cache = FsBlockCache::new(16 * 1024 * 1024);
    let budget = Arc::new(tokio::sync::Semaphore::new(64));

    let handle = match backend.open("movie.bin").await.unwrap() {
        OpenHandle::Positional(p) => p,
        _ => unreachable!(),
    };
    let stat = handle.stat();
    let start = 123_456u64;
    let end = 1_123_455u64;
    let mut stream = crate::fs::readahead::spawn_positional_range_stream(
        backend.clone(),
        "mock".into(),
        "movie.bin".into(),
        stat,
        handle,
        cache.clone(),
        budget,
        start,
        end,
        false,
    );
    let mut out = Vec::new();
    while let Some(chunk) = futures_util::StreamExt::next(&mut stream).await {
        out.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(out.as_slice(), &data[start as usize..=end as usize]);

    // Second read of same range should come 100% from cache (0 additional backend reads)
    let reads_before = reads.load(Ordering::SeqCst);
    let handle2 = match backend.open("movie.bin").await.unwrap() {
        OpenHandle::Positional(p) => p,
        _ => unreachable!(),
    };
    let mut stream2 = crate::fs::readahead::spawn_positional_range_stream(
        backend,
        "mock".into(),
        "movie.bin".into(),
        handle2.stat(),
        handle2,
        cache,
        Arc::new(tokio::sync::Semaphore::new(64)),
        start,
        end,
        true,
    );
    let mut out2 = Vec::new();
    while let Some(chunk) = futures_util::StreamExt::next(&mut stream2).await {
        out2.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(out2.as_slice(), &data[start as usize..=end as usize]);
    assert_eq!(reads.load(Ordering::SeqCst), reads_before);
}

#[tokio::test]
async fn fs_http_route_rejects_unknown_source_and_traversal() {
    let (base, _app, tmp) = spawn_test_server().await;
    let http = reqwest::Client::new();

    let r1 = http
        .get(format!("{}/fs/unknown/a.mkv", base))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 404);

    let r2 = http
        .get(format!("{}/fs/unknown/%2e%2e/etc/passwd", base))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 404);

    let _ = std::fs::remove_dir_all(tmp);
}

/// Deterministic byte value matching the 64 MiB & 256 KiB test fixtures on rs59-net.
fn expected_fixture_byte(offset: u64) -> u8 {
    let blk = (offset / 65536) as u32;
    let within = (offset % 65536) as usize;
    if within < 4 {
        blk.to_be_bytes()[within]
    } else {
        ((within * 31 + 17) & 0xff) as u8
    }
}

fn verify_fixture_slice(offset: u64, data: &[u8], label: &str) {
    for (i, &b) in data.iter().enumerate() {
        let want = expected_fixture_byte(offset + i as u64);
        assert_eq!(
            b,
            want,
            "{}: byte mismatch at offset {} (got {:#x}, want {:#x})",
            label,
            offset + i as u64,
            b,
            want
        );
    }
}

/// Live end-to-end integration test against real local test servers on rs59-net:
/// FTP, explicit FTPS, SFTP (password + ed25519 key + host_key), SMB2/3, NFSv4.1, NFSv3,
/// plus ffprobe/HLS loopback HTTP verification.
/// Runs when `RS59_LIVE_TESTS=1` is set.
#[tokio::test]
async fn fs_live_all_protocols_and_loopback_hls_probe() {
    if std::env::var("RS59_LIVE_TESTS").as_deref() != Ok("1") {
        return;
    }

    let sftp_key_path =
        std::env::var("RS59_SFTP_KEY_FILE").unwrap_or_else(|_| "/keys/id_ed25519".to_string());
    let sftp_host_key = std::env::var("RS59_SFTP_HOST_KEY").ok();

    let mut sources_json = serde_json::json!({
        "sources": {
            "ftp": {
                "type": "ftp",
                "host": "rs59-ftp",
                "port": 21,
                "root": "",
                "username": "testuser",
                "password": "testpass"
            },
            "ftps": {
                "type": "ftps",
                "host": "rs59-ftp",
                "port": 21,
                "root": "",
                "username": "testuser",
                "password": "testpass",
                "tls_insecure": true
            },
            "sftp-pw": {
                "type": "sftp",
                "host": "rs59-sftp",
                "port": 22,
                "root": "/srv/media",
                "username": "testuser",
                "password": "testpass"
            },
            "sftp-key": {
                "type": "sftp",
                "host": "rs59-sftp",
                "port": 22,
                "root": "/srv/media",
                "username": "testuser",
                "private_key_file": sftp_key_path,
                "host_key": sftp_host_key
            },
            "sftp-badkey": {
                "type": "sftp",
                "host": "rs59-sftp",
                "port": 22,
                "root": "/srv/media",
                "username": "testuser",
                "password": "testpass",
                "host_key": "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            },
            "smb": {
                "type": "smb",
                "host": "rs59-smb",
                "port": 445,
                "share": "media",
                "root": "",
                "username": "testuser",
                "password": "testpass"
            },
            "nfs4": {
                "type": "nfs",
                "host": "rs59-nfs",
                "port": 2049,
                "export": "/srv/media",
                "version": "4.1",
                "uid": 0,
                "gid": 0,
                "noresvport": true
            },
            "nfs3": {
                "type": "nfs",
                "host": "rs59-nfs",
                "port": 2049,
                "export": "/srv/media",
                "version": "3",
                "mountport": 20048,
                "uid": 0,
                "gid": 0,
                "noresvport": true
            }
        }
    });
    if sftp_host_key.is_none() {
        sources_json["sources"]["sftp-key"]
            .as_object_mut()
            .unwrap()
            .remove("host_key");
    }

    let cfgs: HashMap<String, SourceConfig> =
        parse_sources_json(&sources_json.to_string()).unwrap();
    let fs_mgr = FsManager::from_configs(cfgs, 64 * 1024 * 1024);

    let (base, app, tmp) = spawn_test_server_with(|_| {}).await;
    // Spin up a second router using our configured FsManager
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut cfg2 = app.cfg.clone();
    cfg2.port = port;
    let app2: Shared = Arc::new(App {
        monitor: crate::monitor::Monitor::new(&cfg2),
        bif: crate::bif::BifManager::new(&cfg2.cache, cfg2.bif_cache_max, cfg2.bif_interval_secs),
        cfg: cfg2,
        jobs: Mutex::new(HashMap::new()),
        tokens: Mutex::new(HashMap::new()),
        settings: Mutex::new(settings::default_settings(&tmp)),
        client: app.client.clone(),
        relay_client: app.relay_client.clone(),
        torrents: None,
        casting: casting::CastingManager::new(app.relay_client.clone()),
        archives: archives::ArchiveManager::new(),
        nzb: nzb::NzbManager::new(),
        probe_cache: hls::ProbeCache::new(),
        hw_disabled: std::sync::atomic::AtomicBool::new(false),
        fs: fs_mgr.clone(),
        disc: Arc::new(crate::disc::DiscManager::new()),
        ftp: ftp::FtpManager::new(),
        seg_cache: crate::hls::segcache::SegCache::open(
            &tmp,
            0,
            std::time::Duration::from_secs(60),
        ),
        tls: app.tls.clone(),
    });
    tokio::spawn(async move {
        let _ = axum::serve(listener, build_router(app2)).await;
    });
    let live_base = format!("http://127.0.0.1:{}", port);
    let _ = base;
    let http = reqwest::Client::new();

    // Verify bad host key is rejected on SFTP
    let bad = http
        .head(format!("{}/fs/sftp-badkey/small.bin", live_base))
        .send()
        .await
        .unwrap();
    assert_eq!(
        bad.status(),
        502,
        "mismatched SFTP host_key must be rejected"
    );

    let protocols = ["ftp", "ftps", "sftp-pw", "sftp-key", "smb", "nfs4", "nfs3"];
    for proto in protocols {
        // 1. HEAD 64 MiB file
        let head = http
            .head(format!("{}/fs/{}/test64m.bin", live_base, proto))
            .send()
            .await
            .unwrap();
        if head.status() != 200 {
            let g = http
                .get(format!("{}/fs/{}/test64m.bin", live_base, proto))
                .header("Range", "bytes=0-15")
                .send()
                .await
                .unwrap();
            let gs = g.status();
            let gb = g.text().await.unwrap_or_default();
            panic!(
                "{}: HEAD failed ({}), GET={} body={}",
                proto,
                head.status(),
                gs,
                gb
            );
        }
        assert_eq!(
            head.headers().get("content-length").unwrap(),
            "67108864",
            "{}: wrong content-length",
            proto
        );
        assert_eq!(head.headers().get("accept-ranges").unwrap(), "bytes");

        // 2. Nested file GET
        let nested = http
            .get(format!("{}/fs/{}/sub/nested.txt", live_base, proto))
            .send()
            .await
            .unwrap();
        assert_eq!(nested.status(), 200, "{}: nested.txt GET failed", proto);
        assert_eq!(
            nested.bytes().await.unwrap().as_ref(),
            b"hello from nested remote file\n"
        );

        // 3. Full 256 KiB GET
        let small = http
            .get(format!("{}/fs/{}/small.bin", live_base, proto))
            .send()
            .await
            .unwrap();
        assert_eq!(small.status(), 200, "{}: small.bin GET failed", proto);
        let small_bytes = small.bytes().await.unwrap();
        assert_eq!(small_bytes.len(), 262_144);
        verify_fixture_slice(0, &small_bytes, proto);

        // 4. Unaligned bounded range
        let r1 = http
            .get(format!("{}/fs/{}/test64m.bin", live_base, proto))
            .header("Range", "bytes=100003-399997")
            .send()
            .await
            .unwrap();
        assert_eq!(r1.status(), 206, "{}: unaligned range failed", proto);
        let b1 = r1.bytes().await.unwrap();
        assert_eq!(b1.len(), 299_995);
        verify_fixture_slice(100_003, &b1, proto);

        // 5. Long seek (50 MiB)
        let r2 = http
            .get(format!("{}/fs/{}/test64m.bin", live_base, proto))
            .header("Range", "bytes=52428800-52690943")
            .send()
            .await
            .unwrap();
        if r2.status() != 206 {
            let st = r2.status();
            let txt = r2.text().await.unwrap_or_default();
            panic!("{}: 50 MiB seek failed: {} body={}", proto, st, txt);
        }
        let b2 = r2.bytes().await.unwrap();
        assert_eq!(b2.len(), 262_144);
        verify_fixture_slice(52_428_800, &b2, proto);

        // 6. Suffix range
        let r3 = http
            .get(format!("{}/fs/{}/test64m.bin", live_base, proto))
            .header("Range", "bytes=-1024")
            .send()
            .await
            .unwrap();
        assert_eq!(r3.status(), 206, "{}: suffix range failed", proto);
        let b3 = r3.bytes().await.unwrap();
        assert_eq!(b3.len(), 1024);
        verify_fixture_slice(67_108_864 - 1024, &b3, proto);

        // 7. Unsatisfiable range -> 416
        let r4 = http
            .get(format!("{}/fs/{}/test64m.bin", live_base, proto))
            .header("Range", "bytes=999999999-")
            .send()
            .await
            .unwrap();
        assert_eq!(r4.status(), 416, "{}: expected 416", proto);

        // 8. Missing file -> 404
        let r5 = http
            .get(format!("{}/fs/{}/no-such-file.mkv", live_base, proto))
            .send()
            .await
            .unwrap();
        assert_eq!(r5.status(), 404, "{}: expected 404", proto);

        // 9. Path traversal / CR-LF injection -> 400
        let r6 = http
            .get(format!("{}/fs/{}/sub/bad%0d%0aname", live_base, proto))
            .send()
            .await
            .unwrap();
        assert_eq!(
            r6.status(),
            400,
            "{}: expected 400 on CR/LF injection",
            proto
        );

        // 10. Directory listing via trait
        let page = fs_mgr.list(proto, "", None, 50).await.unwrap();
        let names: Vec<&str> = page.entries.iter().map(|e| e.name.as_str()).collect();
        assert!(
            names.contains(&"test64m.bin") && names.contains(&"sample.mp4"),
            "{}: list missing expected files: {:?}",
            proto,
            names
        );

        // 11. Loopback HTTP ffprobe via /hlsv2/probe
        let media_url = format!("{}/fs/{}/sample.mp4", live_base, proto);
        let probe = http
            .get(format!(
                "{}/hlsv2/probe?mediaURL={}",
                live_base,
                crate::lz::encode(&media_url)
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(probe.status(), 200, "{}: /hlsv2/probe failed", proto);
        let pjson: serde_json::Value = probe.json().await.unwrap();
        assert!(
            pjson["streams"].as_array().map(|a| a.len()).unwrap_or(0) >= 2,
            "{}: ffprobe returned unexpected streams: {}",
            proto,
            pjson
        );
        println!("LIVE PASS: {}", proto);
    }

    // Also verify legacy /ftp/* route against real vsftpd container (rs59-ftp)
    let legacy_url = "ftp://testuser:testpass@rs59-ftp:21/small.bin";
    let created: serde_json::Value = http
        .post(format!("{}/ftp/create", live_base))
        .json(&serde_json::json!({ "url": legacy_url }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let key = created["key"].as_str().unwrap();
    assert_eq!(key, crate::hash_id(legacy_url));
    let leg_r = http
        .get(format!("{}/ftp/stream/{}/small.bin", live_base, key))
        .header("Range", "bytes=1000-2023")
        .send()
        .await
        .unwrap();
    assert_eq!(leg_r.status(), 206);
    verify_fixture_slice(1000, &leg_r.bytes().await.unwrap(), "legacy-ftp-vsftpd");
    println!("LIVE PASS: legacy-ftp-vsftpd");

    let _ = std::fs::remove_dir_all(tmp);
}
