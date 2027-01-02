//! Backward-compatibility tests for legacy FTP routes:
//! /ftp/create, /ftp/create/:key, /ftp/:fileName, /ftp/stream/:key/:fileName,
//! and the Stremio lz Ftp source type (including inline credentials and stable key format).
//! Written BEFORE refactoring src/ftp.rs so every legacy contract is locked in.

use super::*;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::Mutex as TokioMutex;

struct MockFtpOpts {
    payload: Vec<u8>,
    supports_rest: bool,
    expected_user: Option<String>,
    expected_pass: Option<String>,
}

struct MockFtpStats {
    logins: AtomicUsize,
    last_user: TokioMutex<Option<String>>,
    last_pass: TokioMutex<Option<String>>,
    last_path: TokioMutex<Option<String>>,
}

async fn spawn_mock_ftp(
    opts: MockFtpOpts,
) -> (u16, Arc<MockFtpStats>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let stats = Arc::new(MockFtpStats {
        logins: AtomicUsize::new(0),
        last_user: TokioMutex::new(None),
        last_pass: TokioMutex::new(None),
        last_path: TokioMutex::new(None),
    });
    let stats_c = stats.clone();
    let opts = Arc::new(opts);
    let task = tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            let stats = stats_c.clone();
            let opts = opts.clone();
            tokio::spawn(async move {
                let (rh, mut wh) = sock.into_split();
                let mut r = BufReader::new(rh);
                let _ = wh.write_all(b"220 Mock FTP Ready\r\n").await;
                let mut rest_offset: usize = 0;
                let mut data_listener: Option<tokio::net::TcpListener> = None;
                let mut cur_user = String::new();
                loop {
                    let mut line = String::new();
                    if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    let cmd = line.trim_end_matches(['\r', '\n']);
                    if let Some(u) = cmd.strip_prefix("USER ") {
                        cur_user = u.to_string();
                        *stats.last_user.lock().await = Some(cur_user.clone());
                        let _ = wh.write_all(b"331 Password required\r\n").await;
                    } else if let Some(p) = cmd.strip_prefix("PASS ") {
                        *stats.last_pass.lock().await = Some(p.to_string());
                        let user_ok = opts
                            .expected_user
                            .as_deref()
                            .map(|e| e == cur_user)
                            .unwrap_or(true);
                        let pass_ok = opts
                            .expected_pass
                            .as_deref()
                            .map(|e| e == p)
                            .unwrap_or(true);
                        if user_ok && pass_ok {
                            stats.logins.fetch_add(1, Ordering::SeqCst);
                            let _ = wh.write_all(b"230 Logged in\r\n").await;
                        } else {
                            let _ = wh.write_all(b"530 Login incorrect\r\n").await;
                        }
                    } else if cmd.starts_with("TYPE ") {
                        let _ = wh.write_all(b"200 Binary\r\n").await;
                    } else if cmd == "FEAT" {
                        if opts.supports_rest {
                            let _ = wh
                                .write_all(b"211-Features:\r\n REST STREAM\r\n SIZE\r\n211 End\r\n")
                                .await;
                        } else {
                            let _ = wh.write_all(b"211-Features:\r\n SIZE\r\n211 End\r\n").await;
                        }
                    } else if let Some(path) = cmd.strip_prefix("SIZE ") {
                        *stats.last_path.lock().await = Some(path.to_string());
                        let _ = wh
                            .write_all(format!("213 {}\r\n", opts.payload.len()).as_bytes())
                            .await;
                    } else if cmd == "EPSV" {
                        let dl = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                        let dp = dl.local_addr().unwrap().port();
                        data_listener = Some(dl);
                        let _ = wh
                            .write_all(
                                format!("229 Entering Extended Passive Mode (|||{}|)\r\n", dp)
                                    .as_bytes(),
                            )
                            .await;
                    } else if cmd == "PASV" {
                        let dl = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                        let dp = dl.local_addr().unwrap().port();
                        data_listener = Some(dl);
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
                        if opts.supports_rest {
                            rest_offset = off.trim().parse().unwrap_or(0);
                            let _ = wh.write_all(b"350 Restarting\r\n").await;
                        } else {
                            let _ = wh.write_all(b"502 REST not supported\r\n").await;
                        }
                    } else if let Some(path) = cmd.strip_prefix("RETR ") {
                        *stats.last_path.lock().await = Some(path.to_string());
                        let _ = wh.write_all(b"150 Opening data connection\r\n").await;
                        if let Some(dl) = data_listener.take() {
                            if let Ok((mut ds, _)) = dl.accept().await {
                                let off = rest_offset.min(opts.payload.len());
                                let _ = ds.write_all(&opts.payload[off..]).await;
                                let _ = ds.shutdown().await;
                            }
                        }
                        rest_offset = 0;
                        let _ = wh.write_all(b"226 Transfer complete\r\n").await;
                    } else if cmd == "NOOP" {
                        let _ = wh.write_all(b"200 OK\r\n").await;
                    } else if cmd == "ABOR" {
                        let _ = wh.write_all(b"226 Aborted\r\n").await;
                    } else if cmd == "QUIT" {
                        let _ = wh.write_all(b"221 Bye\r\n").await;
                        break;
                    } else {
                        let _ = wh.write_all(b"500 Unknown\r\n").await;
                    }
                }
            });
        }
    });
    (port, stats, task)
}

fn lz_param(v: &Value) -> (String, String) {
    let units: Vec<u16> = v.to_string().encode_utf16().collect();
    let mut bits: Vec<bool> = Vec::new();
    let mut put = |value: u32, n: u32| {
        for i in 0..n {
            bits.push((value >> i) & 1 == 1);
        }
    };
    let literal = |put: &mut dyn FnMut(u32, u32), c: u16, n: u32| {
        if c < 256 {
            put(0, n);
            put(c as u32, 8);
        } else {
            put(1, n);
            put(c as u32, 16);
        }
    };
    literal(&mut put, units[0], 2);
    let (mut enlarge, mut n) = (4usize, 3u32);
    for &c in &units[1..] {
        literal(&mut put, c, n);
        enlarge -= 1;
        if enlarge == 0 {
            enlarge = 1 << n;
            n += 1;
        }
        enlarge -= 1;
        if enlarge == 0 {
            enlarge = 1 << n;
            n += 1;
        }
    }
    put(2, n);
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+-$";
    let compressed: String = bits
        .chunks(6)
        .map(|chunk| {
            let mut x = 0usize;
            for (i, b) in chunk.iter().enumerate() {
                if *b {
                    x |= 1 << (5 - i);
                }
            }
            alphabet[x] as char
        })
        .collect();
    let sha = crate::lz::sha256(&compressed);
    (crate::lz::encode(&compressed), sha)
}

#[tokio::test]
async fn ftp_compat_post_create_stable_key_and_inline_creds() {
    let (base, _app, tmp) = spawn_test_server().await;
    let payload: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
    let (port, stats, task) = spawn_mock_ftp(MockFtpOpts {
        payload: payload.clone(),
        supports_rest: true,
        expected_user: Some("alice".into()),
        expected_pass: Some("p@ss:word!".into()),
    })
    .await;

    let url = format!(
        "ftp://alice:p%40ss%3Aword%21@127.0.0.1:{}/movies/clip.mp4",
        port
    );
    let expected_key = crate::hash_id(&url);

    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();

    // POST /ftp/create returns stable hash_id(url) key
    let created: Value = http
        .post(format!("{}/ftp/create", base))
        .json(&json!({ "url": url }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(created["key"], expected_key);
    assert_eq!(stats.last_user.lock().await.as_deref(), Some("alice"));
    assert_eq!(stats.last_pass.lock().await.as_deref(), Some("p@ss:word!"));
    assert_eq!(
        stats.last_path.lock().await.as_deref(),
        Some("/movies/clip.mp4")
    );

    // HEAD /ftp/stream/:key/:fileName
    let head = http
        .head(format!("{}/ftp/stream/{}/clip.mp4", base, expected_key))
        .send()
        .await
        .unwrap();
    assert_eq!(head.status(), 200);
    assert_eq!(head.headers().get("accept-ranges").unwrap(), "bytes");
    assert_eq!(
        head.headers().get("content-length").unwrap(),
        &payload.len().to_string()
    );
    assert_eq!(head.headers().get("content-type").unwrap(), "video/mp4");

    // Full GET
    let full = http
        .get(format!("{}/ftp/stream/{}/clip.mp4", base, expected_key))
        .send()
        .await
        .unwrap();
    assert_eq!(full.status(), 200);
    assert_eq!(full.bytes().await.unwrap().as_ref(), payload.as_slice());

    // Bounded range GET
    let r1 = http
        .get(format!("{}/ftp/stream/{}/clip.mp4", base, expected_key))
        .header("Range", "bytes=100-255")
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 206);
    assert_eq!(
        r1.headers().get("content-range").unwrap(),
        &format!("bytes 100-255/{}", payload.len())
    );
    assert_eq!(r1.bytes().await.unwrap().as_ref(), &payload[100..=255]);

    // Open-ended range GET
    let r2 = http
        .get(format!("{}/ftp/stream/{}/clip.mp4", base, expected_key))
        .header("Range", "bytes=4000-")
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 206);
    assert_eq!(r2.bytes().await.unwrap().as_ref(), &payload[4000..]);

    // Suffix range GET
    let r3 = http
        .get(format!("{}/ftp/stream/{}/clip.mp4", base, expected_key))
        .header("Range", "bytes=-32")
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status(), 206);
    assert_eq!(
        r3.bytes().await.unwrap().as_ref(),
        &payload[payload.len() - 32..]
    );

    // Unsatisfiable range -> 416
    let r4 = http
        .get(format!("{}/ftp/stream/{}/clip.mp4", base, expected_key))
        .header("Range", "bytes=99999-")
        .send()
        .await
        .unwrap();
    assert_eq!(r4.status(), 416);
    assert_eq!(
        r4.headers().get("content-range").unwrap(),
        &format!("bytes */{}", payload.len())
    );

    // Unknown key -> 404
    let r5 = http
        .get(format!("{}/ftp/stream/doesnotexist/clip.mp4", base))
        .send()
        .await
        .unwrap();
    assert_eq!(r5.status(), 404);

    task.abort();
    let _ = std::fs::remove_dir_all(tmp);
}

#[tokio::test]
async fn ftp_compat_get_redirects_and_lz_with_inline_creds() {
    let (base, _app, tmp) = spawn_test_server().await;
    let payload = b"STREMIO_LZ_FTP_COMPAT_PAYLOAD_9876543210".to_vec();
    let (port, _stats, task) = spawn_mock_ftp(MockFtpOpts {
        payload: payload.clone(),
        supports_rest: true,
        expected_user: Some("bob".into()),
        expected_pass: Some("s3cr3t".into()),
    })
    .await;

    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();

    // GET /ftp/create?url=... -> 302 to /ftp/stream/{hash_id}/show.mkv
    let raw_url = format!("ftp://bob:s3cr3t@127.0.0.1:{}/tv/show.mkv", port);
    let r = http
        .get(format!(
            "{}/ftp/create?url={}",
            base,
            crate::lz::encode(&raw_url)
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 302);
    let loc = r.headers().get("location").unwrap().to_str().unwrap();
    assert_eq!(
        loc,
        format!("/ftp/stream/{}/show.mkv", crate::hash_id(&raw_url))
    );

    // GET /ftp/:fileName?lz=... with inline creds
    let lz_val =
        json!({ "ftpUrl": format!("ftp://bob:s3cr3t@127.0.0.1:{}/tv/my%20show.mkv", port) });
    let (lz_q, lz_key) = lz_param(&lz_val);
    let r2 = http
        .get(format!("{}/ftp/my%20show.mkv?lz={}", base, lz_q))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 302);
    let loc2 = r2
        .headers()
        .get("location")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_eq!(loc2, format!("/ftp/stream/{}/my%20show.mkv", lz_key));

    let body = http
        .get(format!("{}{}", base, loc2))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(body.as_ref(), payload.as_slice());

    // POST /ftp/create/:key with ftpUrl field
    let r3: Value = http
        .post(format!("{}/ftp/create/custom-key-42", base))
        .json(&json!({ "ftpUrl": raw_url }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r3["key"], "custom-key-42");

    task.abort();
    let _ = std::fs::remove_dir_all(tmp);
}

#[tokio::test]
async fn ftp_compat_non_seekable_server_rejects_nonzero_range() {
    let (base, _app, tmp) = spawn_test_server().await;
    let payload = b"NON_SEEKABLE_FTP_DATA_0123456789".to_vec();
    let (port, _stats, task) = spawn_mock_ftp(MockFtpOpts {
        payload: payload.clone(),
        supports_rest: false,
        expected_user: None,
        expected_pass: None,
    })
    .await;

    let http = reqwest::Client::new();
    let _ = http
        .post(format!("{}/ftp/create/noseek", base))
        .json(&json!({ "url": format!("ftp://127.0.0.1:{}/file.bin", port) }))
        .send()
        .await
        .unwrap();

    let head = http
        .head(format!("{}/ftp/stream/noseek/file.bin", base))
        .send()
        .await
        .unwrap();
    assert_eq!(head.status(), 200);
    assert_eq!(head.headers().get("accept-ranges").unwrap(), "none");

    let r_bad = http
        .get(format!("{}/ftp/stream/noseek/file.bin", base))
        .header("Range", "bytes=5-10")
        .send()
        .await
        .unwrap();
    assert_eq!(r_bad.status(), 405);

    let r_ok = http
        .get(format!("{}/ftp/stream/noseek/file.bin", base))
        .header("Range", "bytes=0-")
        .send()
        .await
        .unwrap();
    assert_eq!(r_ok.status(), 206);
    assert_eq!(r_ok.bytes().await.unwrap().as_ref(), payload.as_slice());

    task.abort();
    let _ = std::fs::remove_dir_all(tmp);
}
