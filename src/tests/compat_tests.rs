use super::*;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

fn compress(v: &Value) -> String {
    // Emit each UTF-16 unit as a literal, tracking the decoder's code-width changes.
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
    bits.chunks(6)
        .map(|chunk| {
            let mut x = 0usize;
            for (i, b) in chunk.iter().enumerate() {
                if *b {
                    x |= 1 << (5 - i);
                }
            }
            alphabet[x] as char
        })
        .collect()
}

fn lz(v: &Value) -> String {
    crate::lz::encode(&compress(v))
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
}

async fn follow(http: &reqwest::Client, base: &str, path: &str) -> (String, Vec<u8>) {
    let r = http.get(format!("{}{}", base, path)).send().await.unwrap();
    let status = r.status();
    if status != 302 {
        panic!("{} -> {} {}", path, status, r.text().await.unwrap());
    }
    let loc = r
        .headers()
        .get("location")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let r = http.get(format!("{}{}", base, loc)).send().await.unwrap();
    let status = r.status();
    if status != 200 {
        panic!("{} -> {} {}", loc, status, r.text().await.unwrap());
    }
    (loc, r.bytes().await.unwrap().to_vec())
}

async fn origin(files: HashMap<String, Vec<u8>>) -> String {
    let files = Arc::new(files);
    let handler = move |AxPath(name): AxPath<String>, headers: HeaderMap| {
        let files = files.clone();
        async move {
            let Some(data) = files.get(&name) else {
                return StatusCode::NOT_FOUND.into_response();
            };
            let seen = headers
                .get("x-test")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            if let Some(range) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
                let (a, b) = range.trim_start_matches("bytes=").split_once('-').unwrap();
                let a: usize = a.parse().unwrap();
                let b: usize = if b.is_empty() {
                    data.len() - 1
                } else {
                    b.parse::<usize>().unwrap().min(data.len() - 1)
                };
                return Response::builder()
                    .status(206)
                    .header(
                        header::CONTENT_RANGE,
                        format!("bytes {}-{}/{}", a, b, data.len()),
                    )
                    .header(header::CONTENT_TYPE, "application/octet-stream")
                    .header("x-seen", seen)
                    .body(Body::from(data[a..=b].to_vec()))
                    .unwrap();
            }
            Response::builder()
                .status(200)
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .header(header::CONTENT_LENGTH, data.len())
                .body(Body::from(data.clone()))
                .unwrap()
        }
    };
    let router = Router::new().route("/:name", get(handler));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(l, router).await;
    });
    format!("http://{}", addr)
}

#[tokio::test]
async fn settings_post_reports_success_after_saving() {
    let (base, app, tmp) = spawn_test_server().await;
    let http = client();
    let r = http
        .post(format!("{}/settings", base))
        .json(&json!({"cacheSize": 12345}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.json::<Value>().await.unwrap(), json!({"success": true}));
    let saved: Value =
        serde_json::from_slice(&std::fs::read(tmp.join("settings.json")).unwrap()).unwrap();
    assert_eq!(saved["cacheSize"], 12345);
    let got: Value = http
        .get(format!("{}/settings", base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(got["values"]["cacheSize"], 12345);

    let r = http
        .post(format!("{}/settings", base))
        .body("[]")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);

    std::fs::remove_file(tmp.join("settings.json")).unwrap();
    std::fs::create_dir(tmp.join("settings.json")).unwrap();
    let r = http
        .post(format!("{}/settings", base))
        .json(&json!({"cacheSize": 999}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 500);
    assert_eq!(app.settings.lock().await["cacheSize"], 12345);
    let _ = std::fs::remove_dir_all(tmp);
}

fn tar_bytes() -> Vec<u8> {
    let mut tb = tar::Builder::new(Vec::new());
    for (name, data) in [
        ("a-first.txt", &b"first"[..]),
        ("b-second.mkv", &b"second video"[..]),
        ("c-third.mp4", &b"third and largest video"[..]),
    ] {
        let mut h = tar::Header::new_gnu();
        h.set_size(data.len() as u64);
        h.set_mode(0o644);
        h.set_cksum();
        tb.append_data(&mut h, name, data).unwrap();
    }
    tb.into_inner().unwrap()
}

#[tokio::test]
async fn compressed_archives_redirect_and_select_files() {
    let (base, _app, tmp) = spawn_test_server().await;
    let http = client();
    let mut z = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for (name, data) in [
        ("a-first.txt", &b"first"[..]),
        ("b-second.mkv", &b"second video"[..]),
        ("c-third.mp4", &b"third and largest video"[..]),
    ] {
        z.start_file(name, zip::write::SimpleFileOptions::default())
            .unwrap();
        std::io::Write::write_all(&mut z, data).unwrap();
    }
    let zipdata = z.finish().unwrap().into_inner();
    let tardata = tar_bytes();
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    std::io::Write::write_all(&mut gz, &tardata).unwrap();
    let mut files = HashMap::new();
    files.insert("a.zip".into(), zipdata.clone());
    files.insert("a.tar".into(), tardata.clone());
    files.insert("a.tgz".into(), gz.finish().unwrap());
    files.insert("a.tar.001".into(), tardata[..700].to_vec());
    files.insert("a.tar.002".into(), tardata[700..].to_vec());

    std::fs::write(tmp.join("a-first.txt"), b"first").unwrap();
    std::fs::write(tmp.join("b-second.mkv"), b"second video").unwrap();
    let have7z = std::process::Command::new("7z")
        .current_dir(&tmp)
        .args(["a", "-y", "a.7z", "a-first.txt", "b-second.mkv"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    if have7z {
        files.insert("a.7z".into(), std::fs::read(tmp.join("a.7z")).unwrap());
    }
    let up = origin(files).await;

    for kind in ["zip", "tar", "tgz"] {
        let u = json!([{"url": format!("{}/a.{}", up, kind)}]);
        let payload = json!({"urls": u, "fileIdx": 1});
        let (loc, body) = follow(
            &http,
            &base,
            &format!("/{}/create?lz={}", kind, lz(&payload)),
        )
        .await;
        assert_eq!(
            loc,
            format!(
                "/{}/stream?key={}&o={}",
                kind,
                crate::lz::sha256(&compress(&payload)),
                crate::lz::encode(r#"{"fileIdx":1}"#)
            )
        );
        assert_eq!(body, b"second video");

        for filter in [json!(["third|missing"]), json!(["/C-THIRD/i"])] {
            let p = json!({"urls": u, "fileIdx": 1, "fileMustInclude": filter});
            let (_, body) = follow(&http, &base, &format!("/{}/create?lz={}", kind, lz(&p))).await;
            assert_eq!(body, b"third and largest video");
        }
        let p = json!({"urls": u, "fileIdx": 0});
        let (loc, body) = follow(&http, &base, &format!("/{}/create?lz={}", kind, lz(&p))).await;
        assert!(!loc.contains("&o="));
        assert_eq!(body, b"second video");
    }

    let p = json!({"urls": [
        {"url": format!("{}/a.tar.002", up)},
        {"url": format!("{}/a.tar.001", up)}
    ], "fileMustInclude": ["second"]});
    let (_, body) = follow(&http, &base, &format!("/tar/create?lz={}", lz(&p))).await;
    assert_eq!(body, b"second video");

    if have7z {
        let p = json!({"urls": [{"url": format!("{}/a.7z", up)}], "fileMustInclude": ["second"]});
        let (_, body) = follow(&http, &base, &format!("/7zip/create?lz={}", lz(&p))).await;
        assert_eq!(body, b"second video");
    }
    for kind in ["zip", "rar", "7zip", "tar", "tgz"] {
        let r = http
            .get(format!("{}/{}/create?lz=!!!!", base, kind))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 500);
        assert_eq!(r.text().await.unwrap(), "Cannot parse JSON data, err 3");
        let p = json!({"urls": []});
        let r = http
            .get(format!("{}/{}/create?lz={}", base, kind, lz(&p)))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 500);
    }
    let _ = std::fs::remove_dir_all(tmp);
}

#[tokio::test]
async fn compressed_ftp_redirects_to_stream() {
    let (base, _app, tmp) = spawn_test_server().await;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        while let Ok((sock, _)) = l.accept().await {
            tokio::spawn(async move {
                let (r, mut w) = sock.into_split();
                let mut r = tokio::io::BufReader::new(r);
                let _ = w.write_all(b"220 Ready\r\n").await;
                let mut data: Option<tokio::net::TcpListener> = None;
                loop {
                    let mut line = String::new();
                    if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    let cmd = line.trim();
                    let reply = if cmd.starts_with("USER") {
                        "331 Password\r\n".to_string()
                    } else if cmd.starts_with("PASS") {
                        "230 OK\r\n".into()
                    } else if cmd.starts_with("TYPE") {
                        "200 OK\r\n".into()
                    } else if cmd == "FEAT" {
                        "211-Features:\r\n REST STREAM\r\n211 End\r\n".into()
                    } else if cmd.starts_with("SIZE ") {
                        "213 8\r\n".into()
                    } else if cmd == "PASV" {
                        let d = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                        let p = d.local_addr().unwrap().port();
                        data = Some(d);
                        format!("227 Passive (127,0,0,1,{},{})\r\n", p >> 8, p & 255)
                    } else if cmd.starts_with("RETR ") {
                        let _ = w.write_all(b"150 Sending\r\n").await;
                        if let Some(d) = data.take() {
                            if let Ok((mut s, _)) = d.accept().await {
                                let _ = s.write_all(b"ftp data").await;
                            }
                        }
                        "226 Done\r\n".into()
                    } else if cmd == "QUIT" {
                        let _ = w.write_all(b"221 Bye\r\n").await;
                        break;
                    } else {
                        "500 Unknown\r\n".into()
                    };
                    if w.write_all(reply.as_bytes()).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    let http = client();
    let p = json!({"ftpUrl": format!("ftp://127.0.0.1:{}/movie%20one.mp4", port)});
    for _ in 0..2 {
        let (loc, body) = follow(&http, &base, &format!("/ftp/movie.mp4?lz={}", lz(&p))).await;
        assert_eq!(
            loc,
            format!(
                "/ftp/stream/{}/movie%20one.mp4",
                crate::lz::sha256(&compress(&p))
            )
        );
        assert_eq!(body, b"ftp data");
    }
    let r = http
        .get(format!("{}/ftp/x?lz={}", base, lz(&json!({"other": 1}))))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 500);
    task.abort();
    let _ = std::fs::remove_dir_all(tmp);
}

#[tokio::test]
async fn compressed_nzb_uses_client_servers_and_falls_back() {
    let (base, app, tmp) = spawn_test_server().await;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let archive = tar_bytes();
    let arc = Arc::new(archive.clone());
    let task = tokio::spawn(async move {
        while let Ok((sock, _)) = l.accept().await {
            let arc = arc.clone();
            tokio::spawn(async move {
                let (r, mut w) = sock.into_split();
                let mut r = tokio::io::BufReader::new(r);
                let _ = w.write_all(b"200 Mock\r\n").await;
                let mut authed = false;
                loop {
                    let mut line = String::new();
                    if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    let line = line.trim();
                    if line == "AUTHINFO USER tester" {
                        let _ = w.write_all(b"381 Password\r\n").await;
                    } else if line == "AUTHINFO PASS p@ss" {
                        authed = true;
                        let _ = w.write_all(b"281 OK\r\n").await;
                    } else if line.starts_with("BODY ") && authed {
                        let (name, data): (&str, Vec<u8>) = if line.contains("archive@") {
                            ("bundle.tar", arc.to_vec())
                        } else if line.contains("compat-video@") {
                            ("movie.mp4", b"NZB video data".to_vec())
                        } else {
                            let _ = w.write_all(b"430 Missing\r\n").await;
                            continue;
                        };
                        let mut out = format!(
                            "222 0 <x> body\r\n=ybegin line=128 size={} name={}\r\n",
                            data.len(),
                            name
                        )
                        .into_bytes();
                        for (i, b) in data.iter().enumerate() {
                            let e = b.wrapping_add(42);
                            if matches!(e, 0 | 10 | 13 | 61) || (i % 128 == 0 && e == b'.') {
                                out.push(b'=');
                                out.push(e.wrapping_add(64));
                            } else {
                                out.push(e);
                            }
                            if i % 128 == 127 {
                                out.extend_from_slice(b"\r\n");
                            }
                        }
                        out.extend_from_slice(
                            format!("\r\n=yend size={}\r\n.\r\n", data.len()).as_bytes(),
                        );
                        let _ = w.write_all(&out).await;
                    } else if line == "QUIT" {
                        break;
                    } else {
                        let _ = w.write_all(b"480 Authentication required\r\n").await;
                    }
                }
            });
        }
    });

    let mk = |name: &str, id: &str| {
        format!(
        "<nzb><file subject='[1] \"info.nfo\" (1/1)'><segments><segment bytes='1' number='1'>ignored@t</segment></segments></file><file subject='Test \"{}\" yEnc (1/1)'><segments><segment bytes='100' number='1'>{}</segment></segments></file></nzb>",
        name, id
    ).into_bytes()
    };
    let mut files = HashMap::new();
    files.insert("video.nzb".into(), mk("movie.mp4", "compat-video@t"));
    files.insert("archive.nzb".into(), mk("bundle.tar", "archive@t"));
    let up = origin(files).await;
    let servers = json!([format!("nntp://tester:p%40ss@127.0.0.1:{}/2", port)]);
    let http = client();

    let p = json!({"nzbUrl": format!("{}/video.nzb", up), "servers": servers});
    let (loc, data) = follow(&http, &base, &format!("/nzb/create?lz={}", lz(&p))).await;
    let key = crate::lz::sha256(&compress(&p));
    assert_eq!(loc, format!("/nzb/stream/{}/movie.mp4", key));
    assert_eq!(data, b"NZB video data");

    let p = json!({"nzbUrls": [format!("{}/missing.nzb", up), format!("{}/archive.nzb", up)], "servers": servers});
    let (loc, data) = follow(&http, &base, &format!("/nzb/create?lz={}", lz(&p))).await;
    assert!(loc.starts_with("/tar/stream?key="));
    assert_eq!(data, b"second video");

    let p = json!({"url": format!("{}/video.nzb", up), "servers": servers});
    let (_, data) = follow(&http, &base, &format!("/nzb/create?lz={}", lz(&p))).await;
    assert_eq!(data, b"NZB video data");

    let r = http
        .get(format!(
            "{}/nzb/create?lz={}",
            base,
            lz(&json!({"servers": servers}))
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 500);
    assert!(!app.settings.lock().await.contains_key("servers"));
    task.abort();
    let _ = std::fs::remove_dir_all(tmp);
}

#[tokio::test]
async fn proxy_applies_response_header_overrides() {
    let (base, _app, tmp) = spawn_test_server().await;
    let up = origin(HashMap::from([(
        "movie".to_string(),
        b"0123456789".to_vec(),
    )]))
    .await;
    let http = client();
    let opts = {
        let mut s = url::form_urlencoded::Serializer::new(String::new());
        s.append_pair("d", &up);
        s.append_pair("r", "Content-Type:video/mp4");
        s.append_pair("r", "X-First:old");
        s.append_pair("r", "x-first:new & value: with colon");
        s.append_pair("r", "Access-Control-Allow-Origin:https://example.org");
        s.append_pair("r", "Content-Security-Policy:default-src *");
        s.append_pair("r", "invalid header");
        s.finish()
    };
    for method in [Method::GET, Method::HEAD] {
        let r = http
            .request(method.clone(), format!("{}/proxy/{}/movie", base, opts))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        assert_eq!(r.headers()["content-type"], "video/mp4");
        assert_eq!(r.headers()["x-first"], "new & value: with colon");
        assert_eq!(r.headers().get_all("x-first").iter().count(), 1);
        assert_eq!(
            r.headers()["access-control-allow-origin"],
            "https://example.org"
        );
        assert_eq!(r.headers()["content-security-policy"], "sandbox");
    }
    let r = http
        .get(format!("{}/proxy/{}/movie", base, opts))
        .header("Range", "bytes=2-4")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 206);
    assert_eq!(r.text().await.unwrap(), "234");

    let plain = format!("d={}", crate::lz::encode(&up));
    let r = http
        .get(format!("{}/proxy/{}/movie", base, plain))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["content-type"], "application/octet-stream");

    let html = {
        let mut s = url::form_urlencoded::Serializer::new(String::new());
        s.append_pair("d", &up);
        s.append_pair("r", "content-type:text/html");
        s.finish()
    };
    let r = http
        .get(format!("{}/proxy/{}/movie", base, html))
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()["content-disposition"], "attachment");
    let _ = std::fs::remove_dir_all(tmp);
}

#[tokio::test]
async fn subtitle_signatures_for_matroska_and_mp4() {
    let (base, _app, tmp) = spawn_test_server().await;
    let mut srt = String::new();
    for i in 0..40 {
        srt.push_str(&format!(
            "{}\n00:{:02}:{:02},000 --> 00:{:02}:{:02},750\nSubtitle {}\n\n",
            i + 1,
            (i * 2) / 60,
            (i * 2) % 60,
            (i * 2) / 60,
            (i * 2) % 60,
            i + 1
        ));
    }
    std::fs::write(tmp.join("subs.srt"), srt).unwrap();
    let mut files = HashMap::new();
    for ext in ["mkv", "mp4"] {
        let out = tmp.join(format!("video.{}", ext));
        let status = std::process::Command::new("ffmpeg")
            .args([
                "-v",
                "error",
                "-y",
                "-f",
                "lavfi",
                "-i",
                "color=c=black:s=64x64:r=25:d=80",
                "-i",
            ])
            .arg(tmp.join("subs.srt"))
            .args([
                "-map",
                "0:v",
                "-map",
                "1:s",
                "-c:v",
                "libx264",
                "-preset",
                "ultrafast",
                "-c:s",
            ])
            .arg(if ext == "mkv" { "srt" } else { "mov_text" })
            .arg(&out)
            .status();
        if !status.map(|s| s.success()).unwrap_or(false) {
            eprintln!("ffmpeg unavailable; skipping generated subtitle signature test");
            let _ = std::fs::remove_dir_all(tmp);
            return;
        }
        files.insert(format!("video.{}", ext), std::fs::read(out).unwrap());
    }
    files.insert(
        "none.mkv".into(),
        include_bytes!("../../test-fixtures/no-subs.mkvdata").to_vec(),
    );
    files.insert("bad.bin".into(), b"not a media file".to_vec());
    let up = origin(files).await;
    let http = client();

    for (name, container, track) in [("video.mkv", "matroska", 2), ("video.mp4", "mp4", 2)] {
        let u = crate::lz::encode(&format!("{}/{}", up, name));
        let r = http
            .get(format!("{}/subtitleSignature?videoUrl={}", base, u))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        let v: Value = r.json().await.unwrap();
        assert!(v["error"].is_null());
        let res = &v["result"];
        assert_eq!(res["container"], container);
        assert_eq!(res["videoFpsMilli"], 25000);
        assert_eq!(res["resolutionMs"], 250);
        assert_eq!(res["trackIds"], json!([track]));
        use base64::Engine;
        let sig = res["signature"].as_str().unwrap();
        let compressed = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(sig.strip_prefix("v1.").unwrap())
            .unwrap();
        let mut raw = Vec::new();
        std::io::Read::read_to_end(
            &mut flate2::read::DeflateDecoder::new(&compressed[..]),
            &mut raw,
        )
        .unwrap();
        assert_eq!(&raw[..2], &[1, 0]);
        let len = u32::from_be_bytes(raw[2..6].try_into().unwrap()) as usize;
        let bitmap = &raw[6..];
        assert_eq!(bitmap.len(), len);
        let bit = |i: usize| bitmap[i / 8] & (1 << (i % 8)) != 0;
        for i in 0..40 {
            assert!(bit(i * 8));
            assert!(bit(i * 8 + 1));
            assert!(bit(i * 8 + 2));
            assert!(!bit(i * 8 + 3));
        }
    }

    // FFmpeg-generated data without subtitles is checked by constructing a
    // minimal Matroska document in the same request path.
    let none = crate::lz::encode(&format!("{}/none.mkv", up));
    let v: Value = http
        .get(format!("{}/subtitleSignature?videoUrl={}", base, none))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(v["error"].is_null(), "{}", v);
    assert!(v["result"]["signature"].is_null());
    assert_eq!(v["result"]["container"], "matroska");
    assert_eq!(v["result"]["videoFpsMilli"], 25000);

    for path in [
        "/subtitleSignature".to_string(),
        format!(
            "/subtitleSignature?videoUrl={}",
            crate::lz::encode(&format!("{}/bad.bin", up))
        ),
        format!(
            "/subtitleSignature?videoUrl={}",
            crate::lz::encode(&format!("{}/missing", up))
        ),
    ] {
        let r = http.get(format!("{}{}", base, path)).send().await.unwrap();
        assert_eq!(r.status(), 422);
        let v: Value = r.json().await.unwrap();
        assert!(v["error"].is_string());
        assert!(v["result"].is_null());
    }
    let _ = std::fs::remove_dir_all(tmp);
}
