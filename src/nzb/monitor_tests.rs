use super::*;
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::watch;

fn encode(part: usize, total: usize, data: &[u8]) -> Vec<u8> {
    let begin = (part - 1) * data.len() + 1;
    let mut out = format!(
        "=ybegin part={} total=3 size={} name=PrivateUsenet.mkv\r\n=ypart begin={} end={}\r\n",
        part,
        total,
        begin,
        begin + data.len() - 1
    )
    .into_bytes();
    out.extend(data.iter().map(|b| b + 42));
    out.extend_from_slice(format!("\r\n=yend size={} part={}\r\n", data.len(), part).as_bytes());
    out
}

struct Mock {
    port: u16,
    release: watch::Sender<bool>,
    bytes: Arc<AtomicU64>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Mock {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn mock() -> (Mock, HashMap<String, Vec<u8>>) {
    let mut arts = HashMap::new();
    for name in ["one", "two"] {
        for i in 1..=3 {
            arts.insert(
                format!("{}-{}@private-usenet", name, i),
                encode(i, 600, &[b'a'; 200]),
            );
        }
    }
    arts.insert(
        "missing-1@private-usenet".into(),
        encode(1, 600, &[b'a'; 200]),
    );
    // "broken" has a valid first segment; its later requests close the connection.
    arts.insert(
        "broken-1@private-usenet".into(),
        encode(1, 600, &[b'a'; 200]),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (release, _) = watch::channel(false);
    let bytes = Arc::new(AtomicU64::new(0));
    let (rel, by, articles) = (release.clone(), bytes.clone(), Arc::new(arts.clone()));
    let task = tokio::spawn(async move {
        let mut children = tokio::task::JoinSet::new();
        while let Ok((sock, _)) = listener.accept().await {
            let mut gate = rel.subscribe();
            let by = by.clone();
            let articles = articles.clone();
            children.spawn(async move {
                let mut r = BufReader::new(sock);
                if r.get_mut().write_all(b"200 ready\r\n").await.is_err() {
                    return;
                }
                let mut line = String::new();
                loop {
                    line.clear();
                    if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    if line.starts_with("AUTHINFO USER ") {
                        let _ = r.get_mut().write_all(b"381 go\r\n").await;
                    } else if line.starts_with("AUTHINFO PASS ") {
                        let _ = r.get_mut().write_all(b"281 ok\r\n").await;
                    } else if let Some(rest) = line.strip_prefix("BODY ") {
                        let id = rest.trim().trim_matches(['<', '>']).to_string();
                        if !id.ends_with("-1@private-usenet") {
                            let _ = gate.wait_for(|v| *v).await;
                        }
                        if id.starts_with("broken-") && !id.ends_with("-1@private-usenet") {
                            break;
                        }
                        if let Some(body) = articles.get(&id) {
                            by.fetch_add(body.len() as u64, SeqCst);
                            let mut out = b"222 0 article body\r\n".to_vec();
                            out.extend_from_slice(body);
                            out.extend_from_slice(b".\r\n");
                            if r.get_mut().write_all(&out).await.is_err() {
                                break;
                            }
                        } else if r
                            .get_mut()
                            .write_all(b"430 No such article\r\n")
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
            });
        }
    });
    (
        Mock {
            port,
            release,
            bytes,
            task,
        },
        arts,
    )
}

async fn create(base: &str, port: u16, name: &str, key: &str) {
    let segments: String = (1..=3)
        .map(|i| {
            format!(
                "<segment bytes=\"200\" number=\"{}\">{}-{}@private-usenet</segment>",
                i, name, i
            )
        })
        .collect();
    let xml = format!(
        "<nzb><file subject='PrivateUsenet.mkv'><segments>{}</segments></file></nzb>",
        segments
    );
    let r = reqwest::Client::new()
        .post(format!("{}/nzb/create/{}", base, key))
        .json(&json!({
            "nzb": xml,
            "servers": [format!("nntp://privateuser:privatepass@127.0.0.1:{}/8", port)]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
}

async fn status(base: &str) -> Value {
    tokio::time::timeout(
        Duration::from_secs(2),
        reqwest::get(format!("{}/status", base)),
    )
    .await
    .unwrap()
    .unwrap()
    .json()
    .await
    .unwrap()
}

async fn wait_for(base: &str, f: impl Fn(&Value) -> bool) -> Value {
    let mut last = Value::Null;
    for _ in 0..200 {
        last = status(base).await;
        if f(&last) {
            return last;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for monitoring state: {}", last);
}

async fn first_chunk(mut r: reqwest::Response) -> (reqwest::Response, Vec<u8>) {
    let c = tokio::time::timeout(Duration::from_secs(5), r.chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    (r, c.to_vec())
}

#[tokio::test]
async fn nzb_routes_update_stream_and_provider_monitoring() {
    let (m, _) = mock().await;
    let (base, app, tmp) = crate::tests::spawn_test_server_with(|_| {}).await;
    let http = reqwest::Client::new();

    let initial = status(&base).await;
    assert_eq!(initial["streams"]["nzb"], 0);
    assert_eq!(initial["nzb"]["activeSessions"], 0);
    assert_eq!(initial["nzb"]["bytesFetched"], 0);

    create(&base, m.port, "one", "privatetokenone").await;
    create(&base, m.port, "two", "privatetokentwo").await;
    let named = format!("{}/nzb/stream/privatetokenone/PrivateUsenet.mkv", base);
    let query = format!("{}/nzb/stream?key=privatetokenone", base);
    let second = format!("{}/nzb/stream/privatetokentwo/PrivateUsenet.mkv", base);

    let head = http.head(&named).send().await.unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(status(&base).await["nzb"]["storedSessions"], 2);
    let entries = app.nzb.entries.lock().await;
    let busy = status(&base).await;
    drop(entries);
    assert_eq!(busy["nzb"]["storedSessions"], 2);
    let v = status(&base).await;
    assert_eq!(v["streams"]["total"], 0);
    assert_eq!(v["streams"]["active"], 0);

    let (a, chunk) = first_chunk(http.get(&named).send().await.unwrap()).await;
    assert_eq!(chunk.len(), 200);
    let (b, chunk) = first_chunk(http.get(&query).send().await.unwrap()).await;
    assert_eq!(chunk.len(), 200);

    let v = wait_for(&base, |v| v["nzb"]["connectionsInUse"] == 2).await;
    assert_eq!(v["streams"]["active"], 2);
    assert_eq!(v["streams"]["direct"], 2);
    assert_eq!(v["streams"]["nzb"], 2);
    assert_eq!(v["streams"]["total"], 2);
    assert_eq!(v["streams"]["bytesSent"], 400);
    assert_eq!(v["nzb"]["active"], 2);
    assert_eq!(v["nzb"]["activeSessions"], 1);
    assert_eq!(v["nzb"]["total"], 2);
    assert_eq!(v["nzb"]["bytesSent"], 400);

    let r = http.get(&second).send().await.unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let (c, _) = first_chunk(r).await;
    let v = wait_for(&base, |v| v["nzb"]["connectionsInUse"] == 4).await;
    assert_eq!(v["streams"]["active"], 3);
    assert_eq!(v["nzb"]["activeSessions"], 2);

    app.monitor.rewind_sample_for_test();
    let v = status(&base).await;
    assert!(v["streams"]["sendSpeed"].as_f64().unwrap() > 0.0, "{}", v);
    assert_eq!(v["streams"]["sendSpeed"], v["nzb"]["sendSpeed"]);

    let metrics = reqwest::get(format!("{}/metrics", base))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for expected in [
        "stremio_rs_streams_active{kind=\"direct\"} 3\n",
        "stremio_rs_streams_started_total 3\n",
        "stremio_rs_stream_bytes_sent_total 600\n",
        "stremio_rs_nzb_streams_active 3\n",
        "stremio_rs_nzb_sessions_active 2\n",
        "stremio_rs_nzb_sessions_stored 2\n",
        "stremio_rs_nzb_streams_started_total 3\n",
        "stremio_rs_nzb_stream_bytes_sent_total 600\n",
        "stremio_rs_nntp_connections_in_use 4\n",
    ] {
        assert!(
            metrics.contains(expected),
            "missing {:?}\n{}",
            expected,
            metrics
        );
    }
    let mut names = HashSet::new();
    for line in metrics.lines().filter_map(|l| l.strip_prefix("# TYPE ")) {
        assert!(names.insert(line.split_whitespace().next().unwrap()));
    }
    for output in [v.to_string(), metrics] {
        for secret in [
            "privatetoken",
            "PrivateUsenet",
            "privateuser",
            "privatepass",
            "private-usenet",
            "nntp://",
            "http://",
            "<nzb",
        ] {
            assert!(!output.contains(secret), "leaked {}: {}", secret, output);
        }
    }

    // A client disconnect releases its counters.
    drop(b);
    let v = wait_for(&base, |v| v["nzb"]["active"] == 2).await;
    assert_eq!(v["streams"]["active"], 2);
    assert_eq!(v["nzb"]["activeSessions"], 2);

    m.release.send_replace(true);
    let rest = a.bytes().await.unwrap();
    assert_eq!(rest.len(), 400);
    assert_eq!(c.bytes().await.unwrap().len(), 400);
    let v = wait_for(&base, |v| {
        v["nzb"]["active"] == 0
            && v["nzb"]["connectionsInUse"] == 0
            && v["nzb"]["articlesFetched"] == 6
    })
    .await;
    assert_eq!(v["streams"]["active"], 0);
    assert_eq!(v["streams"]["nzb"], 0);
    assert_eq!(v["nzb"]["activeSessions"], 0);
    assert_eq!(v["streams"]["bytesSent"], 1400);
    assert_eq!(v["nzb"]["bytesSent"], 1400);
    assert_eq!(v["nzb"]["bytesFetched"], m.bytes.load(SeqCst));
    assert!(v["nzb"]["connectionsPooled"].as_u64().unwrap() > 0);

    // Cached range request: more client bytes, no additional provider traffic.
    let fetched = v["nzb"]["bytesFetched"].clone();
    let r = http
        .get(&query)
        .header(header::RANGE, "bytes=200-299")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(r.bytes().await.unwrap().len(), 100);
    let v = wait_for(&base, |v| v["nzb"]["total"] == 4 && v["nzb"]["active"] == 0).await;
    assert_eq!(v["streams"]["total"], 4);
    assert_eq!(v["streams"]["bytesSent"], 1500);
    assert_eq!(v["nzb"]["bytesFetched"], fetched);

    for path in [
        "/nzb/stream/unknown/file.mkv",
        "/nzb/stream/privatetokenone/PrivateUsenet.mkv",
    ] {
        let r = http
            .get(format!("{}{}", base, path))
            .header(header::RANGE, "bytes=9999-")
            .send()
            .await
            .unwrap();
        assert!(r.status().is_client_error());
    }
    let v = status(&base).await;
    assert_eq!(v["errors"]["http4xx"], 2);
    assert_eq!(v["streams"]["total"], 4);

    // Idle pooled connections are evicted and no longer reported.
    {
        app.nzb.pool.expire_idle_for_test().await;
    }
    let v = status(&base).await;
    assert_eq!(v["nzb"]["connectionsPooled"], 0);
    assert_eq!(v["nzb"]["connectionsInUse"], 0);
    let _ = std::fs::remove_dir_all(tmp);
}

#[tokio::test]
async fn nzb_missing_articles_and_stream_errors_are_reported() {
    let (m, _) = mock().await;
    m.release.send_replace(true);
    let (base, app, tmp) = crate::tests::spawn_test_server_with(|_| {}).await;
    let http = reqwest::Client::new();
    create(&base, m.port, "missing", "miss").await;
    create(&base, m.port, "broken", "brk").await;

    let r = http
        .get(format!("{}/nzb/stream?key=miss&fileIdx=0", base))
        .header(header::RANGE, "bytes=200-299")
        .send()
        .await
        .unwrap();
    let _ = r.bytes().await;
    let r = http
        .get(format!("{}/nzb/stream/brk/PrivateUsenet.mkv", base))
        .header(header::RANGE, "bytes=200-299")
        .send()
        .await
        .unwrap();
    assert!(r.bytes().await.is_err());

    let v = wait_for(&base, |v| {
        v["nzb"]["active"] == 0 && v["nzb"]["connectionsInUse"] == 0
    })
    .await;
    let missing = v["nzb"]["missingArticles"].as_u64().unwrap();
    let errors = v["nzb"]["articleErrors"].as_u64().unwrap();
    assert!(missing >= 1, "{}", v);
    assert!(errors > missing, "{}", v);
    assert_eq!(v["nzb"]["streamErrors"], 2);
    assert_eq!(v["errors"]["stream"], 2);
    assert_eq!(v["streams"]["active"], 0);

    // A provider that refuses or closes connections counts as a connection error.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        if let Ok((mut sock, _)) = listener.accept().await {
            let _ = sock.write_all(b"502 unavailable\r\n").await;
        }
    });
    let srv = NntpServerCfg {
        host: "127.0.0.1".into(),
        port,
        user: String::new(),
        pass: String::new(),
        tls: false,
        max_conns: 1,
    };
    assert!(app.nzb.pool.fetch_body(&srv, "x").await.is_err());
    task.await.unwrap();

    let v = status(&base).await;
    assert_eq!(v["nzb"]["connectionErrors"], 1);
    let metrics = reqwest::get(format!("{}/metrics", base))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for expected in [
        format!("stremio_rs_nntp_missing_articles_total {}", missing),
        format!("stremio_rs_nntp_article_errors_total {}", errors),
        "stremio_rs_nntp_connection_errors_total 1".to_string(),
        "stremio_rs_nzb_stream_errors_total 2".to_string(),
    ] {
        assert!(
            metrics.lines().any(|l| l == expected),
            "missing {}\n{}",
            expected,
            metrics
        );
    }
    let _ = std::fs::remove_dir_all(tmp);
}

#[tokio::test]
async fn nzb_streams_still_work_with_monitoring_disabled() {
    let (m, _) = mock().await;
    m.release.send_replace(true);
    let (base, app, tmp) = crate::tests::spawn_test_server_with(|c| c.metrics = false).await;
    create(&base, m.port, "one", "disabled").await;
    let r = reqwest::get(format!("{}/nzb/stream?key=disabled", base))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.bytes().await.unwrap().len(), 600);
    for path in ["/status", "/metrics"] {
        assert_eq!(
            reqwest::get(format!("{}{}", base, path))
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
    }
    assert_eq!(app.nzb.entries.lock().await.len(), 1);
    let _ = std::fs::remove_dir_all(tmp);
}
