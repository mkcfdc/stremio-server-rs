//! Archive streaming tests using real archives made with rar/7z (tests/fixtures/archives).

use super::tests::{encode_yenc_part, spawn_mock_nntp};
use axum::http::{header, StatusCode};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

fn fx(rel: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/archives")
        .join(rel)
}

fn read(rel: &str) -> Vec<u8> {
    std::fs::read(fx(rel)).unwrap_or_else(|e| panic!("fixture {}: {}", rel, e))
}

/// (posted file name, yEnc name, bytes)
type Item = (String, String, Vec<u8>);

fn dir_items(dir: &str, obfuscate: bool, yenc_real: bool) -> Vec<Item> {
    let mut names: Vec<String> = std::fs::read_dir(fx(dir))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .collect();
    names.sort();
    names.retain(|n| !n.ends_with(".par2"));
    names
        .into_iter()
        .enumerate()
        .map(|(i, n)| {
            let data = read(&format!("{}/{}", dir, n));
            let posted = if obfuscate {
                // Reverse order names so NZB order is not volume order.
                format!("obf{:03}x{:x}", 900 - i * 7, i * 31 + 5)
            } else {
                n.clone()
            };
            let yenc = if obfuscate && !yenc_real {
                posted.clone()
            } else {
                n.clone()
            };
            (posted, yenc, data)
        })
        .collect()
}

struct Env {
    base: String,
    port: u16,
    http: reqwest::Client,
    _tmp: PathBuf,
    tag: usize,
}

static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

async fn setup(items: &[Item]) -> Env {
    let tag = SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let items_owned: Vec<Item> = items.to_vec();
    let items = &items_owned;
    let mut arts = HashMap::new();
    for (i, (_, yenc, data)) in items.iter().enumerate() {
        arts.insert(format!("a{}t{}@fx", i, tag), encode_yenc_part(yenc, data));
    }
    let (port, _, _) = spawn_mock_nntp(arts).await;
    let (base, _app, tmp) = crate::tests::spawn_test_server_with(|_| {}).await;
    Env {
        base,
        port,
        http: reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap(),
        _tmp: tmp,
        tag,
    }
}

impl Env {
    fn nzb(&self, items: &[Item]) -> String {
        let tag = self.tag;
        let mut x = String::from("<nzb>");
        for (i, (posted, _, data)) in items.iter().enumerate() {
            x.push_str(&format!(
                "<file subject='[1/1] &quot;{}&quot; yEnc (1/1)'><segments><segment bytes='{}' number='1'>a{}t{}@fx</segment></segments></file>",
                posted,
                data.len(),
                i, tag
            ));
        }
        x.push_str("</nzb>");
        x
    }

    async fn create(&self, key: &str, items: &[Item]) -> String {
        let r = self
            .http
            .post(format!("{}/nzb/create/{}", self.base, key))
            .json(&serde_json::json!({
                "nzb": self.nzb(items),
                "servers": [{"host":"127.0.0.1","port": self.port, "tls": false}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        format!("/nzb/stream?key={}", key)
    }

    async fn get(&self, path: &str, range: Option<&str>) -> reqwest::Response {
        let mut req = self.http.get(format!("{}{}", self.base, path));
        if let Some(r) = range {
            req = req.header(header::RANGE, r);
        }
        let r = req.send().await.unwrap();
        if r.status() == StatusCode::FOUND || r.status() == StatusCode::TEMPORARY_REDIRECT {
            let loc = r.headers()[header::LOCATION].to_str().unwrap().to_string();
            return Box::pin(self.get(&loc, range)).await;
        }
        r
    }

    async fn check(&self, items: &[Item]) -> serde_json::Value {
        self.http
            .post(format!("{}/nzb/check", self.base))
            .json(&serde_json::json!({
                "nzb": self.nzb(items),
                "servers": [{"host":"127.0.0.1","port": self.port, "tls": false}]
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }
}

async fn body(r: reqwest::Response) -> Vec<u8> {
    r.bytes().await.unwrap().to_vec()
}

async fn assert_plays_movie(env: &Env, loc: &str) {
    let movie = read("src/movie.mkv.bin");
    let r = env.get(loc, None).await;
    let st = r.status();
    let b = body(r).await;
    assert_eq!(st, StatusCode::OK, "{}", String::from_utf8_lossy(&b));
    assert!(
        b == movie,
        "full body differs: got {} bytes, want {}",
        b.len(),
        movie.len()
    );
    // Seeks across volume boundaries.
    for (s, e) in [(0usize, 10usize), (100_000, 150_000), (240_000, 299_999)] {
        let r = env.get(loc, Some(&format!("bytes={}-{}", s, e))).await;
        assert_eq!(r.status(), StatusCode::PARTIAL_CONTENT);
        let b = body(r).await;
        assert!(b == movie[s..=e], "range {}-{} differs", s, e);
    }
}

#[tokio::test]
async fn named_rar4_and_rar5_sets_stream() {
    for dir in ["r4", "r5"] {
        let items = dir_items(dir, false, true);
        let env = setup(&items).await;
        let loc = env.create(dir, &items).await;

        assert_plays_movie(&env, &loc).await;
    }
}

#[tokio::test]
async fn rollover_old_style_volumes_are_ordered() {
    let items = dir_items("r4old", false, true);
    assert!(items.iter().any(|i| i.0.ends_with(".s05")));
    let env = setup(&items).await;
    let loc = env.create("old", &items).await;
    let movie = read("src/small-movie.mkv.bin");
    let r = env.get(&loc, None).await;
    assert_eq!(r.status(), StatusCode::OK);
    let b = body(r).await;
    assert!(b == movie, "rollover body differs");
}

#[tokio::test]
async fn obfuscated_rar5_is_ordered_by_header_volume_numbers() {
    let mut items = dir_items("r5", true, false);
    items.reverse();
    let env = setup(&items).await;
    let loc = env.create("obf5", &items).await;
    assert_plays_movie(&env, &loc).await;
}

#[tokio::test]
async fn obfuscated_rar4_uses_yenc_names() {
    let mut items = dir_items("r4", true, true);
    items.reverse();
    let env = setup(&items).await;
    let loc = env.create("obf4y", &items).await;
    assert_plays_movie(&env, &loc).await;
}

#[tokio::test]
async fn obfuscated_rar4_falls_back_to_par2_names() {
    let mut items = dir_items("r4", true, false);
    let par2 = read("r4/rel.par2");
    items.push(("zz-recovery.par2".into(), "zz-recovery.par2".into(), par2));
    items.reverse();
    let env = setup(&items).await;
    let loc = env.create("obf4p", &items).await;
    assert_plays_movie(&env, &loc).await;
}

#[tokio::test]
async fn obfuscated_rar4_without_names_fails_cleanly() {
    let mut items = dir_items("r4", true, false);
    items.reverse();
    let env = setup(&items).await;
    let loc = env.create("obf4n", &items).await;
    let r = env.get(&loc, None).await;
    let st = r.status();
    let _ = body(r).await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn missing_middle_volume_returns_422() {
    for dir in ["r4", "r5"] {
        let mut items = dir_items(dir, false, true);
        items.retain(|i| !i.0.ends_with("part2.rar"));
        let env = setup(&items).await;
        let loc = env.create(&format!("miss{}", dir), &items).await;
        let r = env.get(&loc, None).await;
        assert_eq!(r.status(), StatusCode::UNPROCESSABLE_ENTITY, "{}", dir);
        assert_eq!(r.headers()["x-archive-reason"], "incomplete-rar-set");
        // Seek into the missing part is also a clean 422.
        let r = env.get(&loc, Some("bytes=200000-")).await;
        assert_eq!(r.status(), StatusCode::UNPROCESSABLE_ENTITY, "{}", dir);
    }
}

#[tokio::test]
async fn stored_7z_and_zip_stream_and_compressed_falls_back() {
    let movie = read("src/movie.mkv.bin");
    for (dir, key) in [
        ("z7s", "z7s"),
        ("z7plain", "z7p"),
        ("z7m", "z7m"),
        ("zip", "zip"),
    ] {
        let items = dir_items(dir, false, true);
        let env = setup(&items).await;
        let loc = env.create(key, &items).await;

        let r = env.get(&loc, None).await;
        let st = r.status();
        let b = body(r).await;
        assert_eq!(
            st,
            StatusCode::OK,
            "{}: {}",
            dir,
            String::from_utf8_lossy(&b)
        );
        assert!(b == movie, "{} body differs ({} bytes)", dir, b.len());
        let r = env.get(&loc, Some("bytes=150000-150099")).await;
        assert_eq!(r.status(), StatusCode::PARTIAL_CONTENT, "{}", dir);
        assert!(body(r).await == movie[150000..=150099], "{} range", dir);
    }
    for (dir, key) in [("z7c", "z7c"), ("zipd", "zipd")] {
        let items = dir_items(dir, false, true);
        let env = setup(&items).await;
        let loc = env.create(key, &items).await;
        let r = env.get(&loc, None).await;
        let st = r.status();
        let b = body(r).await;
        assert_eq!(
            st,
            StatusCode::OK,
            "{}: {}",
            dir,
            String::from_utf8_lossy(&b)
        );
        assert!(b == movie, "{} extracted body differs", dir);
    }
}

#[tokio::test]
async fn check_reports_archive_classification() {
    let items = dir_items("r5", false, true);
    let env = setup(&items).await;
    let v = env.check(&items).await;
    assert_eq!(v["available"], true);
    assert_eq!(v["archive"]["format"], "rar5");
    assert_eq!(v["archive"]["stored"], true);
    assert_eq!(v["archive"]["innerName"], "movie.mkv");

    let items = dir_items("r5comp", false, true);
    let env = setup(&items).await;
    let v = env.check(&items).await;
    assert_eq!(v["archive"]["compressed"], true);

    let items = dir_items("r5solid", false, true);
    let env = setup(&items).await;
    let v = env.check(&items).await;
    assert_eq!(v["archive"]["solid"], true);

    let items = dir_items("r5enc", false, true);
    let env = setup(&items).await;
    let v = env.check(&items).await;
    assert_eq!(v["archive"]["encrypted"], true);

    let items = dir_items("z7m", false, true);
    let env = setup(&items).await;
    let v = env.check(&items).await;
    assert_eq!(v["archive"]["sevenZStored"], true);
    assert_eq!(v["archive"]["volumes"], 5);

    let items = dir_items("z7c", false, true);
    let env = setup(&items).await;
    let v = env.check(&items).await;
    assert_eq!(v["archive"]["compressed"], true);
}

#[test]
fn rollover_sort_keys_and_set_keys() {
    use super::parser::{named_rar_gap, rar_set_key, rar_volume_sort_key};
    assert!(rar_volume_sort_key("rel.r99") < rar_volume_sort_key("rel.s00"));
    assert!(rar_volume_sort_key("rel.s99") < rar_volume_sort_key("rel.t00"));
    assert_eq!(rar_set_key("Rel.S01").as_deref(), Some("rel"));
    assert_eq!(rar_set_key("rel.part02.rar").as_deref(), Some("rel"));
    let ok: Vec<String> = ["a.rar", "a.r00", "a.r01"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert!(named_rar_gap(&ok).is_none());
    let gap: Vec<String> = ["a.part1.rar", "a.part3.rar"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert!(named_rar_gap(&gap).is_some());
}

#[test]
fn md5_matches_known_vectors() {
    let h = super::volumes::md5(b"abc");
    let hex: String = h.iter().map(|b| format!("{:02x}", b)).collect();
    assert_eq!(hex, "900150983cd24fb0d6963f7d28e17f72");
}

#[tokio::test]
async fn obfuscated_7z_multivolume_streams_even_when_a_later_part_is_selected() {
    let mut items = dir_items("z7m", true, true);
    items.reverse();
    let env = setup(&items).await;
    let loc = env.create("obf7m", &items).await;
    let movie = read("src/movie.mkv.bin");
    // Request each part explicitly, including later parts without a signature.
    for it in &items {
        let r = env.get(&format!("/nzb/stream/obf7m/{}", it.0), None).await;
        let st = r.status();
        let b = body(r).await;
        assert_eq!(
            st,
            StatusCode::OK,
            "{}: {}",
            it.0,
            String::from_utf8_lossy(&b)
        );
        assert!(b == movie, "{} body differs ({} bytes)", it.0, b.len());
    }
    let _ = loc;
}
