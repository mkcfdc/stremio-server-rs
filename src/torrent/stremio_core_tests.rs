use super::tests::{body_bytes, make_test_engine};
use super::*;
use axum::http::StatusCode;
use base64::Engine;
use serde_json::json;

pub(crate) type InfoHash = String;

async fn pack(dir: &std::path::Path) -> Vec<u8> {
    let src = dir.join("Blender Pack");
    std::fs::create_dir_all(&src).unwrap();
    for (name, len) in [
        ("Blender.S01E01.mp4", 3000),
        ("Blender.S01E02.mp4", 2000),
        ("Blender.S02E01.mp4", 5000),
        ("Blender.S01E02.srt", 10000),
        ("Blender.S02E02.mkv", 1000),
    ] {
        std::fs::write(src.join(name), vec![0u8; len]).unwrap();
    }
    let spawner = librqbit::spawn_utils::BlockingSpawner::new(2);
    librqbit::create_torrent(
        &src,
        librqbit::CreateTorrentOptions {
            piece_length: Some(16384),
            ..Default::default()
        },
        &spawner,
    )
    .await
    .unwrap()
    .as_bytes()
    .unwrap()
    .to_vec()
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{:02x}", x)).collect()
}

fn roundtrip(v: serde_json::Value) -> super::stremio_core_statistics::Statistics {
    let parsed: super::stremio_core_statistics::Statistics =
        serde_json::from_value(v.clone()).expect("stremio-core Statistics");
    let again = serde_json::to_value(&parsed).unwrap();
    let reparsed: super::stremio_core_statistics::Statistics =
        serde_json::from_value(again.clone()).unwrap();
    assert_eq!(parsed, reparsed);
    for (k, val) in again.as_object().unwrap() {
        if !val.is_null() || v.get(k).is_some() {
            let ours = &v[k];
            // Numeric widths may differ between integer and floating point JSON.
            if let (Some(a), Some(b)) = (val.as_f64(), ours.as_f64()) {
                assert_eq!(a, b, "{}", k);
            } else if k != "opts" {
                assert_eq!(val, ours, "{}", k);
            }
        }
    }
    parsed
}

async fn json_of(r: axum::response::Response) -> serde_json::Value {
    let status = r.status();
    let body = body_bytes(r).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    serde_json::from_slice(&body).unwrap()
}

#[test]
fn blob_decoding_prefers_hex_and_keeps_base64() {
    let t = b"d4:infod4:name4:testee".to_vec();
    assert_eq!(compat::decode_blob(&hex(&t)).unwrap(), t);
    assert_eq!(compat::decode_blob(&hex(&t).to_uppercase()).unwrap(), t);
    let b64 = base64::engine::general_purpose::STANDARD.encode(&t);
    assert_eq!(compat::decode_blob(&b64).unwrap(), t);
    assert!(compat::decode_blob("!!!not-base64!!!").is_err());
}

#[test]
fn guesses_episodes_and_falls_back_to_largest_media() {
    let files: Vec<serde_json::Value> = [
        ("Season 1/Show.S01E01.mkv", 100),
        ("Season 1/Show.S01E02E03.mkv", 200),
        ("Season 2/Show.2x01.mkv", 300),
        ("Season 3/Episode 4.mkv", 400),
        ("Season 3/05 - Title.mp4", 500),
        ("Season 3/Show.S03E04.srt", 9000),
        ("Extras/movie.1920x1080.mp4", 800),
    ]
    .iter()
    .map(|(p, l)| json!({"path": p, "length": l}))
    .collect();
    let g = |s: u64, e: u64| compat::guess_file_idx(&files, &json!({"season": s, "episode": e}));
    assert_eq!(g(1, 1), 0);
    assert_eq!(g(1, 3), 1);
    assert_eq!(g(2, 1), 2);
    assert_eq!(g(3, 4), 3);
    assert_eq!(g(3, 5), 4);
    assert_eq!(g(9, 9), 6);
    assert_eq!(compat::guess_file_idx(&files, &json!({})), 6);
    assert_eq!(
        compat::guess_file_idx(&[json!({"path": "readme.txt", "length": 1})], &json!({})),
        -1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_and_stats_match_stremio_core() {
    for use_hex in [true, false] {
        let tmp = std::env::temp_dir().join(format!(
            "stremio_rs_t_core_{}_{}",
            std::process::id(),
            use_hex
        ));
        let _ = std::fs::remove_dir_all(&tmp);
        let t = pack(&tmp).await;
        let engine = make_test_engine(
            tmp.join("download"),
            2_000_000_000,
            Duration::from_secs(300),
        )
        .await;
        let blob = if use_hex {
            hex(&t)
        } else {
            base64::engine::general_purpose::STANDARD.encode(&t)
        };
        let body = serde_json::to_vec(&json!({"blob": blob})).unwrap();
        let created = json_of(engine.handle_create_generic(&body, "").await).await;
        let st = roundtrip(created.clone());
        let ih = st.info_hash.clone();
        assert_eq!(st.files.len(), 5);
        let index = |name: &str| {
            st.files
                .iter()
                .position(|f| f.name == name)
                .expect("file in torrent")
        };
        let largest = index("Blender.S02E01.mp4");
        let episode = index("Blender.S01E02.mp4");
        let last_episode = index("Blender.S02E02.mkv");
        assert_eq!(created["guessedFileIdx"], largest);
        assert_eq!(st.opts.connections, Some(55));

        let body = br#"{"guessFileIdx":{"season":1,"episode":2}}"#;
        let picked = json_of(engine.handle_create(&ih, body, "").await).await;
        assert_eq!(picked["guessedFileIdx"], episode);

        let all = json_of(engine.handle_stats_one(&ih, None)).await;
        assert_eq!(all["guessedFileIdx"], episode);
        roundtrip(all);
        let one = json_of(engine.handle_stats_one(&ih, Some(last_episode))).await;
        let one_st = roundtrip(one);
        assert_eq!(one_st.stream_name.as_deref(), Some("Blender.S02E02.mkv"));

        let no_guess = json_of(
            engine
                .handle_create(&ih, br#"{"guessFileIdx":false}"#, "")
                .await,
        )
        .await;
        assert_eq!(no_guess["guessedFileIdx"], episode);

        let largest_resp = json_of(
            engine
                .handle_create(&ih, br#"{"guessFileIdx":{}}"#, "")
                .await,
        )
        .await;
        assert_eq!(largest_resp["guessedFileIdx"], largest);

        let last = json_of(
            engine
                .handle_create(&ih, br#"{"guessFileIdx":{"season":2,"episode":2}}"#, "")
                .await,
        )
        .await;
        assert_eq!(last["guessedFileIdx"], last_episode);

        let mut broken = last.clone();
        broken.as_object_mut().unwrap().remove("opts");
        assert!(
            serde_json::from_value::<super::stremio_core_statistics::Statistics>(broken).is_err()
        );
        let _ = engine.handle_remove_all().await;
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
