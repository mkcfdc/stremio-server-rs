use super::*;

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeviceInfo {
    available_hardware_accelerations: Vec<String>,
}

#[tokio::test]
async fn device_info_and_settings_match_stremio_core() {
    let http = reqwest::Client::new();
    for (device, expected) in [
        ("/dev/null", vec!["vaapi".to_string()]),
        ("/nonexistent/rs45-render-device", vec![]),
    ] {
        let (base, _app, tmp) =
            spawn_test_server_with(|c| c.vaapi_device = device.to_string()).await;
        let v: serde_json::Value = http
            .get(format!("{}/device-info", base))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let d: DeviceInfo = serde_json::from_value(v).unwrap();
        assert_eq!(d.available_hardware_accelerations, expected);

        let v: serde_json::Value = http
            .get(format!("{}/settings", base))
            .header("host", "192.168.0.207:11470")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let opts = v["options"].as_array().unwrap();
        let remote = opts.iter().find(|o| o["id"] == "remoteHttps").unwrap();
        assert_eq!(
            remote["selections"][0],
            serde_json::json!({"name":"Disabled","val":""})
        );
        assert!(remote["selections"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["val"] == "192.168.0.207"));
        let cache = opts.iter().find(|o| o["id"] == "cacheRoot").unwrap();
        assert_eq!(cache["selections"][0]["val"], v["values"]["cacheRoot"]);
        let _ = std::fs::remove_dir_all(tmp);
    }
}

#[tokio::test]
async fn probe_reports_attachment_filename_and_mime_type() {
    let (base, _app, tmp) = spawn_test_server().await;
    let font = tmp.join("TestFont.ttf");
    std::fs::write(&font, b"test font data").unwrap();
    let media = tmp.join("font.mkv");
    let status = std::process::Command::new("ffmpeg")
        .args([
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc=size=160x120:rate=10",
            "-t",
            "1",
            "-c:v",
            "mpeg4",
        ])
        .arg("-attach")
        .arg(&font)
        .args([
            "-metadata:s:t:0",
            "mimetype=application/x-truetype-font",
            "-metadata:s:t:0",
            "filename=TestFont.ttf",
        ])
        .arg("-y")
        .arg(&media)
        .status();
    // The Docker runtime image bundles a reduced FFmpeg; only skip when no FFmpeg exists.
    let Ok(status) = status else {
        let _ = std::fs::remove_dir_all(tmp);
        return;
    };
    assert!(status.success());
    let bytes = std::fs::read(&media).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = axum::Router::new().route(
        "/font.mkv",
        axum::routing::get(move || {
            let bytes = bytes.clone();
            async move { bytes }
        }),
    );
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let http = reqwest::Client::new();
    let v: serde_json::Value = http
        .get(format!("{}/hlsv2/probe", base))
        .query(&[("mediaURL", format!("http://{}/font.mkv", addr))])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let streams = v["streams"].as_array().expect("probe streams");
    let a = streams
        .iter()
        .find(|s| s["track"] == "attachment")
        .expect("attachment stream");
    assert_eq!(a["filename"], "TestFont.ttf");
    assert_eq!(a["mimeType"], "application/x-truetype-font");
    let video = streams.iter().find(|s| s["track"] == "video").unwrap();
    assert!(video.get("filename").is_none());
    server.abort();
    let _ = std::fs::remove_dir_all(tmp);
}
