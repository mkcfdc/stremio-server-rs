//! `stremio-rs` — lean Rust Stremio streaming server v4.23.0 replacement.
//!
//! Serves Stremio clients (Android, Android TV, Desktop, Web) and the Roku channel:
//! - Native `librqbit` BitTorrent engine with file-only focus & next-episode prefetch
//! - Native `hlsv2` + Roku VOD HLS transcoding with instant forward/backward seek
//! - Archives (zip/tar/tgz/rar/7z), FTP, Usenet/NZB, Casting (Chromecast + DLNA),
//!   Subtitles & subtitle auto-sync signatures, yt-dlp, Proxy, and Local add-on.

mod archives;
mod autosync;
mod bif;
mod casting;
mod castv2;
mod config;
pub(crate) mod disc;
mod extras;
pub(crate) mod fs;
mod ftp;
mod hls;
mod lz;
mod monitor;
pub(crate) mod nzb;
mod proxy;
mod routes;
mod samples;
mod settings;
#[path = "subtitles/mod.rs"]
mod subtitle_sig;
mod tls;
mod torrent;
mod torrent_routes;
mod util;

#[cfg(test)]
#[path = "tests/server_tests.rs"]
mod tests;

pub(crate) use config::Config;
pub(crate) use util::{hash_id, log, percent_decode, query_str, query_url, random_token};

use axum::{
    extract::{DefaultBodyLimit, Path as AxPath},
    routing::{any, get},
    Router,
};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::Mutex;

pub struct App {
    pub cfg: Config,
    pub jobs: Mutex<HashMap<String, hls::Job>>,
    pub tokens: Mutex<HashMap<String, String>>,
    pub settings: Mutex<serde_json::Map<String, serde_json::Value>>,
    pub client: reqwest::Client,
    pub(crate) relay_client: reqwest::Client,
    pub torrents: Option<Arc<torrent::TorrentEngine>>,
    pub casting: Arc<casting::CastingManager>,
    pub archives: Arc<archives::ArchiveManager>,
    pub disc: Arc<disc::DiscManager>,
    pub nzb: Arc<nzb::NzbManager>,
    pub probe_cache: hls::ProbeCache,
    /// Set after a hardware encoder fails; later jobs then use libx264.
    pub hw_disabled: std::sync::atomic::AtomicBool,
    pub fs: Arc<fs::FsManager>,
    pub ftp: Arc<ftp::FtpManager>,
    pub seg_cache: hls::segcache::SegCache,
    pub tls: Arc<tls::TlsManager>,
    pub monitor: monitor::Monitor,
    pub bif: Arc<bif::BifManager>,
}

pub type Shared = Arc<App>;

fn build_router(app: Shared) -> Router {
    let max_body = app.cfg.max_body_bytes;
    // Route-specific limits run inside the global limit and override only these routes.
    let nzb_router = Router::new()
        .route(
            "/nzb/create",
            any(|s, q, h, b| nzb::nzb_create(s, None, q, h, b)),
        )
        .route(
            "/nzb/create/:createKey",
            any(|s, k, q, h, b| nzb::nzb_create(s, Some(k), q, h, b)),
        )
        .route(
            "/nzb/stream",
            get(|s, q, m, h| nzb::nzb_stream(s, None, q, m, h))
                .head(|s, q, m, h| nzb::nzb_stream(s, None, q, m, h)),
        )
        .route(
            "/nzb/stream/:key/:fileName",
            get(|s, k, q, m, h| nzb::nzb_stream(s, Some(k), q, m, h))
                .head(|s, k, q, m, h| nzb::nzb_stream(s, Some(k), q, m, h)),
        )
        .route("/nzb/check", axum::routing::post(nzb::nzb_check))
        .route("/nzb/prewarm", axum::routing::post(nzb::nzb_prewarm))
        .route_layer(DefaultBodyLimit::max(app.cfg.nzb_max_bytes));
    let router = Router::new()
        .route("/", get(routes::root_redirect))
        .route("/favicon.ico", get(extras::favicon))
        .route("/heartbeat", get(settings::heartbeat))
        .route("/probe", get(hls::routes::hlsv2_probe))
        .route("/thumb.jpg", get(extras::thumb_query))
        .route("/bif/check", get(bif::bif_check))
        .route("/bif/:key", get(bif::bif_serve).head(bif::bif_serve))
        .route("/subtitles.vtt", get(routes::subtitles_vtt))
        .route("/subtitles.srt", get(routes::subtitles_srt))
        .route("/subtitlesTracks", get(routes::subtitles_tracks))
        .route("/embedded/:track", get(routes::embedded_vtt))
        .route("/subtitles/autosync.vtt", get(autosync::autosync_vtt))
        .route("/subtitles/autosync.json", get(autosync::autosync_json))
        .route("/subtitleSignature", get(extras::subtitle_signature))
        .route("/opensubHash", get(routes::opensub_hash))
        .route("/tracks/:url", get(extras::tracks_route))
        .route("/samples/:file", get(samples::handle_sample))
        .route("/yt/:id", get(extras::yt_route))
        .route("/embedded-ass", get(extras::embedded_ass_metadata))
        .route("/embedded-ass/", get(extras::embedded_ass_metadata))
        .route("/embedded-ass/fonts", get(extras::embedded_ass_fonts))
        .route("/embedded-ass/font/:font", get(extras::embedded_ass_fonts))
        .route("/embedded-ass/:track", get(extras::embedded_ass_track))
        .route(
            "/local-addon/manifest.json",
            get(routes::local_addon_manifest),
        )
        .route(
            "/local-addon/catalog/:type/:id",
            get(routes::local_addon_catalog),
        )
        .route("/local-addon/meta/:type/:id", get(routes::local_addon_meta))
        .route(
            "/local-addon/stream/:type/:id",
            get(routes::local_addon_stream),
        )
        .route("/casting", get(casting::casting_list))
        .route("/casting/", get(casting::casting_list))
        .route("/casting/transcode", get(casting::casting_transcode))
        .route("/casting/convert", get(casting::casting_transcode))
        .route("/casting/:devID", get(casting::casting_device))
        .route("/casting/:devID/player", any(casting::casting_player))
        .route(
            "/roku/send",
            axum::routing::get(casting::roku_send).post(casting::roku_send),
        )
        .route("/get-https", get(tls::get_https))
        .route("/hwaccel-profiler", get(routes::hwaccel_profiler))
        .route("/proxy", get(proxy::proxy_query).head(proxy::proxy_query))
        .route("/proxy/", get(proxy::proxy_query).head(proxy::proxy_query))
        .route(
            "/proxy/:opts/*rest",
            get(proxy::proxy_path).head(proxy::proxy_path),
        )
        .route("/health", get(settings::health))
        .route(
            "/settings",
            get(settings::get_settings).post(settings::post_settings),
        )
        .route("/stats.json", get(settings::stats))
        .route("/cache", get(settings::cache_stats))
        .route("/network-info", get(settings::network_info))
        .route("/device-info", get(settings::device_info))
        .route("/hlsv2/probe", get(hls::routes::hlsv2_probe))
        .route("/hlsv2/status", get(hls::routes::hlsv2_status))
        .route("/hlsv2/:id/master.m3u8", get(hls::routes::hlsv2_master))
        .route("/hlsv2/:id/burn", get(extras::hlsv2_burn))
        .route("/hlsv2/:id/destroy", get(hls::routes::hlsv2_destroy))
        .route(
            "/hlsv2/:id/source/subtitle/:sub",
            get(extras::hlsv2_source_subtitle),
        )
        .route(
            "/hlsv2/:id/source/attachment/:att",
            get(extras::hlsv2_source_attachment),
        )
        .route("/hlsv2/:id/:track", get(hls::routes::hlsv2_media))
        .route("/hlsv2/:id/:dir/:file", get(hls::routes::hlsv2_segment))
        .route("/roku.m3u8", get(hls::routes::roku_m3u8))
        .route("/s/:id/:name", get(hls::routes::roku_segment))
        .route("/stop", get(hls::routes::stop_all))
        .route("/src/:token", get(proxy::relay).head(proxy::relay))
        .route("/disc/open", get(disc::disc_open))
        .route(
            "/disc/:key/:name",
            get(disc::stream::serve_disc_stream).head(disc::stream::serve_disc_stream),
        )
        // Archive routes: /zip, /tar, /tgz, /rar, /7zip
        .route(
            "/zip/create",
            any(|s, q, b| archives::archive_create(s, AxPath("zip".into()), q, b)),
        )
        .route(
            "/zip/create/:key",
            any(|s, AxPath(k): AxPath<String>, q, b| {
                archives::archive_create_with_key(s, AxPath(("zip".into(), k)), q, b)
            }),
        )
        .route(
            "/zip/stream",
            get(|s, q, m, h| archives::archive_stream_query(s, AxPath("zip".into()), q, m, h))
                .head(|s, q, m, h| {
                    archives::archive_stream_query(s, AxPath("zip".into()), q, m, h)
                }),
        )
        .route(
            "/zip/stream/:key/:fileName",
            get(|s, AxPath((k, f)): AxPath<(String, String)>, q, m, h| {
                archives::archive_stream_key(s, AxPath(("zip".into(), k, f)), q, m, h)
            })
            .head(|s, AxPath((k, f)): AxPath<(String, String)>, q, m, h| {
                archives::archive_stream_key(s, AxPath(("zip".into(), k, f)), q, m, h)
            }),
        )
        .route(
            "/tar/create",
            any(|s, q, b| archives::archive_create(s, AxPath("tar".into()), q, b)),
        )
        .route(
            "/tar/create/:key",
            any(|s, AxPath(k): AxPath<String>, q, b| {
                archives::archive_create_with_key(s, AxPath(("tar".into(), k)), q, b)
            }),
        )
        .route(
            "/tar/stream",
            get(|s, q, m, h| archives::archive_stream_query(s, AxPath("tar".into()), q, m, h))
                .head(|s, q, m, h| {
                    archives::archive_stream_query(s, AxPath("tar".into()), q, m, h)
                }),
        )
        .route(
            "/tar/stream/:key/:fileName",
            get(|s, AxPath((k, f)): AxPath<(String, String)>, q, m, h| {
                archives::archive_stream_key(s, AxPath(("tar".into(), k, f)), q, m, h)
            })
            .head(|s, AxPath((k, f)): AxPath<(String, String)>, q, m, h| {
                archives::archive_stream_key(s, AxPath(("tar".into(), k, f)), q, m, h)
            }),
        )
        .route(
            "/tgz/create",
            any(|s, q, b| archives::archive_create(s, AxPath("tgz".into()), q, b)),
        )
        .route(
            "/tgz/create/:key",
            any(|s, AxPath(k): AxPath<String>, q, b| {
                archives::archive_create_with_key(s, AxPath(("tgz".into(), k)), q, b)
            }),
        )
        .route(
            "/tgz/stream",
            get(|s, q, m, h| archives::archive_stream_query(s, AxPath("tgz".into()), q, m, h))
                .head(|s, q, m, h| {
                    archives::archive_stream_query(s, AxPath("tgz".into()), q, m, h)
                }),
        )
        .route(
            "/tgz/stream/:key/:fileName",
            get(|s, AxPath((k, f)): AxPath<(String, String)>, q, m, h| {
                archives::archive_stream_key(s, AxPath(("tgz".into(), k, f)), q, m, h)
            })
            .head(|s, AxPath((k, f)): AxPath<(String, String)>, q, m, h| {
                archives::archive_stream_key(s, AxPath(("tgz".into(), k, f)), q, m, h)
            }),
        )
        .route(
            "/rar/create",
            any(|s, q, b| archives::archive_create(s, AxPath("rar".into()), q, b)),
        )
        .route(
            "/rar/create/:key",
            any(|s, AxPath(k): AxPath<String>, q, b| {
                archives::archive_create_with_key(s, AxPath(("rar".into(), k)), q, b)
            }),
        )
        .route(
            "/rar/stream",
            get(|s, q, m, h| archives::archive_stream_query(s, AxPath("rar".into()), q, m, h))
                .head(|s, q, m, h| {
                    archives::archive_stream_query(s, AxPath("rar".into()), q, m, h)
                }),
        )
        .route(
            "/rar/stream/:key/:fileName",
            get(|s, AxPath((k, f)): AxPath<(String, String)>, q, m, h| {
                archives::archive_stream_key(s, AxPath(("rar".into(), k, f)), q, m, h)
            })
            .head(|s, AxPath((k, f)): AxPath<(String, String)>, q, m, h| {
                archives::archive_stream_key(s, AxPath(("rar".into(), k, f)), q, m, h)
            }),
        )
        .route(
            "/7zip/create",
            any(|s, q, b| archives::archive_create(s, AxPath("7zip".into()), q, b)),
        )
        .route(
            "/7zip/create/:key",
            any(|s, AxPath(k): AxPath<String>, q, b| {
                archives::archive_create_with_key(s, AxPath(("7zip".into(), k)), q, b)
            }),
        )
        .route(
            "/7zip/stream",
            get(|s, q, m, h| archives::archive_stream_query(s, AxPath("7zip".into()), q, m, h))
                .head(|s, q, m, h| {
                    archives::archive_stream_query(s, AxPath("7zip".into()), q, m, h)
                }),
        )
        .route(
            "/7zip/stream/:key/:fileName",
            get(|s, AxPath((k, f)): AxPath<(String, String)>, q, m, h| {
                archives::archive_stream_key(s, AxPath(("7zip".into(), k, f)), q, m, h)
            })
            .head(|s, AxPath((k, f)): AxPath<(String, String)>, q, m, h| {
                archives::archive_stream_key(s, AxPath(("7zip".into(), k, f)), q, m, h)
            }),
        )
        // Remote-file named source routes (FTP/FTPS, SFTP, SMB, NFS)
        .route("/fs/:source/*path", get(fs::fs_stream).head(fs::fs_stream))
        // FTP routes
        .route("/ftp/create", any(ftp::ftp_create))
        .route("/ftp/create/:createKey", any(ftp::ftp_create_with_key))
        .route(
            "/ftp/stream/:key/:fileName",
            get(ftp::ftp_stream).head(ftp::ftp_stream),
        )
        .route("/ftp/:fileName", any(ftp::ftp_create_filename))
        // Torrent routes
        .route("/create", any(torrent_routes::torrent_create_generic))
        .route(
            "/removeAll",
            get(torrent_routes::torrent_remove_all).post(torrent_routes::torrent_remove_all),
        )
        .route("/:ih/:seg", any(torrent_routes::torrent_two_seg))
        .route("/:ih/:idx/:third", any(torrent_routes::torrent_three_seg))
        .fallback(any(proxy::fallback));
    // Axum layers only cover routes already added, so merge NZB routes first.
    let router = router.merge(nzb_router);
    let router = if app.cfg.metrics {
        router
            .route("/status", get(monitor::status))
            .route("/metrics", get(monitor::metrics))
            .layer(axum::middleware::from_fn_with_state(
                app.clone(),
                monitor::track_requests,
            ))
    } else {
        router
            .route("/status", any(monitor::disabled))
            .route("/metrics", any(monitor::disabled))
    };
    router
        .layer(DefaultBodyLimit::max(max_body))
        .layer(axum::middleware::from_fn(proxy::cors))
        .with_state(app)
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => log("received SIGINT, shutting down gracefully"),
        _ = terminate => log("received SIGTERM, shutting down gracefully"),
    }
}

#[tokio::main]
async fn main() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let cfg = Config::from_env();
    let _ = tokio::fs::create_dir_all(&cfg.cache).await;
    if let Ok(mut rd) = tokio::fs::read_dir(&cfg.cache).await {
        while let Ok(Some(e)) = rd.next_entry().await {
            if e.path().is_dir()
                && e.file_name() != "torrents"
                && e.file_name() != hls::segcache::CACHE_DIR_NAME
                && e.file_name() != "nzb_segments"
            {
                let _ = tokio::fs::remove_dir_all(e.path()).await;
            }
        }
    }
    let loaded_settings = settings::default_settings(&cfg.cache);
    let torrent_settings = torrent::TorrentSettings::from_map(&loaded_settings);
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(15))
        .pool_max_idle_per_host(16)
        .tcp_nodelay(true)
        .build()
        .expect("client");
    let relay_client = reqwest::Client::builder()
        .user_agent(
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        )
        .redirect(reqwest::redirect::Policy::limited(10))
        .connect_timeout(Duration::from_secs(15))
        .pool_max_idle_per_host(16)
        .tcp_nodelay(true)
        .build()
        .expect("relay_client");
    let torrents = if config::env_or("STREMIO_RS_TORRENTS", "1") != "0" {
        let tdir = cfg.cache.join("torrents");
        match torrent::TorrentEngine::new(tdir, torrent_settings).await {
            Ok(e) => {
                log("librqbit native torrent engine ready");
                Some(Arc::new(e))
            }
            Err(e) => {
                util::log_warn(&format!("librqbit init failed ({})", e));
                None
            }
        }
    } else {
        None
    };

    let casting_mgr = casting::CastingManager::new(relay_client.clone());
    if config::env_or("CASTING_DISABLED", "0") != "1" {
        casting_mgr.spawn_discovery();
    }

    let app: Shared = Arc::new(App {
        monitor: crate::monitor::Monitor::new(&cfg),
        bif: crate::bif::BifManager::new(&cfg.cache, cfg.bif_cache_max, cfg.bif_interval_secs),
        cfg: cfg.clone(),
        jobs: Mutex::new(HashMap::new()),
        tokens: Mutex::new(HashMap::new()),
        settings: Mutex::new(loaded_settings),
        client,
        relay_client,
        torrents,
        casting: casting_mgr,
        archives: archives::ArchiveManager::new(),
        disc: Arc::new(disc::DiscManager::new()),
        nzb: nzb::NzbManager::new(),
        probe_cache: hls::ProbeCache::new(),
        hw_disabled: std::sync::atomic::AtomicBool::new(false),
        fs: fs::FsManager::from_env(),
        ftp: ftp::FtpManager::new(),
        seg_cache: hls::segcache::SegCache::open(
            &cfg.cache,
            cfg.segment_cache_max,
            cfg.segment_cache_ttl,
        ),
        tls: Arc::new(tls::TlsManager::new(
            tls::TlsConfig::from_env(),
            cfg.cache.clone(),
        )),
    });
    app.nzb.cache.init_disk_cache(&app.cfg.cache).await;
    tokio::spawn(settings::warm_host_addresses());
    tokio::spawn(hls::reaper(app.clone()));
    tokio::spawn(hls::cache_worker(app.clone()));
    let router = build_router(app.clone());
    let addr = format!("{}:{}", cfg.bind, cfg.port);
    log(&format!(
        "stremio-rs v{} listening on {} (encoder={}, max_transcodes={}, proxy_policy={:?}, {})",
        settings::SERVER_VERSION,
        addr,
        cfg.encoder,
        cfg.max_transcodes,
        cfg.proxy_policy,
        if cfg.upstream.is_empty() {
            "standalone"
        } else {
            "upstream fallback enabled"
        }
    ));
    let listener = tokio::net::TcpListener::bind(&addr).await.expect("bind");
    let shutdown_app = app.clone();
    let https_task = tokio::spawn(tls::serve_https(
        app.clone(),
        router.clone(),
        shutdown_signal(),
    ));
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("serve");
    let _ = https_task.await;
    hls::kill_all_jobs(&shutdown_app, "shutdown").await;
    log("stremio-rs exited cleanly");
}
