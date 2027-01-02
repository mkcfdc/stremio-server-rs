# Changelog

All notable changes to `stremio-server-rs` are documented here.
The reported protocol `serverVersion` remains `4.23.0-rs` for client compatibility.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added
- Pure-Rust disc-image streaming (`src/disc/`) with zero external GPL/LGPL dependencies and no ffmpeg rebuild:
  - Detects ISO 9660 (`CD001`), UDF 1.02–2.60 (including Type 2 Metadata Partitions), ISO+UDF bridge, raw 2352-byte BIN/CUE (MODE1 and MODE2/XA Form 1), and bare `BDMV`/`VIDEO_TS` folders.
  - Blu-ray main-title selection: parses `BDMV/PLAYLIST/*.mpls`, picks the longest playlist, and joins multi-clip `BDMV/STREAM/*.m2ts` extents in order.
  - DVD main-title selection: parses `VIDEO_TS.IFO` (`TT_SRPT`) and `VTS_xx_0.IFO` (`PGCIT`), picks the longest title, maps multi-cell ranges onto `VTS_xx_1..9.VOB`, skips menu VOBs (`*_0.VOB`) and secondary angles.
  - Virtual HTTP Range endpoints (`GET /disc/open?url=...`, `GET/HEAD /disc/:key/:name`) wired into `/roku.m3u8`, `/hlsv2/:id/master.m3u8`, and `/hlsv2/probe` with duration taken from MPLS/IFO rather than the demuxer, and skipping full-file packet probing on unindexed disc streams.
  - Works over local files/folders, HTTP Range, NZB, torrent, and stored single-/multi-volume RAR sets.
  - Selection hooks in NZB, RAR/7z/zip containers, archives, and torrents recognize `.iso`/`.img`/`.bin` while preserving existing priority for normal video files.
  - Clear HTTP `422 Unprocessable Entity` with `X-Disc-Error` header (`encrypted` for AACS/CSS discs, `compressed-archive` for disc images inside compressed RAR/7z/zip archives).

### Changed
- Legacy FTP routes now share pooled FTP/FTPS sessions (EPSV with PASV fallback, IPv4 and IPv6), reject CR/LF in FTP URLs, evict the least recently used entry when the 64-entry session map is full instead of clearing it, and redact passwords in debug output. Route behaviour is unchanged.
- Faster torrent seeks via pinned [`mkcfdc/rqbit`](https://github.com/mkcfdc/rqbit) (`7b8518cf`): ported `ikatson/rqbit` PR #702 (1× urgent-piece steal from slower peers, missing-chunk filtering, owner check before adding requests), added libtorrent-style multi-peer urgent piece fetching (up to 3 peers per urgent piece with varied chunk order, helper promotion on peer disconnect, and request cancellation on completion), and opened ranged/tail streams directly at the seek offset (`stream_at_with_lookahead`) so idle peers wake on the target piece immediately. In two alternating A/B sessions on Big Buck Bunny (30 uncached mid-file seeks per build each), seek first-byte latency dropped from 611.8 ms to 241.5 ms p50 and from 1,695.4 ms to 395.3 ms p90 in the first session, and from 601.0 ms to 306.4 ms p50 and from 1,753.4 ms to 554.3 ms p90 in the second. Sustained throughput did not regress, and the short-read bandwidth saving is unchanged; see [BENCHMARK.md](BENCHMARK.md).
- `/settings` and `/network-info` cache the host LAN addresses for 60 seconds instead of spawning `hostname -I` on every request, which restores the previous `/settings` latency.
- Torrent streams use an adaptive lookahead window: small bounded reads keep a tight window, while larger and open-ended playback reads look ahead over the requested range, improving sustained throughput while keeping the short-read bandwidth savings.
- Documented a back-to-back A/B of the January 1 benchmark regressions in [BENCHMARK.md](BENCHMARK.md).
- Reran the benchmark suites on an AVX2 host and documented current results, including slower API requests, torrent reads and concurrent conversions; see [BENCHMARK.md](BENCHMARK.md).

### Added
- Subtitle auto-sync: `GET /subtitles/autosync.vtt?video=<media>&from=<subtitle>[&track=N][&offset=ms]` returns an add-on subtitle aligned to the embedded subtitle timing, and `GET /subtitles/autosync.json` reports the result (`applied`, `method`, `confidence`, `offsetMs`, `scale`). The fit is a constant offset, plus a frame-rate ratio (for example 23.976 vs 25 fps) when that fits clearly better. Below the confidence threshold the original subtitle is returned unchanged. When the file has no embedded text track, bitmap-only embedded timing from the `/subtitleSignature` index is used, and with no embedded subtitle timing at all the server falls back to voice-activity alignment against the audio (up to 25 minutes of audio, 90 s timeout, one ffmpeg thread). Results are cached per media, subtitle and track. Logs never include media or subtitle URLs.
- Fixed cast device list in `CAST_DEVICES` for Roku, Chromecast and DLNA, probed by unicast so it works on Docker bridge networks. `CAST_PUBLIC_BASE` sets the address devices use to reach the server. Multicast mDNS/SSDP discovery is now opt-in with `CASTING_MULTICAST=1`.
- `GET` and `POST /roku/send?contentId=&mediaType=` open a title page in the sideloaded Roku channel.
- HLS casting to Chromecast: existing HLS streams pass through, and other sources are served through `/hlsv2`. Subtitles selected during playback are forwarded to the device.
- Lazy Roku BIF scrub thumbnails: `GET /bif/check` queues or checks background generation and `GET /bif/<key>.bif` serves the file. Limited by `STREMIO_RS_BIF_CACHE_MAX` (default 512 MiB) and spaced by `STREMIO_RS_BIF_INTERVAL_SECS` (default 30). Generation pauses while the server is busy with live playback.
- `stripDoVi=1` on `/hlsv2` and `/roku.m3u8` removes Dolby Vision metadata without re-encoding: profiles 8.1 and 7 become HDR10, 8.4 becomes HLG and 8.2 becomes SDR. Profile 5 returns HTTP 422.
- Device-aware audio-only transcoding: the server copies video that the client supports and converts only unsupported audio, such as DTS to AAC for Roku.
- `audioTrack=N` (alias `audioStreamIndex=N`) selects the audio track for `/hlsv2` and `/roku.m3u8`.
- `GET /embedded/N.vtt` extracts embedded text subtitles as WebVTT, and `GET /subtitlesTracks?from=<media>` lists embedded subtitle tracks. `offset=<ms>` shifts external and embedded subtitle timing.
- `/hlsv2/probe` reports default, forced, commentary and hearing-impaired track flags and whether subtitle tracks are text or bitmap.
- Direct range streaming of stored 7z and ZIP archives from NZB releases, alongside stored RAR archives.
- `archive` classification in `POST /nzb/check`, and an `x-archive-reason` header when an unreadable, encrypted or incomplete archive is rejected.
- `POST /nzb/check` checks sample NZB articles for availability across multiple NNTP providers, with per-provider statistics.

- Torrent playback window (`stream_only`) via pinned [`mkcfdc/rqbit`](https://github.com/mkcfdc/rqbit) fork: peers download only pieces inside active stream lookahead windows, cutting idle/short-read bandwidth and disk usage.
- One-shot tail-piece prefetch for video files so MP4 `moov` atoms and MKV `Cues` are ready for immediate suffix-range reads.
- Automatic idle torrent pause (`STREMIO_RS_TORRENT_IDLE_SEC`, default 300s) with transparent resume on next stream request, continuous `last_used` updates during playback, and eviction protection while any stream is active.
- Persistent DHT routing table stored under `<cache>/torrents/dht.json`.
- Optional BitTorrent rate limits (`STREMIO_RS_TORRENT_DL_LIMIT`, `STREMIO_RS_TORRENT_UL_LIMIT`), `tr=` tracker query parameter forwarding on direct stream routes, and additional `/stats.json` telemetry (`paused`, `activeStreams`, `metadataMs`, `firstByteMs`, per-file `bufferedBytes`).
- Per-provider NNTP priority lanes (demand reads, nearest read-ahead, and background checks/prewarm with a small guaranteed share), bounded drain on seek/cancel, cancellation-safe single-flight segment fetches, async bounded disk cache writes with zero-copy disk reads, range-clamped read-ahead, next-volume RAR header prefetch, LIFO connection reuse with faster idle eviction, transport circuit breaker (ignoring 430s), and per-release provider affinity.
- `POST /nzb/prewarm` stores the opening NZB segments in the disk cache for faster playback.
- NZB availability checks sample 20 evenly spaced segments by default using pipelined STAT requests and stop at the first article missing on all providers.
- Configurable NZB read-ahead: `STREMIO_RS_NZB_READAHEAD` (default 16 segments, previously a fixed 4) and `STREMIO_RS_NZB_READAHEAD_MB` (default 24 MiB). Each stream response prefetches upcoming segments in parallel and cancels outstanding prefetch work when the client closes or seeks.
- NZB breakdown in monitoring: streams.nzb and the nzb section in /status, with matching Prometheus metrics for streams, sessions, NNTP connections, fetched articles and errors.
- The server's HTTPS address is reported as `https.url` in `/status`, as `stremio_rs_https_info{url}` in `/metrics`, and in the INFO log at startup and whenever a certificate is obtained or renewed.
- Monitoring endpoints: `GET /status` (compact JSON for Home Assistant) and `GET /metrics` (Prometheus text, `stremio_rs_*`). They expose only aggregate data and can be disabled with `STREMIO_RS_METRICS=0`.
- HTTPS listener on port 12470, like the official streaming server, serving the same routes as HTTP. `/get-https` obtains and caches the Stremio certificate for `<ip-with-dashes>.<id>.stremio.rocks` and renews it automatically. `STREMIO_RS_TLS_CERT`/`STREMIO_RS_TLS_KEY` select a user-supplied certificate, `STREMIO_RS_HTTPS_PORT` changes the port, and `STREMIO_RS_HTTPS=0` or `NO_HTTPS_SERVER=1` disables the listener. `GET /settings` over HTTPS reports an `https://` `baseUrl`.
- Persistent disk cache for converted HLS segments on `/hlsv2` and `/roku.m3u8`, bounded by `STREMIO_RS_SEGMENT_CACHE_MAX` (default 5 GiB, `0` disables) and `STREMIO_RS_SEGMENT_CACHE_TTL` (default 24 hours). Statistics are available at `/cache` and under `segmentCache` in `/stats.json`.

- Read-only remote-file streaming from named FTP, explicit FTPS, SFTP, SMB2/SMB3 and NFS (v3 and v4.1) sources at `GET`/`HEAD /fs/<source>/<path>` with HTTP `Range` support. Sources are defined in a private JSON file given by `STREMIO_RS_FS_SOURCES_FILE`, with `password_file`/`private_key_file` secret files, SFTP `SHA256:` host-key checks, and an optional NFSv3 `mountport`. A shared in-memory block cache (`STREMIO_RS_FS_CACHE_MB`, default 64 MiB) and pipelined adaptive readahead serve small probes without readahead and ramp up for sequential playback. Paths are confined to each source root, including symlink checks. Each protocol is behind a Cargo feature (`fs-ftp`, `fs-sftp`, `fs-smb`, `fs-nfs`), all on by default. See [README.md](README.md#remote-files-ftp-ftps-sftp-smb-nfs).
- Compatibility tests for the existing `/ftp/*` routes and Stremio `lz` Ftp sources.

### Fixed
- Official Stremio client compatibility: /device-info returns a list, torrent statistics include opts and guessedFileIdx, torrent creation honours guessFileIdx and accepts hex blobs, and /hlsv2/probe reports attachment filenames and MIME types. /settings lists LAN addresses for remote HTTPS and shows the current cache root.
- Patched `librqbit` stream-permit deadlock (port of `ikatson/rqbit` PR #777) where opening 8+ concurrent streams stalled indefinitely, and woke idle peers on stream open / piece-boundary seeks.
- Fixed next-episode prefetch to track actual bytes read rather than the end of open-ended `Range: bytes=0-` requests or short container tail probes; direct streams and `HEAD` requests now select only the requested file, and `HEAD` no longer opens a torrent stream.
- NZB disk segment cache now survives server restarts; previously startup deleted it before rebuilding the index.
- NZB/Usenet streams are now included in the existing stream counters, byte totals and send rate. HTTP errors on NZB routes are also counted.

- Cast start positions are now interpreted correctly as milliseconds, and casting failures are reported as `{"error": "..."}`.
- NZB archives: rebuild obfuscated RAR sets from yEnc and PAR2 names, support old-style RAR volume rollover, and verify that a set is complete before streaming. The largest non-sample video is selected when no file is specified.
- Stream-copy seeks now start at the keyframe where the requested segment begins. Copy-mode playlists list the actual segments and durations, and requests past the last copy segment return 404.
- `/opensubHash` rejects origins that ignore range requests for files larger than 64 KiB, instead of returning an incorrect hash.
- Improved HLS probe reuse, conversion capacity handling and job identification.

## [0.3.0] - 2026-12-29

### Changed
- Merged the former separate Roku transcoder into `stremio-rs`: one binary serves `/roku.m3u8`, `/s/:id/:name` and `/stop`.
- `/roku.m3u8` returns 422 on probe failure or when no segments are produced.
- The default listen port is now `11470`, the same as the official streaming server (previously `11473`).
- Encoder setting accepts `h264_amf` and `auto`. Legacy `ROKU_RS_*` variables are accepted when the matching `STREMIO_RS_*` is unset (not port/bind).
- Docker: two targets from one Dockerfile, CPU-only `:latest`/`:mini` and `:gpu` with VAAPI drivers; minimal ffmpeg built from source; slimmed python3 for yt-dlp.
- Prepared the repository for release: dual MIT/Apache-2.0 license, generic documentation and deployment examples.
- Replaced embedded AV capability samples with synthetic samples generated by `scripts/generate-samples.py`; removed the obsolete `roku-rs` branch from the Docker entrypoint.

### Added
- Runtime fallback from `h264_vaapi` / `h264_amf` to libx264 for `/hlsv2` and `/roku.m3u8` (encoder fails to start, exits, or produces no segment within 10 s); later jobs use libx264. Added tests.
- Docker image with automatic VAAPI detection, Docker Compose configuration, and a GHCR publishing workflow for both image variants.
- Enabled GitHub Actions CI and publishing of multi-architecture (`linux/amd64`, `linux/arm64`) Docker images.

## [0.2.0] - 2026-12-29

### Architecture & code split
- Split the monolithic server entry file (1,990 lines) into focused modules: `config.rs`, `util.rs`, `hls/{mod,routes}.rs`, `settings.rs`, `proxy.rs`, `torrent_routes.rs`, and `tests/server_tests.rs`.
- Split the subtitle signature, NZB, archives, casting and torrent modules into cohesive submodule directories; every production source file is now under 600 lines.

### Performance & memory
- Stream archive downloads in 64 KiB chunks directly to disk instead of buffering entire archives in RAM.
- Zero-copy `Bytes::slice()` for `/nzb/stream` HTTP Range responses, and direct disk streaming for extracted RAR/7z payloads.
- Reused a shared no-redirect HTTP client in subtitle signature inspection and a shared TLS connector in the NNTP client.
- Pre-compiled hot-path regexes with `OnceLock<Regex>`.
- Added bounded caps and periodic idle eviction (with disk cleanup) for archives, NZB entries and segment cache, FTP entries, and relay tokens.
- Replaced blocking `std::fs` calls on async request/reaper paths with `tokio::fs`.
- Tuned HTTP client pools (`pool_max_idle_per_host(16)`, `tcp_nodelay(true)`) and an explicit `opt-level = 3` release profile.

### Production readiness & security
- Zero warnings under `cargo clippy --all-targets -- -D warnings` and formatted with `cargo fmt`.
- Removed `.unwrap()` calls on HTTP request paths.
- Added graceful `SIGTERM` / `SIGINT` shutdown that cleanly terminates all child `ffmpeg` processes and removes temp dirs.
- Added structured `RUST_LOG` level filtering (`error|warn|info|debug|trace`) with automatic URL redaction so secrets, stream URLs, and API keys are never written to logs.
- Added `DefaultBodyLimit` and a concurrent transcode cap (`STREMIO_RS_MAX_TRANSCODES`).
- Added opt-in `/proxy` security policy (`STREMIO_RS_PROXY_POLICY=open|block-private|allowlist` and `STREMIO_RS_PROXY_ALLOWLIST`; default `open` for backwards compatibility).
- Hardened the example systemd unit (`NoNewPrivileges`, `ProtectSystem=strict`, `PrivateTmp`, `ProtectHome`, `RestrictSUIDSGID`, `KillMode=mixed`, `TimeoutStopSec=15`).
- Added a GitHub Actions CI workflow (`fmt`, `clippy`, `test`, static `musl` build).

## [0.1.0] - 2026-12-29
- Initial Rust implementation of the streaming server v4.23.0 protocol (`4.23.0-rs`) with a Roku HLS route, instant VOD seek, `librqbit` torrents with next-episode prefetch, archives, FTP, NZB, casting, subtitles and embedded-subtitle timing signatures, and compatibility fixes for the Android and Android TV apps.
