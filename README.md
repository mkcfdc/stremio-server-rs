# stremio-server-rs

[![CI](https://github.com/mkcfdc/stremio-server-rs/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/mkcfdc/stremio-server-rs/actions/workflows/ci.yml)
[![Docker images](https://github.com/mkcfdc/stremio-server-rs/actions/workflows/docker.yml/badge.svg?branch=main)](https://github.com/mkcfdc/stremio-server-rs/actions/workflows/docker.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)

An unofficial, independent Rust implementation of the Stremio streaming server protocol. One binary, `stremio-rs`, speaks the HTTP API of the official Stremio streaming server v4.23.0, so the Stremio apps (Android, Android TV, desktop and web) can use it as their streaming server. It also serves a Roku-friendly MPEG-TS HLS route, `/roku.m3u8`.

> **Disclaimer:** This project is unofficial and independent. It is **not affiliated with, endorsed by, or sponsored by Stremio**. "Stremio" is a trademark of its respective owners and is used here only to describe compatibility. No Stremio code or assets are included in this repository.

The server reports `serverVersion` as `4.23.0-rs` in `GET /settings` so clients can tell it apart from the official build.

## Features

- **Disc-image streaming (Blu-ray & DVD)** — pure-Rust ISO 9660, UDF 1.02–2.60 (incl. Metadata Partitions), raw 2352-byte BIN/CUE, and bare `BDMV`/`VIDEO_TS` folder reader. Picks the longest MPLS playlist or DVD title, joins multi-clip/multi-cell extents into an internal HTTP Range stream (`/disc/open`, `/disc/:key/:name`), and feeds the existing HLS pipeline over local files, HTTP Range, NZB, torrent, or stored multi-volume RAR sets. Returns HTTP `422` (`X-Disc-Error`) for AACS/CSS-encrypted discs or ISOs inside compressed archives.
- **Drop-in protocol compatibility** with streaming server v4.23.0: settings, heartbeat, stats, torrents, HLS conversion, subtitles, archives, FTP, Usenet (NZB), casting and the HTTP proxy. See [API-MAP.md](API-MAP.md).
- **Native BitTorrent streaming** with a streaming-tuned [`librqbit`](https://github.com/mkcfdc/rqbit) fork: only the file being played is selected and downloaded inside an active playback lookahead window (`stream_only`), the last piece of video files is prefetched once at start for MP4 `moov`/MKV `Cues` headers, idle torrents pause automatically, DHT state persists in the cache volume, and the next video file is prefetched once actual playback passes 85%.
- **HLS conversion** (`/hlsv2/*`): full-length VOD playlists with 2 s segments. Requesting a segment that is not encoded yet (a far seek) restarts ffmpeg at that point, so forward and backward seeks are fast.
- **Roku route** (`/roku.m3u8`): a single muxed MPEG-TS HLS stream with a VOD playlist and the same instant seeking, for Roku clients that do not handle the separate audio and video renditions of `/hlsv2`.
- **Hardware encoding** with VAAPI (AMD/Intel on Linux) and optional AMF (Windows, untested), with automatic fallback to libx264 if the hardware encoder fails or stalls.
- **Subtitles and audio tracks**: fetch and convert SRT/VTT, extract embedded text subtitles as WebVTT, shift subtitle timing, select an audio track, OpenSubtitles hash, embedded ASS and font extraction, and embedded-subtitle timing signatures for MKV and MP4.
- **Device-aware playback**: optionally strip Dolby Vision metadata (`stripDoVi=1`), and copy compatible video while converting only unsupported audio.
- **Scrubbing thumbnails**: lazy background generation of Roku BIF thumbnail files, paused while the server is busy with live playback.
- **Archives, FTP and Usenet**: stream files from ZIP, TAR, TGZ, RAR and 7z archives, from FTP servers, and from NZB files over NNTP/NNTPS with multiple providers and failover. The companion add-on [usenetstreamer-rs](https://github.com/mkcfdc/usenetstreamer-rs) searches Usenet indexers and streams NZB releases through this server.
- **Casting**: Roku, Chromecast and DLNA devices listed in `CAST_DEVICES`, which works on normal Docker bridge networks; optional multicast discovery; and `/roku/send` to open a title page on the Roku.
- **Small footprint**: a few MB of resident memory when idle (see [Benchmarks](#benchmarks)).
- **Docker images**: a small CPU-only image and a GPU (VAAPI) image, usable as a replacement for the official `stremio/server` container.
- **Monitoring**: `/status` JSON and `/metrics` Prometheus endpoints for Home Assistant and other monitoring tools.
- **Privacy-conscious logs**: structured logs with URLs redacted, so stream URLs and API keys are not written to logs.

## Docker

Two image variants are built from one [Dockerfile](Dockerfile):

| Image tag | Contents |
|---|---|
| `:latest`, `:mini`, `:0.3.0` | CPU only (libx264). No VA drivers, Mesa or LLVM. About 87 MB. |
| `:gpu`, `:0.3.0-gpu` | The same image plus VAAPI drivers: Mesa gallium for AMD and Intel iHD (Gen8+). Startup auto-detects the GPU and falls back to libx264. About 372 MB. |

Both ship only `stremio-rs` and use the same minimal ffmpeg/ffprobe built from source (common video, audio and subtitle decoders including AV1 via dav1d, DTS and TrueHD; libx264, AAC and h264_vaapi encoders; HLS, MPEG-TS, MP4 and Matroska muxers; HTTPS), the official static 7-Zip (including RAR extraction), and yt-dlp run by a slimmed python3. The Intel i965 driver is not included; iHD covers Gen8 and newer.

Both images are published for Linux amd64 and arm64 in the [GitHub Container Registry](https://github.com/mkcfdc/stremio-server-rs/pkgs/container/stremio-server-rs). Every push to `main` and every version tag builds, smoke-tests and publishes both images.

### Quick start

Pull the published images:

```bash
docker pull ghcr.io/mkcfdc/stremio-server-rs:latest
docker pull ghcr.io/mkcfdc/stremio-server-rs:gpu
```

Run the CPU image with a published port:

```bash
docker run -d --name stremio-rs --restart unless-stopped \
  -p 11470:11470 \
  -p 12470:12470 \
  -v stremio-data:/root/.stremio-server \
  ghcr.io/mkcfdc/stremio-server-rs:latest

curl http://localhost:11470/health
```

Run the GPU image with the GPU passed through:

```bash
docker run -d --name stremio-rs --restart unless-stopped \
  -p 11470:11470 \
  -p 12470:12470 \
  --device /dev/dri:/dev/dri \
  -v stremio-data:/root/.stremio-server \
  ghcr.io/mkcfdc/stremio-server-rs:gpu
```

To build the images yourself instead:

```bash
git clone https://github.com/mkcfdc/stremio-server-rs.git
cd stremio-server-rs
docker build --target cpu -t ghcr.io/mkcfdc/stremio-server-rs:latest .
docker build --target gpu -t ghcr.io/mkcfdc/stremio-server-rs:gpu .
```

Set the streaming server URL in Stremio to `http://<host>:11470`, for example `http://192.168.1.10:11470`. To use casting on a normal bridge network, set `CAST_DEVICES` (see [Casting and send to Roku](#casting-and-send-to-roku)).

The container initializes its data directory at startup and then drops privileges, running the server as UID/GID 10001. You can also pass `--user 10001:10001`, but then the data volume must already be writable by that user. The server has no authentication; only expose it on a trusted LAN or through a VPN or authenticating reverse proxy.

### Compose

[docker-compose.yml](docker-compose.yml) builds the CPU image and uses host networking. Host networking is only needed for optional multicast discovery (`CASTING_MULTICAST=1`); with `CAST_DEVICES`, Compose can use a bridge network and publish ports 11470 and 12470 instead.

```bash
docker compose up -d --build
docker compose ps
docker compose logs -f stremio
```

For GPU encoding, uncomment the `gpu` build target (or set `STREMIO_RS_IMAGE` to the gpu tag) and the `devices` section.

### GPU (VAAPI)

Only the `:gpu` image includes VA drivers (Mesa gallium for AMD, Intel iHD for Gen8+). The CPU image always uses libx264. With the GPU image, at startup the entrypoint checks for `/dev/dri/renderD*` and tries a one-frame H.264 VAAPI encode. If that succeeds, it uses `h264_vaapi`; otherwise it uses `libx264`. If the hardware encoder later fails at runtime, jobs fall back to libx264 (see [Encoders](#encoders)). The container log shows which encoder was selected.

The default entrypoint gives the unprivileged service user access to the GPU device groups. If you run with a custom user or a read-only filesystem, add the host's render group yourself. Find its numeric ID with `stat -c %g /dev/dri/renderD128`, then use `--group-add <GID>` or uncomment `group_add` in Compose.

Set `STREMIO_RS_ENCODER=libx264` or `STREMIO_RS_ENCODER=h264_vaapi` to override automatic detection. Use `STREMIO_RS_VAAPI_DEVICE` to select a specific device.

### Docker environment variables

All variables in [Environment variables](#environment-variables) work in Docker. These defaults differ or apply only to the container:

| Variable | Docker default | Description |
|---|---|---|
| `STREMIO_RS_PORT` | `11470` | HTTP port |
| `STREMIO_RS_BIND` | `0.0.0.0` | Bind address |
| `STREMIO_RS_UPSTREAM` | `none` | Standalone mode |
| `STREMIO_RS_CACHE` | `/root/.stremio-server/stremio-rs` | Exact directory for Rust settings and cache. If set, the server uses this path directly and clears stale subdirectories there on startup. |
| `STREMIO_RS_FFMPEG` / `STREMIO_RS_FFPROBE` | `ffmpeg` / `ffprobe` | Media tool paths |
| `STREMIO_RS_ENCODER` | Automatic | Video encoder; automatically selects VAAPI if a test encode succeeds, otherwise libx264 |
| `STREMIO_RS_VAAPI_DEVICE` | `/dev/dri/renderD128` | VAAPI render node |
| `STREMIO_RS_MAX_TRANSCODES` | `4` | Maximum concurrent conversions |
| `STREMIO_RS_PROXY_POLICY` | `open` | Proxy restriction: `open`, `block-private`, or `allowlist` |
| `STREMIO_RS_PROXY_ALLOWLIST` | *(empty)* | Comma-separated hostnames for `allowlist` |
| `RUST_LOG` | `info` | Log level |
| `APP_PATH` | `/root/.stremio-server` | Official image variable. Rust stores its data in `APP_PATH/stremio-rs`; mount a volume at `APP_PATH` if you change it. |
| `SETTINGS_PATH` | `APP_PATH` | Official image variable for the directory containing `server-settings.json`, read during initial migration |
| `FFMPEG_BIN` / `FFPROBE_BIN` | *(empty)* | Official aliases for the FFmpeg and FFprobe paths |
| `PORT` | *(empty)* | Official alias for `STREMIO_RS_PORT` |
| `CASTING_DISABLED` | `0` | Set to `1` to disable casting discovery for fixed devices and multicast. Multicast discovery additionally requires `CASTING_MULTICAST=1`. |
| `NO_CORS` | *(empty)* | Accepted for compatibility. The Rust server already allows cross-origin requests. |

Non-empty `STREMIO_RS_*` variables override the corresponding official aliases.

### Migrating from stremio/server

1. Stop and remove the old container, keeping its volume. Back up the volume first if desired.
2. Start the new container with the same ports and the same volume. For Compose, replace `stremio/server` with the `stremio-server-rs` image.

```bash
docker stop stremio-server
docker rm stremio-server

docker run -d --name stremio-server --restart unless-stopped \
  --network host \
  -v <existing-volume-or-host-path>:/root/.stremio-server \
  stremio-server-rs:latest
```

On first start, the container copies settings from the official `server-settings.json` into `stremio-rs/settings.json`. The original official files, downloads, and cache stay in place, so you can switch back to the old image. Settings changes made after migration are stored only in the Rust copy. Torrent data is downloaded again as needed.

If the old container mounted the host's FFmpeg binaries (for example `-v /bin/ffmpeg:/bin/ffmpeg:ro`), remove those mounts and any `FFMPEG_BIN`/`FFPROBE_BIN` values that refer to them; host binaries may not run on Alpine, and the image includes its own. The official image disables casting by default, so also check existing `CASTING_DISABLED` settings. The HTTPS listener on 12470 is provided as well (see [HTTPS](#https)).

### Publishing images

[`.github/workflows/docker.yml`](.github/workflows/docker.yml) builds, smoke-tests and pushes both the CPU and GPU images to GHCR on native runners for each architecture. Pull requests build and test both images without pushing them. The image includes 7-Zip's RAR decompression code under the license in `/usr/share/licenses/7zip/7-Zip-License.txt`. That code must not be used to develop a RAR (WinRAR) compatible archiver.

## Building from source

Requirements: Rust (1.85 or newer), and at runtime `ffmpeg` and `ffprobe` on `PATH` (plus `7z`/`7zz` for RAR and 7z archives and `yt-dlp` for `/yt`).

```bash
cargo build --release --locked
./target/release/stremio-rs
curl http://localhost:11470/health
```

Static Linux binary (musl):

```bash
rustup target add x86_64-unknown-linux-musl
RUSTFLAGS="-C target-feature=+crt-static" cargo build --release --locked --target x86_64-unknown-linux-musl
```

The lockfile pins some crates so the project also builds with Rust 1.85.

### systemd

[deploy/stremio-rs.service](deploy/stremio-rs.service) is a hardened example unit. [deploy/install-fedora.sh](deploy/install-fedora.sh) builds or installs the binary, creates a service user and installs that unit on Fedora.

## Environment variables

| Variable | Default | Description |
|---|---|---|
| `STREMIO_RS_BIND` | `0.0.0.0` | Bind address |
| `STREMIO_RS_PORT` | `11470` | HTTP listen port |
| `STREMIO_RS_HTTPS` | `1` | Set `0` to disable the HTTPS listener on port 12470. `NO_HTTPS_SERVER=1` also disables it, as with the official server |
| `STREMIO_RS_HTTPS_PORT` | `12470` | HTTPS listen port |
| `STREMIO_RS_TLS_CERT` | *(empty)* | PEM certificate chain to serve instead of the Stremio-issued certificate (for example a Tailscale or personal-domain certificate). Must be set together with `STREMIO_RS_TLS_KEY` |
| `STREMIO_RS_TLS_KEY` | *(empty)* | PEM private key for `STREMIO_RS_TLS_CERT` |
| `STREMIO_RS_HTTPS_CERT_ENDPOINT` | `https://api.strem.io/api/certificateGet` | Certificate API used by `/get-https` |
| `STREMIO_RS_UPSTREAM` | `none` | Optional upstream fallback URL for unhandled routes (`none` / empty = standalone) |
| `STREMIO_RS_CACHE` | `/var/lib/stremio-rs` | Cache & settings directory |
| `STREMIO_RS_FFMPEG` | `ffmpeg` | Path to `ffmpeg` binary |
| `STREMIO_RS_FFPROBE` | `ffprobe` | Path to `ffprobe` binary |
| `STREMIO_RS_ENCODER` | `libx264` | Video encoder (`libx264`, `h264_vaapi`, `h264_amf`, or `auto`) |
| `STREMIO_RS_HWDECODE` | `auto` | Hardware decoding for hardware encoders (`auto` or `none`) |
| `STREMIO_RS_PRESET` | `ultrafast` | libx264 preset |
| `STREMIO_RS_CRF` | `23` | libx264 CRF |
| `STREMIO_RS_VAAPI_DEVICE` | `/dev/dri/renderD128` | VAAPI render node |
| `STREMIO_RS_MAX_WIDTH` | `1280` | Max transcode width (clamped `320..=3840`) |
| `STREMIO_RS_IDLE_SEC` | `180` | Idle HLS job timeout in seconds (clamped `15..=86400`) |
| `STREMIO_RS_MAX_TRANSCODES` | `4` | Max concurrent HLS transcodes (clamped `1..=16`, returns 503 when full) |
| `STREMIO_RS_MAX_BODY_BYTES` | `2097152` | Max HTTP request body size in bytes (clamped `64 KiB..=32 MiB`) |
| `STREMIO_RS_NZB_MAX_BYTES` | `67108864` | Max request body size in bytes for NZB create and stream routes only (default 64 MiB). Other routes use `STREMIO_RS_MAX_BODY_BYTES`. Empty, invalid, or zero values use the default. |
| `STREMIO_RS_SEGMENT_CACHE_MAX` | `5G` | Max disk space for converted segments in the cache directory's `.segcache` folder; bytes or K/M/G suffix, `0` disables |
| `STREMIO_RS_SEGMENT_CACHE_TTL` | `24h` | Time since last use before a cached segment expires; seconds or s/m/h/d suffix, `0` means no expiry |
| `STREMIO_RS_BIF_CACHE_MAX` | `512M` | Max disk space for cached BIF scrub thumbnails; `0` disables thumbnail generation |
| `STREMIO_RS_BIF_INTERVAL_SECS` | `30` | Seconds between scrub thumbnails (clamped to `10..=30`) |
| `STREMIO_RS_NNTP_HOST` | unset | Server-side NNTP provider host used when an NZB stream omits `servers` (private mode) |
| `STREMIO_RS_NNTP_PORT` | `563` / `119` | Server-side NNTP port (`563` for TLS, `119` for plain) |
| `STREMIO_RS_NNTP_TLS` | `1` | Enable TLS (NNTPS) for the server-side NNTP provider (`0` disables) |
| `STREMIO_RS_NNTP_USER`, `STREMIO_RS_NNTP_PASS` | unset | Server-side NNTP credentials (never returned in API responses or logs) |
| `STREMIO_RS_NNTP_CONNECTIONS` | `8` | Max pooled NNTP connections per server (clamped `1..=32`) |
| `STREMIO_RS_NNTP_SERVERS_FILE` | `<cache>/nntp_servers.json` | Optional mode-0600 JSON file listing one or more NNTP servers |
| `STREMIO_RS_NZB_MEM_CACHE_MB` | `64` | Bounded L1 in-memory LRU cache for decoded NZB segments (`0` disables) |
| `STREMIO_RS_NZB_DISK_CACHE_MB` | `512` | Bounded L2 disk LRU cache under `<cache>/nzb_segments` (`0` disables); preserved across restarts; rebuilt and pruned on startup |
| `STREMIO_RS_NZB_CHECK_SAMPLES` | `20` | Default number of segments sampled by `/nzb/check` (1–100) |
| `STREMIO_RS_NZB_PREWARM` | `true` | Enable `/nzb/prewarm`; set to `false` to disable |
| `STREMIO_RS_NZB_PREWARM_MB` | `4` | Amount fetched by prewarming, in MiB (maximum 16; `0` disables) |
| `STREMIO_RS_NZB_READAHEAD` | `16` | NZB segments prefetched ahead of the current read position per stream response (`0` disables; max `256`). Prefetch is clamped to bounded HTTP ranges and uses cooperative cancellation with bounded drain on seek/close so connections return to the pool |
| `STREMIO_RS_NZB_READAHEAD_MB` | `24` | Estimated encoded size limit of one read-ahead window, capped at the L1 memory cache size |
| `STREMIO_RS_METRICS` | `1` | Set `0` to disable the `/status` and `/metrics` monitoring endpoints |
| `STREMIO_RS_TORRENTS` | `1` | Set `0` to disable the `librqbit` torrent engine |
| `STREMIO_RS_TORRENT_IDLE_SEC` | `300` | Seconds of inactivity before an idle torrent is automatically paused (`0` disables; automatically unpaused on the next stream request) |
| `STREMIO_RS_TORRENT_DL_LIMIT` | unset | Optional BitTorrent download rate limit in bytes/sec |
| `STREMIO_RS_TORRENT_UL_LIMIT` | unset | Optional BitTorrent upload rate limit in bytes/sec |
| `CAST_DEVICES` | *(empty)* | Fixed cast devices probed by unicast, separated by commas or semicolons. See [Casting and send to Roku](#casting-and-send-to-roku) for the format |
| `CASTING_MULTICAST` | `0` | Set to exactly `1` to also discover Chromecast devices over mDNS and DLNA devices over SSDP. In Docker this requires host networking |
| `CAST_PUBLIC_BASE` | *(empty)* | Base URL that cast devices use to reach this server, for example `http://192.168.1.10:11470`. When empty, derived from the request |
| `CASTING_DISABLED` | `0` | Set `1` to disable casting discovery for fixed devices and multicast |
| `STREMIO_RS_PROXY_POLICY` | `open` | Opt-in `/proxy` restriction: `open`, `block-private`, or `allowlist` |
| `STREMIO_RS_PROXY_ALLOWLIST` | *(empty)* | Comma-separated allowed hostnames/suffixes when policy is `allowlist` |
| `RUST_LOG` | `info` | Structured log level (`error`, `warn`, `info`, `debug`, `trace`); URLs are redacted |

### Legacy `ROKU_RS_*` variables

These are used when the matching `STREMIO_RS_*` variable is unset: `ROKU_RS_ENCODER`, `ROKU_RS_CACHE`, `ROKU_RS_FFMPEG`, `ROKU_RS_FFPROBE`, `ROKU_RS_VAAPI_DEVICE`, `ROKU_RS_HWDECODE`, `ROKU_RS_PRESET`, `ROKU_RS_CRF`, `ROKU_RS_MAX_WIDTH`, `ROKU_RS_IDLE_SEC`, `ROKU_RS_MAX_TRANSCODES`. `ROKU_RS_PORT` and `ROKU_RS_BIND` are ignored.

## HTTPS

The server also listens for HTTPS on port 12470, like the official streaming server. It serves the same routes as HTTP. Browsers only allow `https://web.stremio.com` to talk to an HTTPS streaming server, so this listener is what lets the web app use a local server.

### Finding your HTTPS address

The official Stremio apps find the HTTPS address automatically through `/get-https`. To read it yourself, run `curl http://localhost:11470/status` and look at `https.url`, or check the server log for `HTTPS: server address ...`. The same address appears as the `url` label of `stremio_rs_https_info` on `/metrics`. Until the first Stremio certificate has been requested, `https.url` is `null`; open a Stremio app, or call `/get-https?ipAddress=<server IP>` once.

### Stremio certificate (`/get-https`)

`GET /get-https?authKey=<key>&ipAddress=<ipv4>` works as in the official server:

1. The server asks `https://api.strem.io/api/certificateGet` for a certificate, sending the `ipAddress` and, if given, the `authKey`. The `authKey` is only forwarded to that API; it is never logged or saved.
2. The API returns a certificate for `*.<id>.stremio.rocks`. The server answers `{"ipAddress": "...", "domain": "<ip-with-dashes>.<id>.stremio.rocks", "port": 12470}`. That domain resolves to the given IP, so `https://<domain>:12470` reaches this server with a certificate the browser trusts.
3. The certificate and key are cached in `httpsCert.json` in the cache directory (readable only by the service user) and loaded again at startup. A certificate left by the official server in the parent of the cache directory is also picked up.
4. While running, the server renews the cached certificate automatically, starting 14 days before it expires. If renewal fails it retries hourly and keeps serving the current certificate while it is still valid.

If no certificate can be obtained, `/get-https` returns HTTP 500 with `Cannot get valid certificate`, as the official server does. Until a certificate is available, connections to the HTTPS port fail the TLS handshake. If the HTTPS listener is disabled, `port` in the reply is `0`.

Stremio apps call `/get-https` when remote HTTPS connections are enabled in the streaming server settings. You can also call it yourself, for example `curl 'http://<host>:11470/get-https?ipAddress=192.168.1.10'`.

### Your own certificate

Set `STREMIO_RS_TLS_CERT` and `STREMIO_RS_TLS_KEY` to serve your own certificate, for example one issued by Tailscale (`tailscale cert <machine>.<tailnet>.ts.net`) or for your own domain. With a user certificate, `/get-https` does not contact the Stremio API and returns the certificate's DNS name as `domain`. Point the client at `https://<that name>:12470`; the name must resolve to the server and the certificate must be trusted by the client.

### Docker

The images expose 12470. With host networking it is available directly. With published ports add `-p 12470:12470`. The cached certificate lives in the data volume.

## Remote files (FTP, FTPS, SFTP, SMB, NFS)

The existing Stremio FTP routes (`/ftp/create`, `/ftp/create/:key`, `/ftp/:fileName`, `/ftp/stream/:key/:fileName`, and `lz` Ftp sources with `ftp://` URLs) work unchanged. In addition, the server can stream read-only files from named remote sources over plain FTP, explicit FTPS, SFTP, SMB2/SMB3 and NFS (v3 or v4.1) through one route:

```text
GET|HEAD /fs/<source>/<path>
```

`<source>` is a name from the sources file, and `<path>` is the file path relative to that source's root (percent-encode spaces and special characters). Full HTTP `Range` requests are supported (`206`, `416`, `HEAD`). The URL can be used anywhere the server accepts an HTTP media URL, for example as the `mediaURL` of `/hlsv2` or `/roku.m3u8`, or directly by a player. HLS conversion reads it over loopback, so the bundled ffmpeg needs no FTP/SMB/NFS support of its own.

Configure sources in a private JSON file and point the server at it:

| Variable | Default | Description |
|---|---|---|
| `STREMIO_RS_FS_SOURCES_FILE` | unset | Path to the JSON file of named remote sources. When unset, `/fs/...` returns 404 for every source |
| `STREMIO_RS_FS_CACHE_MB` | `64` | Size of the in-memory block cache shared by all remote sources (`0` disables it) |

Example `fs-sources.json`:

```json
{
  "sources": {
    "nas-ftp":  { "type": "ftp",  "host": "192.168.1.20", "username": "media", "password_file": "/run/secrets/nas_pw" },
    "nas-ftps": { "type": "ftps", "host": "192.168.1.20", "username": "media", "password_file": "/run/secrets/nas_pw" },
    "nas-sftp": { "type": "sftp", "host": "192.168.1.20", "username": "media",
                  "private_key_file": "/run/secrets/nas_sftp_key",
                  "host_key": "SHA256:xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
                  "root": "/volume1/media" },
    "nas-smb":  { "type": "smb",  "host": "192.168.1.20", "share": "media", "username": "media", "password_file": "/run/secrets/nas_pw" },
    "nas-nfs":  { "type": "nfs",  "host": "192.168.1.20", "export": "/volume1/media", "version": "4.1", "uid": 1000, "gid": 1000 },
    "old-nfs":  { "type": "nfs",  "host": "192.168.1.21", "export": "/export/media", "version": "3", "mountport": 20048 }
  }
}
```

With this file, `http://<server>:11470/fs/nas-smb/Movies/Example.mkv` streams `Movies/Example.mkv` from the SMB share.

Common fields: `type` (`ftp`, `ftps`, `sftp`, `smb`, `nfs`), `host`, `port` (defaults 21, 22, 445, 2049), `root` (optional subdirectory), `username`, `password` or `password_file`, and `max_connections` (pooled sessions, 1–16; default 4 for FTP/FTPS, 2 otherwise). SFTP also accepts `private_key`/`private_key_file`, `private_key_passphrase`/`private_key_passphrase_file`, and `host_key` (`SHA256:...` fingerprint, as printed by `ssh-keygen -lf`). SMB requires `share`. NFS requires `export` and accepts `version` (`3`, `4` or `4.1`, default `4.1`), `uid`/`gid` (default 1000), `noresvport` (default `true`) and `mountport` (NFSv3 mount daemon port, for servers whose portmapper is unreachable). FTPS accepts `tls_insecure: true` to allow self-signed certificates.

In Docker, mount the sources file and any secret files read-only, for example `-v /srv/stremio-fs:/etc/stremio-fs:ro -e STREMIO_RS_FS_SOURCES_FILE=/etc/stremio-fs/fs-sources.json`.

Each protocol is a Cargo feature (`fs-ftp`, `fs-sftp`, `fs-smb`, `fs-nfs`), all enabled by default. FTP/FTPS support is always compiled in because the legacy `/ftp/*` routes use it, so `fs-ftp` is kept only as a compatibility flag. A source whose protocol was compiled out returns HTTP 501.

Security notes:

- `/fs/...` has no authentication of its own. Anyone who can reach the server's HTTP port can read any file under a configured source, so keep the server on a trusted LAN, as with the rest of the API.
- Prefer `password_file`, `private_key_file` and `private_key_passphrase_file` over inline secrets, and keep the sources file readable only by the server user. Secrets are never written to logs.
- Set `host_key` for SFTP sources. Without it the server accepts any host key.
- Plain FTP, SMB and NFS send data and credentials unencrypted, and NFS AUTH_SYS trusts the client-supplied `uid`/`gid`. Use them only on a trusted network; prefer SFTP or FTPS across untrusted links.
- Paths are read-only. `..`, encoded slashes, control characters and symlinks that resolve outside the source root are rejected.

## Monitoring and Home Assistant

- `GET /status`: compact JSON, suitable for Home Assistant's RESTful sensor (includes per-provider NNTP counters under `nzb.providers`).
- `POST /nzb/check`: probes 20 evenly spaced segments, including the first and last, of the main video or RAR set, using up to 10 pooled connections (at most half of the provider's pool), via pipelined NNTP `STAT`. The request's `sample` field overrides the default (1–100). It stops at the first article confirmed missing on every configured provider.
- `POST /nzb/prewarm` with `{"nzb": "..."}`: fetches the opening segments into the shared disk segment cache. Optional `bytes` changes the amount (maximum 16 MiB). Cached segments are reused; prewarming stops or is skipped during playback and for 5 seconds after an NZB playback request.
- `GET /metrics`: the same data in Prometheus text format; every metric starts with `stremio_rs_`.

Both endpoints are enabled by default on HTTP and HTTPS. Set `STREMIO_RS_METRICS=0` to disable them; they then return 404. They have no authentication, like the rest of the server, so keep the server on a trusted network. They return aggregate numbers, booleans and fixed labels, plus this server's own HTTPS address. They do not include stream or add-on URLs, info hashes, titles or file paths. Collection reads in-memory state and, on Linux, the process's own `/proc` files, without waiting for busy components.

| JSON field | Prometheus metric | Meaning |
|---|---|---|
| `healthy` | `stremio_rs_up` | `false` if the enabled HTTPS listener failed to start or its certificate expired, or if process statistics cannot be read on Linux |
| `version` | `stremio_rs_info{version}` | Server protocol version |
| `uptimeSeconds` | `stremio_rs_uptime_seconds` | Seconds since start |
| `streams.active`, `.direct` | `stremio_rs_streams_active{kind="direct"\|"hls"}` | Active direct streams plus active HLS sessions; `.direct` counts open torrent, proxy, archive, FTP, Usenet and casting streams |
| `streams.total`, `.bytesSent`, `.sendSpeed` | `stremio_rs_streams_started_total`, `stremio_rs_stream_bytes_sent_total`, `stremio_rs_stream_send_bytes_per_second` | Direct streams started, bytes sent and recent send rate |
| `streams.nzb`, `nzb.active` | `stremio_rs_nzb_streams_active` | Active Usenet/NZB streams; a subset of streams.direct and streams.active |
| `nzb.activeSessions` | `stremio_rs_nzb_sessions_active` | Distinct NZB sessions with an active stream |
| `nzb.storedSessions` | `stremio_rs_nzb_sessions_stored` | NZB sessions retained in memory |
| `nzb.total`, `.bytesSent`, `.sendSpeed`, `.streamErrors` | `stremio_rs_nzb_streams_started_total`, `stremio_rs_nzb_stream_bytes_sent_total`, `stremio_rs_nzb_stream_send_bytes_per_second`, `stremio_rs_nzb_stream_errors_total` | NZB portion of the corresponding stream counters |
| `nzb.connectionsInUse`, `.connectionsPooled` | `stremio_rs_nntp_connections_in_use`, `stremio_rs_nntp_connections_pooled` | NNTP connections fetching articles, and idle connections held in the pool |
| `nzb.connectionsOpened`, `.connectionErrors` | `stremio_rs_nntp_connections_opened_total`, `stremio_rs_nntp_connection_errors_total` | Successful and failed NNTP connection attempts, including TLS and authentication |
| `nzb.bytesFetched`, `.articlesFetched` | `stremio_rs_nntp_bytes_fetched_total`, `stremio_rs_nntp_articles_fetched_total` | Encoded article body bytes and complete article bodies received from NNTP providers; cached segments are not counted again |
| `nzb.articleErrors`, `.missingArticles` | `stremio_rs_nntp_article_errors_total`, `stremio_rs_nntp_missing_articles_total` | Failed article requests, including missing articles, transfer errors and decoding errors; .missingArticles counts only NNTP 430 responses |
| `torrents.enabled`, `.active`, `.total`, `.errors` | `stremio_rs_torrents_enabled`, `stremio_rs_torrents_active`, `stremio_rs_torrents`, `stremio_rs_torrents_failed` | Torrent engine state and live, loaded and currently failed torrents |
| `torrents.downloadSpeed`, `.uploadSpeed`, `.peers` | `stremio_rs_torrent_download_bytes_per_second`, `stremio_rs_torrent_upload_bytes_per_second`, `stremio_rs_torrent_peers` | Combined torrent rates in bytes per second and connected peers |
| `conversions.active`, `.hlsv2`, `.roku`, `.running` | `stremio_rs_conversions_active{route="hlsv2"\|"roku"}`, `stremio_rs_conversions_running` | HLS sessions retained until stopped or idle, and sessions whose ffmpeg process is running |
| `encoder.current`, `.hardware`, `.hardwareFallback` | `stremio_rs_encoder_info{encoder}`, `stremio_rs_encoder_hardware`, `stremio_rs_encoder_hardware_fallback` | Encoder of the most recently used session (`copy` when video is remuxed), or the encoder for new sessions when idle; `hardwareFallback` stays true after a hardware encoder fails |
| `process.cpuPercent`, `.cpuSeconds`, `.rssBytes` | `stremio_rs_process_cpu_percent`, `stremio_rs_process_cpu_seconds_total`, `stremio_rs_process_resident_memory_bytes` | Server process only, excluding ffmpeg; 100% CPU is one full core. Rates are refreshed at most once per second when polled |
| `segmentCache.enabled`, `.entries`, `.bytes`, `.maxBytes`, `.hits`, `.misses`, `.hitRate` | `stremio_rs_segment_cache_enabled`, `stremio_rs_segment_cache_entries`, `stremio_rs_segment_cache_bytes`, `stremio_rs_segment_cache_max_bytes`, `stremio_rs_segment_cache_hits_total`, `stremio_rs_segment_cache_misses_total`, `stremio_rs_segment_cache_hit_ratio` | Same data as `/cache` and `segmentCache` in `/stats.json`; hit rate is from 0 to 1 |
| `https.url` | `stremio_rs_https_info{url}` | Full HTTPS address of this server; `null` in JSON, and no labeled metric, until the HTTPS listener has a certificate |
| `https.enabled`, `.state`, `.listening`, `.certExpiresAt`, `.certExpiresInSeconds` | `stremio_rs_https_enabled`, `stremio_rs_https_state{state}`, `stremio_rs_https_listening`, `stremio_rs_https_cert_expiry_timestamp_seconds`, `stremio_rs_https_cert_expires_in_seconds` | `state` is `disabled`, `starting`, `active`, `waiting_for_certificate`, `expired` or `error`. Expiry is Unix seconds; expiry values are 0 when unavailable |
| `errors.total`, `.http4xx`, `.http5xx`, `.stream`, `.conversion`, `.torrent`, `.https` | `stremio_rs_errors_total`, `stremio_rs_errors_by_type_total{type}` | Counters since start. `total` excludes HTTP 4xx responses. Categories can overlap, for example a torrent failure that also returns HTTP 502 |

Home Assistant configuration example:

```yaml
rest:
  - resource: http://stremio.local:11470/status
    scan_interval: 30
    sensor:
      - name: Stremio active streams
        value_template: "{{ value_json.streams.active }}"
      - name: Stremio torrent download
        value_template: "{{ value_json.torrents.downloadSpeed }}"
        unit_of_measurement: B/s
      - name: Stremio memory
        value_template: "{{ (value_json.process.rssBytes / 1048576) | round(1) }}"
        unit_of_measurement: MiB
    binary_sensor:
      - name: Stremio healthy
        value_template: "{{ 'ON' if value_json.healthy else 'OFF' }}"
```

## Encoders

- `libx264` (default, CPU)
- `h264_vaapi` for Linux AMD/Intel (VAAPI decode and scaling)
- `h264_amf` for Windows AMD (lower priority, untested)
- `auto` picks VAAPI on Linux when the VAAPI render node exists, AMF on Windows, otherwise libx264

Hardware fallback: if a hardware encoder fails to start or exits before producing a segment, or produces no segment within 10 seconds, the job is restarted with libx264 at the same position, and later jobs (and later seek restarts) use libx264 for the rest of the process lifetime. This applies to both `/hlsv2` and `/roku.m3u8`. Jobs that copy the video do not use the encoder and are not affected.

On Fedora, stock Mesa disables H.264/HEVC VA-API for some AMD GPUs; RPM Fusion's `mesa-va-drivers-freeworld` enables it.

## Playback, subtitles and audio tracks

Both `/hlsv2/:id/master.m3u8` and `/roku.m3u8` accept these options:

- `audioTrack=N` (or `audioStreamIndex=N`) selects a zero-based audio track. An out-of-range value falls back to the first audio track. Each selected track gets its own conversion job.
- `stripDoVi=1` copies Dolby Vision video and removes the Dolby Vision metadata. Profile 8.1 becomes HDR10, profile 7 becomes its HDR10 base layer, profile 8.4 becomes HLG and profile 8.2 becomes SDR. Profile 5 and other sources without a compatible base layer return HTTP 422.
- `videoCodecs` and `maxWidth` describe what the client can play; `allowHdr`, `allowDoVi`, `allow10bit` and `maxBitDepth` describe further capabilities. If the client supports the video, the server copies it and converts only unsupported audio, for example converting DTS to AAC for Roku.

When copying video, playlists list the segments the muxer actually produces with their real durations. A seek starts at the keyframe where the requested segment begins, and requests past the last segment return 404. `/hlsv2/probe` reports default, forced, commentary and hearing-impaired flags, and marks subtitle tracks as text or bitmap.

| Route | Purpose |
|---|---|
| `GET /subtitlesTracks?from=<media>` | List embedded subtitle tracks with language, title, flags and a WebVTT path. Returns `[]` without a media URL |
| `GET /embedded/N.vtt?from=<media>` | Extract embedded text subtitle track N (zero-based) as WebVTT. Missing and bitmap tracks return 404 |
| `GET /subtitles.vtt`, `GET /subtitles.srt` | Fetch external subtitles |
| `GET /opensubHash?videoUrl=<media>` | OpenSubtitles hash. Rejects origins that ignore range requests for files larger than 64 KiB |
| `GET /bif/check?mediaURL=<media>&trigger=1` | Report thumbnail status: `idle`, `queued`, `generating`, `ready` or `disabled`. Without `trigger=1` it only reports status |
| `GET /bif/<key>.bif` | Serve a Roku BIF file with HTTP Range support; 404 until ready |

`GET /subtitles/autosync.vtt?video=<media>&from=<subtitle>` returns an add-on subtitle shifted (and, for frame-rate differences, scaled) to match the embedded subtitle timing. `GET /subtitles/autosync.json` with the same parameters reports `applied`, `method` (`embedded`, `signature` or `audio`), `confidence`, `offsetMs` and `scale`. When confidence is below 0.5 the original subtitle is returned unchanged. Files without embedded subtitles use voice-activity alignment against the audio. `track=N` picks the embedded reference track and `offset=<ms>` adds a manual delay on top.

`/subtitles.vtt`, `/subtitles.srt` and `/embedded/N.vtt` accept `offset=<ms>`. Positive values delay subtitles and negative values show them earlier; the offset is limited to ±10 minutes.

Scrub thumbnails are 320 px wide and generated one job at a time, cached per release.

## Usenet and archives

Configure several providers in `<cache>/nntp_servers.json` (or the file named by `STREMIO_RS_NNTP_SERVERS_FILE`), using a mode-0600 file containing a JSON array or an object with a `servers` array. A provider set through `STREMIO_RS_NNTP_HOST` comes first, followed by the providers in the file. The server moves to another provider when an article is missing or a provider has a connection problem, and keeps track of which provider works for each release. `/status` includes per-provider counters.

- `/nzb/create` registers an NZB and returns a key for `/nzb/stream`.
- `POST /nzb/check` checks article availability across providers. For an archive it can also return an `archive` object classifying the archive and its contents.
- `POST /nzb/prewarm` stores the opening segments in the disk cache. Disable it with `STREMIO_RS_NZB_PREWARM=false`.

Stored (uncompressed) RAR4/RAR5, 7z and ZIP archives in NZB releases stream directly with HTTP Range requests, including multi-volume sets. Obfuscated volume names are recovered from yEnc headers and PAR2 data, and old-style RAR sets that roll over from `.r99` to `.s00` are supported. When no file is selected, the server picks the largest video that is not a sample. Compressed archives are downloaded and extracted in full before playback. Archives that are encrypted, incomplete or otherwise unreadable return HTTP 422 with an `x-archive-reason` header, such as `incomplete-rar-set`, `encrypted-archive`, `unsupported-archive` or `no-playable-file`.

## Casting and send to Roku

List devices in `CAST_DEVICES`. This works with the default Docker bridge network:

```bash
docker run -d --name stremio-rs -p 11470:11470 -v stremio-data:/root/.stremio-server \
  -e 'CAST_DEVICES=roku|Bedroom Roku|192.168.1.20:8060,chromecast|Living Room TV|192.168.1.21' \
  -e CAST_PUBLIC_BASE=http://192.168.1.10:11470 \
  ghcr.io/mkcfdc/stremio-server-rs:latest
```

Each entry is `kind|name|host[:port]` or `kind|host`, where the kind is `roku`, `chromecast` or `dlna`. Separate entries with commas or semicolons. Default ports are 8060 for Roku and 8009 for Chromecast.

Devices are listed by `GET /casting` while they answer a unicast probe, which repeats every 30 seconds. Multicast discovery is off unless `CASTING_MULTICAST=1`.

`POST /casting/:devID/player` starts and controls playback. Its `time` value is in **milliseconds**. Chromecast receives HLS: existing HLS streams are passed through, and other sources go through `/hlsv2`. Subtitles selected after playback starts are forwarded to the device. Failures are returned as `{"error": "..."}`.

`GET` or `POST /roku/send?contentId=<id>&mediaType=<type>` opens a title page in the sideloaded Roku channel, where the viewer chooses a stream:

```text
http://192.168.1.10:11470/roku/send?contentId=movie/tt0111161&mediaType=movie
http://192.168.1.10:11470/roku/send?contentId=series/tt0903747:1:2&mediaType=series
```

The parameters can also be sent as a JSON body. This requires a channel with deep-link support (build 22 or later).

## Roku notes

`/roku.m3u8` is served on the main port by the same job manager, encoder settings and concurrency limit as `/hlsv2`.

- `GET /roku.m3u8?url=<http(s) stream URL>` (`mediaURL=` is also accepted).
- `GET /s/<job>/<file>` serves playlist segments. Requesting a segment far ahead of (or behind) the encoder restarts ffmpeg at that point (`-ss`), so forward and backward seeks are fast.
- `GET /stop` stops all jobs and deletes their cache. It answers `stopped <n>`.

Behaviour:

- Probes the source with ffprobe. If the probe fails, or no segment is produced, the route returns 422.
- By default, copies video when it is H.264, 8-bit, and at most 1920 px wide. Otherwise transcodes to H.264, scaled to at most 1280 px wide. The options in [Playback, subtitles and audio tracks](#playback-subtitles-and-audio-tracks) adjust this for the client.
- Copies audio when it is AAC, AC3 or EAC3 with at most 6 channels (or as limited by the `audioCodecs` / `maxAudioChannels` query parameters). Otherwise converts to AAC.
- Output is MPEG-TS HLS with a full-length VOD playlist (`#EXT-X-PLAYLIST-TYPE:VOD`).
- Idle jobs are removed after 180 s. ffmpeg is killed on stop, idle cleanup and shutdown.
- ffmpeg and ffprobe read the source through a local relay, so stream URLs never appear on a command line.

A Roku channel points its conversions at `<server URL>/roku.m3u8`.

## Benchmarks

Rerun on 2027-01-01 with the current build on a 6-vCPU machine with AVX2 (3-run medians, CPU encoding). Full results, earlier comparisons and caveats are in [BENCHMARK.md](BENCHMARK.md).

| Test | Node (December 2026) | Previous Rust (v0.2.0) | Current Rust (2027-01-01) |
|---|---:|---:|---:|
| `hlsv2` first segment, 1080p HEVC | 7.7 s | 1.22 s | 0.95 s |
| `hlsv2` first segment, 4K HEVC + TrueHD | 13.9 s | 1.84 s | 1.64 s |
| Roku route first segment, 1080p | 20.5 s | 1.04 s | 0.84 s |
| Roku route first segment, 4K | 45.8 s | 2.04 s | 1.65 s |
| Server memory under 4K load | about 121–129 MB | 7.6–7.8 MB (initial comparison) | 9.3–9.4 MiB |
| Idle server memory | 90 MB | 7.0 MiB | 7.1 MiB |
| `/settings` median latency | 2.00 ms | 1.42 ms | 7.39 ms |
| `/settings` median latency, fixed build (back-to-back A/B, kept-alive) | — | 0.89 ms (December image) | 6.21 ms before fix → 0.93 ms fixed |

Single-stream playback startup and forward seeks improved. A back-to-back A/B on the same VM found that the `/settings` slowdown was real (a `hostname -I` subprocess on every request) and is fixed, and that sustained torrent throughput was limited by the torrent lookahead window and is improved by an adaptive window. The warm probe, `/stats.json`, concurrent conversion, memory and other torrent differences were measurement differences, run-to-run noise or public-swarm variance. See the benchmark document for details. Node was measured in December 2026 and was not rerun.

## Known limits

- Compressed NZB archives must be fully downloaded and extracted before playback; only stored archives stream immediately. Encrypted archives are rejected.
- Chromecast casting has not been retested end to end on a real Chromecast since the move to HLS.
- `h264_amf` is untested, and VAAPI encoding has not been tested on real hardware.
- Compatibility was checked against the Android apps' requests, but playback on a real Android device has not been retested.

## Module layout

```text
src/
├── stremio_rs.rs          # Entry point, router, graceful SIGTERM shutdown
├── config.rs              # Validated env config & opt-in /proxy security policy
├── util.rs                # Structured RUST_LOG logger with URL redaction, query/hash helpers
├── settings.rs            # /settings, /heartbeat, /stats.json, /network-info, /device-info, /health
├── monitor.rs             # /status JSON and /metrics Prometheus monitoring
├── bif.rs                 # Lazy Roku BIF scrub thumbnails
├── tls.rs                 # HTTPS listener on 12470, /get-https certificate flow, certificate cache and renewal
├── proxy.rs               # /src/:token relay, CORS, /proxy with ProxyPolicy enforcement
├── routes.rs              # Subtitles, /opensubHash, /local-addon, /hwaccel-profiler
├── torrent_routes.rs      # Torrent route dispatchers
├── extras.rs              # /tracks, /subtitles/*, /thumb.jpg, /yt/*
├── ftp.rs                 # Pure-Rust async FTP streaming with Range support
├── fs/                    # Named read-only remote sources: FTP/FTPS, SFTP, SMB, NFS (/fs/:source/*path)
├── lz.rs                  # lz-string compressed query decoder
├── samples.rs             # AV capability test samples
├── castv2.rs              # Chromecast CastV2 TLS + protobuf client
├── hls/                   # hlsv2 & Roku VOD HLS engine, probe cache, reaper, routes
├── torrent/               # librqbit engine, file-focus streaming, next-episode prefetch
├── archives/              # Streaming download + zip/tar/tgz/rar/7z extraction & Range streaming
├── nzb/                   # Pooled TLS NNTP client, yEnc, on-demand Range/read-ahead, bounded L1/L2 cache, stored RAR, 7z and ZIP archives
├── subtitles/             # Embedded subtitles, timing offsets and timing signatures
├── casting/               # Fixed cast devices, optional discovery, Roku/Chromecast/DLNA control
└── tests/                 # Server & compatibility test suites
```

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.
