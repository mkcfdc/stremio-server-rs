# Streaming server v4.23.0 protocol notes

Protocol notes describing the HTTP routes of the Stremio streaming server v4.23.0 and how `stremio-rs` handles them, based on observed client requests and responses and the open-source `Stremio/enginefs`, `Stremio/stremio-video`, `Stremio/stremio-web` and `Stremio/stremio-core` projects. This is an unofficial compatibility document; see the disclaimer in [README.md](README.md).

## Route coverage

| Route | Method | Purpose | Critical | `stremio-rs` Status |
|---|---|---|---|---|
| `/` | GET | Redirect to web UI shell (`app.strem.io/shell-v4.4/`) | no | **Native** (307) |
| `/favicon.ico` | GET | Favicon | no | **Native** (204) |
| `/heartbeat` | GET | Liveness (`{"success":true}`) | yes | **Native** |
| `/health` | GET | Health check | no | **Native** |
| `/status` | GET, HEAD | Aggregate server status and the server's HTTPS address as JSON for Home Assistant and other monitors; `stremio-rs` extension, disabled by `STREMIO_RS_METRICS=0` | no | **Native** |
| `/metrics` | GET, HEAD | The same aggregate data in Prometheus text format (`stremio_rs_*`); see [Monitoring and Home Assistant](README.md#monitoring-and-home-assistant) | no | **Native** |
| `/settings` | GET, POST | Server settings (`options`, `values`, `baseUrl`); persisted to `server-settings.json` & synced to torrent engine | yes | **Native** |
| `/stats.json` | GET | All torrent engine stats | yes | **Native** (`librqbit`) |
| `/network-info` | GET | LAN interfaces | no | **Native** |
| `/device-info` | GET | List of hardware acceleration availability entries | no | **Native** |
| `/get-https` | GET | HTTPS certificate endpoint | no | **Native**: obtains the Stremio certificate, returns `{ipAddress, domain, port}`; Node-compatible 500 when no cert |
| `/hwaccel-profiler` | GET | Hardware acceleration profiling (VAAPI check) | no | **Native** |
| `/create` | GET, POST | Create torrent from `from` (magnet/URL/hash) or `blob` (hex `.torrent`, base64 also accepted) | torrents | **Native** (`librqbit`) |
| `/{infoHash}/create` | GET, POST | Create/load torrent engine with `peerSearch` trackers & `onlyFiles` selection; `guessFileIdx` returns `guessedFileIdx` | yes | **Native** (`librqbit`) |
| `/{infoHash}/{fileIdx}`, `/{infoHash}/{fileIdx}/{name}` | GET, HEAD | Stream torrent file (video, audio, or embedded subtitle) with HTTP `Range` / `206` | yes | **Native** (`librqbit`) |
| `/{infoHash}/stats.json`, `/{infoHash}/{fileIdx}/stats.json` | GET | Per-torrent / per-file stats (including `subtitles` list) | yes | **Native** (`librqbit`) |
| `/{infoHash}/remove`, `/removeAll` | GET, POST | Remove torrent(s) & clean cache (+ LRU `cacheSize` enforcement) | no | **Native** (`librqbit`) |
| `/hlsv2/probe?mediaURL=`, `/probe?mediaURL=` | GET | `ffprobe` JSON (`format`, `streams`), track disposition flags, text or bitmap subtitle type and attachment filenames and MIME types | yes | **Native** |
| `/hlsv2/:id/master.m3u8` | GET | HLS master playlist (honours `audioCodecs`, `videoCodecs`, `maxAudioChannels`, `maxWidth`, `audioTrack`, `stripDoVi`) | yes | **Native** |
| `/hlsv2/:id/:track.m3u8`, `/hlsv2/:id/:dir/:file` | GET | HLS media playlists & MPEG-TS segments | yes | **Native** |
| `/hlsv2/:id/status.json`, `/hlsv2/status` | GET | Active conversion status | no | **Native** |
| `/hlsv2/:id/destroy` | GET | Stop conversion & kill `ffmpeg` | no | **Native** |
| `/hlsv2/:id/source/subtitle/:sub`, `/hlsv2/:id/source/attachment/:att`, `/hlsv2/:id/burn` | GET | Embedded ASS subtitle & font attachment extraction + burn ack | web subs | **Native** (`ffmpeg`) |
| `/roku.m3u8`, `/s/:id/:name`, `/stop` | GET | Roku-friendly MPEG-TS HLS (VOD playlist, instant seek). Served by `stremio-rs` on its main port; query parameters (`url` or `mediaURL`, plus `audioCodecs`, `videoCodecs`, `maxAudioChannels`, `maxWidth`, `audioTrack`, `stripDoVi`). `/stop` answers `stopped <n>`. | yes (Roku) | **Native** |
| `/subtitles.vtt`, `/subtitles.srt`, `/subtitlesTracks` | GET | Subtitle fetch, encoding detect (UTF-8/16/Win-1252), SRT→VTT; `offset=<ms>` shifts timing; `/subtitlesTracks?from=` lists embedded subtitle tracks | yes | **Native** |
| `/subtitleSignature` | GET | Embedded subtitle timing signature, container and frame rate (MKV, MP4) | no | **Native** |
| `/opensubHash` | GET | 64-bit OpenSubtitles hash via Range requests; rejects origins that ignore ranges | yes | **Native** |
| `/embedded-ass/`, `/embedded-ass/:track.ass`, `/embedded-ass/fonts`, `/embedded-ass/font/:font` | GET | Matroska embedded ASS & font metadata/extraction | web subs | **Native** (`ffmpeg`/`ffprobe`) |
| `/casting`, `/casting/` | GET | Cast device list JSON array: fixed `CAST_DEVICES`, plus Chromecast mDNS and DLNA SSDP discovery when `CASTING_MULTICAST=1` | no | **Native** |
| `/casting/:devID` | GET | Single cast device JSON (404 if unknown) | no | **Native** |
| `/casting/:devID/player` | GET, POST | Cast playback control (`source`, `paused`, `time` in milliseconds, `volume`, `stop`, `subtitles*`) + UPnP/DLNA SOAP `AVTransport`/`RenderingControl` | no | **Native** |
| `/casting/transcode`, `/casting/convert` | GET | Live MPEG-TS transcode for casting | no | **Native** (`ffmpeg`) |
| `/zip/create`, `/zip/create/:key`, `/zip/stream`, `/zip/stream/:key/:fileName` | GET, POST, HEAD | Stream file inside ZIP archive with HTTP `Range` / `206` | no | **Native** (pure Rust `zip`) |
| `/tar/create`, `/tar/create/:key`, `/tar/stream`, `/tar/stream/:key/:fileName` | GET, POST, HEAD | Stream file inside TAR archive with HTTP `Range` / `206` | no | **Native** (pure Rust `tar`) |
| `/tgz/create`, `/tgz/create/:key`, `/tgz/stream`, `/tgz/stream/:key/:fileName` | GET, POST, HEAD | Stream file inside GZIP-TAR archive with HTTP `Range` / `206` | no | **Native** (pure Rust `flate2`+`tar`) |
| `/rar/create`, `/rar/create/:key`, `/rar/stream`, `/rar/stream/:key/:fileName` | GET, POST, HEAD | Stream file inside RAR archive with HTTP `Range` / `206` | no | **Native** (`7z`/`unrar` subprocess) |
| `/7zip/create`, `/7zip/create/:key`, `/7zip/stream`, `/7zip/stream/:key/:fileName` | GET, POST, HEAD | Stream file inside 7z archive with HTTP `Range` / `206` | no | **Native** (`7z` subprocess) |
| `/ftp/create`, `/ftp/create/:key`, `/ftp/:fileName`, `/ftp/stream/:key/:fileName` | GET, POST, HEAD | Stream file over FTP (`PASV` + `REST`) with HTTP `Range` / `206` | no | **Native** (pure Rust async FTP) |
| `/yt/:id`, `/yt/:id.json` | GET | Resolve YouTube stream URL (301 redirect / JSON metadata) | no | **Native** (`yt-dlp` subprocess; returns 403 if `yt-dlp` not installed) |
| `/tracks/:url` | GET | Probe media tracks via `ffprobe` (JSON array; `[]` on error) | no | **Native** |
| `/samples/aac-6chan.wav`, `/samples/ac3-2chan.wav`, `/samples/hevc.mkv` | GET | Synthetic AV capability test samples generated with ffmpeg | no | **Native** |
| `/thumb.jpg`, `/{first}/{second}/thumb.jpg` | GET | Extract JPEG video thumbnail via `ffmpeg` | no | **Native** |
| `/{first}/{second}/hls.m3u8`, `master.m3u8`, `stream.m3u8` | GET | Legacy torrent/URL HLS playlists (307 redirect to `/hlsv2`) | older clients | **Native** |
| `/local-addon/manifest.json`, `catalog`, `meta`, `stream` | GET | Built-in local files Stremio add-on | no | **Native** |
| `/proxy`, `/proxy/:opts/*rest` | GET, HEAD | HTTP stream proxy with custom request and response headers & `Range` | some add-ons | **Native** |
| `/nzb/create`, `/nzb/create/:createKey`, `/nzb/stream`, `/nzb/stream/:key/:fileName` | GET, POST; HEAD on stream | Usenet NNTP/yEnc NZB streaming with multiple providers, including stored RAR, 7z and ZIP archives | no | **Native** |
| `/nzb/check` | POST | NZB availability check across providers; may include an `archive` classification | no | **Native** |
| `/nzb/prewarm` | POST | Prefetch opening NZB segments into the disk cache | no | **Native** |
| `/bif/check`, `/bif/:key` | GET; HEAD on file | Queue or check lazy Roku BIF thumbnail generation; serve the BIF file with Range support | no | **Native** |
| `/embedded/:track` | GET | Extract embedded text subtitle track as WebVTT (`/embedded/N.vtt?from=<media>&offset=<ms>`) | no | **Native** |
| `/subtitles/autosync.vtt`, `/subtitles/autosync.json` | GET | Align an external subtitle (`from`) to the media (`video`) using embedded subtitle timing, or audio voice activity when there is none; JSON reports confidence | no | **Native** |
| `/roku/send` | GET, POST | Open a title page in the sideloaded Roku channel (`contentId`, `mediaType`) | no | **Native** |
| `/cache` | GET | Converted HLS segment cache statistics | no | **Native** |
| `/src/:token` | GET, HEAD | Internal media relay | no | **Native** |
| `/{SERVER_IPC_KEY}/downloader/*` | GET | Desktop-only IPC downloader (`DOWNLOADER_DISABLED` on headless/Docker) | no | **Not applicable** (desktop IPC only) |

## Standalone mode (no Node fallback)
Set `STREMIO_RS_UPSTREAM=""` (or `none`) to run `stremio-rs` with zero dependency on the Node server. Every route above is handled natively without Node.


## Proxy Security Policy (Opt-in)
By default (`STREMIO_RS_PROXY_POLICY=open`), `/proxy` and `/proxy/:opts/*rest` allow any `http://` or `https://` target to preserve Stremio v4.23.0 LAN compatibility.
To restrict SSRF / arbitrary LAN fetches:
- `STREMIO_RS_PROXY_POLICY=block-private` — blocks `localhost`, `.local`, loopback, RFC1918 private, link-local / cloud metadata (`169.254.169.254`), CGNAT (`100.64.0.0/10`), and IPv6 ULA/loopback targets (including after DNS resolution).
- `STREMIO_RS_PROXY_POLICY=allowlist` with `STREMIO_RS_PROXY_ALLOWLIST=example.com,cdn.other.org` — allows only matching hostnames or subdomains.
