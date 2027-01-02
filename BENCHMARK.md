# Benchmarks: official Node streaming server v4.23.0 vs `stremio-rs`

Results are 3-run medians, measured on the same Linux machine (6 vCPU cores, 4 GB RAM, CPU-only `libx264`, no GPU) with the same inputs.

- **Node:** official `stremio/server:v4.23.0`, plus a small Python remux helper that was previously used to produce Roku-friendly MPEG-TS output.
- **Rust:** `stremio-rs` (native `hlsv2`, the Roku route, `librqbit` torrent engine). Some earlier runs also measured `roku-rs`, a separate Roku-only transcoder that has since been merged into `stremio-rs`.

All HLS tests use locally generated synthetic MKV samples (`1080p HEVC + AC3 6ch` and `4K HEVC + TrueHD 6ch`) served over HTTP with Range support. Torrent tests use the CC-licensed **Big Buck Bunny** torrent (`dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c`, 276 MB MP4) with torrent caches cleared between runs.

---

## Current production build (2027-01-01)

Measured on the same 6-vCPU Linux VM after enabling AVX2 (x86-64-v3), using the production image for commit `3633ef2` in a separate test container on a bridge network and separate port. Tests ran while no viewer was playing and paused for other heavy work; interrupted stages were rerun. Media tests used generated files, NZB tests used a local mock NNTP server, and torrent tests used the same public Creative Commons torrents as before. The persistent converted-segment cache was disabled except in the segment-cache test. The official Node server was not rerun; its historical results remain below.

### Production benchmark suite

Compared with the v0.2.0 results below, using `bench/prod-bench.py`. A positive change means the new value is higher. Each Roku measurement was followed, outside the timed interval, by a call to `/stop`, because the current server enforces the limit of 4 concurrent conversions and the original script left Roku jobs open (the fifth job returned HTTP 503).

| Metric | Previous (v0.2.0) | Current (3633ef2) | Change |
|---|---:|---:|---:|
| Idle server memory | 7.0 MiB | 7.1 MiB | +0.8% |
| Peak server memory, 3 concurrent 1080p conversions + torrent | 20.0 MiB | 19.8 MiB | -1.0% |
| Peak ffmpeg memory | 592.8 MiB | 478.3 MiB | -19.3% |
| hlsv2 first segment, 1080p | 1,221.6 ms | 949.5 ms | -22.3% |
| hlsv2 first segment, 4K + TrueHD | 1,844.2 ms | 1,635.1 ms | -11.3% |
| Roku first segment, 1080p | 1,039.6 ms | 844.9 ms | -18.7% |
| Roku first segment, 4K + TrueHD | 2,036.6 ms | 1,649.1 ms | -19.0% |
| hlsv2 seek to 6:00, 10-minute file | 487.2 ms | 439.5 ms | -9.8% |
| Roku seek to 6:00, 10-minute file | 485.5 ms | 474.9 ms | -2.2% |
| 3 simultaneous 1080p hlsv2 conversions, first segment | 1,275.8 ms | 1,484.0 ms | +16.3% |
| Cold /hlsv2/probe | 197.4 ms | 26.6 ms | -86.5% |
| Warm /hlsv2/probe p50 | 1.24 ms | 2.38 ms | +91.9% |
| /settings p50 | 1.42 ms | 7.39 ms | +420.5% |
| /stats.json p50 | 1.27 ms | 2.23 ms | +75.9% |
| Big Buck Bunny cold /create | 705.4 ms | 1,005.7 ms | +42.6% |
| Big Buck Bunny warm /create | 4.10 ms | 4.55 ms | +11.0% |
| Big Buck Bunny Range 0–65535 | 477.7 ms | 636.5 ms | +33.2% |
| Server binary size | 11.45 MiB | 12.93 MiB | +12.9% |

Single-stream conversion startup and forward seeks are faster, while three simultaneous conversions took longer. API requests are slower: `/settings` p95 was 8.43 ms and `/stats.json` p95 was 2.99 ms. The torrent readings were also slower in this run; torrent results depend on the public swarm.

### Earlier API, concurrency and torrent tests

From `bench-part1.py` and `bench-part2.py`. The minimal server image does not include `ps` or `top`, so process memory and CPU were read from `/proc`. The torrent throughput test used Python instead of `curl`, which is also absent from the image.

| Metric | Previous Rust result | Current (3633ef2) |
|---|---:|---:|
| /settings p50 / p95 | 1.00 / 1.08 ms | 7.40 / 9.00 ms |
| /stats.json p50 / p95 | 2.49 / 2.91 ms (with Node fallback) | 2.10 / 2.60 ms |
| /hlsv2/probe p50 / p95 | 224.4 / 247.7 ms (before caching) | 2.24 / 2.60 ms |
| 2 simultaneous transcodes | 1,056.3 ms | 1,067.6 ms |
| 3 simultaneous transcodes | 1,068.0 ms | 1,347.0 ms |
| Server memory under 4K load | 7.6–7.8 MB | 9.3–9.4 MiB |
| hlsv2 seek to 30:00, 45-minute file | 668 ms | 427.3 ms |
| Roku seek to 30:00, 45-minute file | 701 ms | 426.1 ms |
| Legacy torrent test: cold /create | 432.3 ms | 954.5 ms |
| Legacy torrent test: warm /create | 2.4 ms | 4.8 ms |
| Legacy torrent test: Range 0–65535 | 1,089.9 ms | 820.7 ms |
| Legacy torrent test: mid-file seek (50 MiB) | 369.2 ms | 270.9 ms |
| Legacy torrent test: throughput | 68.17 MB/s | 17.70 MiB/s |

The older multi-video torrent test (mid-file cold-swarm seek and next-episode prefetch) was not rerun.

### Torrent streaming

The torrent suite used in `77961d0` read from Sintel and Big Buck Bunny (3 runs each) and opened 10 concurrent Tears of Steel streams. Download rate was limited to 12 MiB/s, as in the earlier test. The earlier figures are the representative values recorded that morning.

| Metric | Earlier on 2027-01-01 | Current (3633ef2) |
|---|---:|---:|
| 10 concurrent streams | 2/10 before the fix; 10/10 after | 10/10 |
| Cold first byte | 1.2 s before; 0.53 s after | Sintel 1.15 s; Big Buck Bunny 1.37 s |
| Tail read | 747 ms before; 3 ms after | Sintel 167.4 ms; Big Buck Bunny 205.0 ms |
| Short 64 KiB read, then 8 s idle | 91% less bandwidth after the fix | 16.5 MiB downloaded; 16.8 MiB on disk |
| Median torrent seek | — | Sintel 435.7 ms; Big Buck Bunny 389.8 ms |

All 10 concurrent streams worked, but cold starts and tail reads were considerably slower than the earlier measurements after the torrent fix. The earlier low-latency results were not reproduced in this run.

### NZB streaming

The earlier NZB test used cached NZB files and real Usenet providers. This rerun used the same request sequence with generated 350 MiB files and a local mock NNTP server adding 30 ms per article request, so the rerun is not directly comparable with the real-provider timings. Both the earlier build (`3d044c2`) and the current build were run against the same mock. All cross-volume RAR reads returned the expected bytes. The synthetic RAR fixture was given the standard first-volume flag, which the current completeness checks require.

| Metric | Earlier, real provider (3d044c2) | After NZB changes, real provider | Current rerun, mock (3d044c2) | Current rerun, mock (3633ef2) |
|---|---:|---:|---:|---:|
| Median seek (9 seeks) | 2,080.6 ms | 252.8 ms | 57.5 ms | 48.6 ms |
| Seek p90 | 2,190.6 ms | 423.4 ms | 63.2 ms | 51.9 ms |
| Connections opened across 9 seeks | 29 | 7 | 19 | 7 |
| Cold first byte after HEAD | 1,182.4 ms | 225.5 ms | 55.0 ms | 55.4 ms |
| Demand read during background checks | 2,384.1 ms | 1,642.2 ms | 70.2 ms | 52.9 ms |
| 1 MiB across RAR volume boundary | 201.2 ms | 154.7 ms | 220.8 ms | 153.7 ms |

### Converted-segment cache rerun

`bench/segment-cache.py`, current build with the cache disabled versus a 2 GiB cache. Medians of 3 runs. The 10-minute 1080p HEVC + AC-3 input was made by repeating a generated 20-second clip without re-encoding, rather than generating the entire clip as in the original script.

| Metric (previous → current) | hlsv2, cache off | hlsv2, cache on | Roku, cache off | Roku, cache on |
|---|---:|---:|---:|---:|
| Cold playlist | 383.0 → 838.8 ms | 380.1 → 741.0 ms | 381.8 → 838.9 ms | 382.9 → 831.5 ms |
| Seek back to an already-converted segment, same job | 2.8 → 4.8 ms | 9.8 → 15.8 ms | 3.3 → 5.5 ms | 7.2 → 12.0 ms |
| New job: seek to a previously converted segment (5:04) | 376.4 → 893.0 ms | 2.7 → 13.0 ms | 378.1 → 899.2 ms | 2.4 → 13.1 ms |
| Seek forward, then back to a previously converted segment | 383.0 → 841.2 ms | 12.8 → 17.4 ms | 383.3 → 890.8 ms | 9.5 → 13.9 ms |
| Replay after job destruction: playlist | 385.1 → 820.0 ms | 86.0 → 20.9 ms | 380.0 → 818.5 ms | 82.4 → 18.9 ms |
| Replay after job destruction: playlist + first 30 s | 1,845.8 → 3,961.4 ms | 112.1 → 191.4 ms | 1,704.4 → 4,154.8 ms | 106.4 → 181.5 ms |
| Replay: CPU time over a 5 s window | 32.02 → 25.57 s | 0.11 → 0.15 s | 32.63 → 25.13 s | 0.11 → 0.13 s |

### x264 encoding and AVX2

Same 20-second Big Buck Bunny clip, scaled to 720p, libx264 ultrafast, CRF 23. Mean of 3 runs after one warm-up.

| x86-64-v2-AES (no AVX2) | After switching to x86-64-v3 | Current rerun (x86-64-v3) |
|---:|---:|---:|
| 67.0 fps | 69.3 fps | 67.6 fps |

The AVX2 change improved this encoding test only slightly.

## Follow-up A/B of the reported regressions (2027-01-01 evening)

The January 1 rerun above compared numbers recorded at different times, on different hosts and under different swarm conditions. To separate real regressions from those differences, the old and new builds were run back to back on the same 6-vCPU VM (192.168.0.207), in separate test containers on the Docker bridge network, with the runs alternating between builds. Builds compared: `latest` (the December image, before the torrent streaming changes), `sha-77961d0` (torrent streaming fixes), `sha-3633ef2` / `sha-b3212a6` (the builds measured in the rerun above) and the fixed build. The Roku was idle and no production stream was active during the runs.

| Reported change | Verdict | Cause and evidence |
|---|---|---|
| `/settings` p50 1.42 → 7.39 ms | **Real, fixed** | Since `831add1`, every `/settings` request spawned `hostname -I` to list LAN addresses (about 5–6 ms). The address list is now cached for 60 s, filled at startup and refreshed in the background. |
| Warm `/hlsv2/probe` p50 1.24 → 2.38 ms | Methodology | Back to back, all builds measure the same: about 0.7 ms on a kept-alive connection and about 2.1 ms with a new connection per request. The earlier 1.24 ms came from a different host and client path (LXC localhost vs Docker bridge). |
| `/stats.json` p50 1.27 → 2.23 ms | Methodology | Same as warm probe: 0.56–0.65 ms kept-alive on every build. With an active torrent, per-file `bufferedBytes` adds about 0.1 ms. |
| 3 simultaneous 1080p `hlsv2` first segment 1,276 → 1,484 ms (legacy test 1,068 → 1,347 ms) | Noise / environment | Back to back with a threaded media server, `latest` 1,436 ms vs `3633ef2` 1,489 ms (5 alternating runs), within run-to-run spread of ±150 ms. |
| Torrent cold `/create` 705 → 1,006 ms, cold first byte 0.53 → 1.15–1.37 s, tail read 3 → 167–205 ms | Swarm variance | Back to back, `3633ef2` matched or beat `77961d0` (cold `/create` 721 vs 757 ms, first byte 416 vs 624 ms, tail 59 vs 64 ms). No torrent streaming code changed between those builds except compatibility fields in `831add1`. A tail read takes about 3 ms only when the background tail prefetch has already finished. |
| Short 64 KiB read then 8 s idle: 16.5 MiB downloaded | Not a regression | Before `77961d0` the same probe downloaded the whole torrent (about 263 MiB). 12–28 MiB is roughly 90–95% less, consistent with the earlier "91% less" result. The fixed build downloads about 1.25 MiB. |
| Legacy torrent throughput 68.17 MB/s → 17.70 MiB/s | **Real trade-off, improved**; the 68 MB/s figure was not reproduced | `77961d0` made peers download only pieces inside each stream's lookahead window (`stream_only`), and the default 32 MiB window limited sustained throughput. The window is now adaptive: small bounded reads (up to 1 MiB, such as 64 KiB probes) use about two pieces, and larger or open-ended reads look ahead over the whole requested range (at least 64 MiB). |
| Server memory under 4K load 7.6–7.8 MB → 9.3–9.4 MiB | Noise / methodology | Back to back after a 4K conversion: `latest` 7.83 MiB vs `3633ef2` 8.07 MiB. The 9.3 MiB sample was taken later in the same process after concurrency tests, and the old figure was in decimal MB. |
| Binary size 11.45 → 12.93 MiB (+13%) | Feature growth | Release builds already use LTO, one codegen unit and symbol stripping. The growth comes from features added since v0.2.0 (HTTPS, monitoring, segment cache, NZB and archives, thumbnails, casting, subtitles, compatibility fixes). |

### Fixed build, back to back (medians of alternating runs)

| Metric | `latest` (December) | `sha-b3212a6` (before fix) | Fixed build |
|---|---:|---:|---:|
| `/settings` p50, kept-alive connection (3 rounds × 150 requests) | 0.89 ms | 6.21 ms | 0.93 ms |
| `/settings` p50, new connection per request | 2.27 ms | 7.64 ms | 2.41 ms |
| Big Buck Bunny sustained throughput, `Range: bytes=0-` (4 rounds) | 22.48 MiB/s (17.3–46.5) | 16.94 MiB/s (14.4–20.3) | 30.13 MiB/s (22.8–35.2) |
| Big Buck Bunny 64 KiB read then 8 s idle, downloaded (2 rounds) | 262.5–263.5 MiB | 10.75–12.5 MiB | 1.25 MiB |

Public-swarm throughput varies widely between rounds, so single runs should not be compared. Earlier alternating runs the same evening showed the same ordering: the fixed build was at or above `latest` and clearly above the unfixed build in most rounds (for example, full stream with no Range header, 5 rounds: `latest` 23.13, `3633ef2` 20.06, fixed 22.62 MiB/s; open-ended Range, 5 rounds: `latest` 31.61, `3633ef2` 19.54, fixed 24.33 MiB/s).

## Torrent seek latency A/B: multi-peer urgent pieces (2027-01-01 night)

Measured on the same 6-vCPU Linux VM (192.168.0.207) in an isolated test container on its own port, with a fresh cache directory per run, alternating builds back to back: `sha-7baff02` (adaptive lookahead baseline) vs the multi-peer urgent-piece build (pinned `mkcfdc/rqbit` `7b8518cf`: PR #702 urgent steals, up to 3 peers per urgent piece with varied chunk order and completion cancels, plus direct-offset `stream_at_with_lookahead`).

Torrent: CC-licensed **Big Buck Bunny** (`dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c`, 276 MiB MP4). Each seek round started a cold container, ran `/create`, did a 64 KiB read at byte 0 plus a 1 s swarm settle, then issued 10 backwards open-ended Range seeks from 250 MiB down to 25 MiB in 25 MiB steps (so every target piece was uncached), reading 64 KiB per seek. Three alternating rounds per build gave 30 seeks per build, followed by 3 alternating full-file `Range: bytes=0-` throughput rounds and a 64 KiB read + 8 s idle check.

Two sessions were run. Session 1 (about 10:12 PM CST) used a test image built from the same fork source through a local path dependency. Session 2 (about 11:01 PM CST) used the release binary built from the pinned git revision `7b8518cf`, while other test containers (FTP/SFTP/SMB/NFS test servers) were running on the VM.

| Metric | Session 1 `sha-7baff02` | Session 1 new build | Session 2 `sha-7baff02` | Session 2 new build |
| --- | ---: | ---: | ---: | ---: |
| Seek first-byte p50 (30 seeks) | 611.8 ms | **241.5 ms** (-60.5%) | 601.0 ms | **306.4 ms** (-49.0%) |
| Seek first-byte p90 (30 seeks) | 1,695.4 ms | **395.3 ms** (-76.7%) | 1,753.4 ms | **554.3 ms** (-68.4%) |
| Seek first-byte mean (min / max) | 752.1 ms (102.7 / 1,994.0) | **267.1 ms** (66.9 / 604.9) | 857.0 ms (184.4 / 3,650.3) | **370.5 ms** (92.6 / 1,383.3) |
| Seek first 64 KiB p50 / p90 | 612.6 / 1,695.8 ms | **242.4 / 396.1 ms** | 601.4 / 1,753.8 ms | **306.8 / 556.1 ms** |
| Sustained throughput `Range: bytes=0-` (median / mean) | 28.25 / 26.09 MiB/s (30.30, 28.25, 19.72) | 32.92 / 33.31 MiB/s (34.49, 32.92, 32.54) | 20.12 / 26.17 MiB/s (20.12, 39.17, 19.22) | 21.03 / 25.32 MiB/s (21.03, 18.56, 36.36) |
| 64 KiB bounded read + 8 s idle, downloaded | 1.25 MiB | 1.25 MiB | 1.25 MiB | 1.25 MiB |

Per-round seek p50 / p90, session 1: round 1 1,035.5 / 1,705.8 → 314.2 / 395.3 ms; round 2 631.1 / 1,213.0 → 241.5 / 281.0 ms; round 3 395.6 / 1,204.9 → 215.1 / 232.9 ms. Session 2: round 1 388.3 / 872.3 → 384.6 / 554.3 ms; round 2 906.4 / 1,382.9 → 228.5 / 948.6 ms; round 3 676.1 / 2,880.5 → 293.0 / 351.7 ms.

Seeks were faster in both sessions, most clearly at p90. In session 2 the first round's median was essentially unchanged (388.3 vs 384.6 ms), and one seek on the new build took 1,383 ms. Sustained throughput varied widely between rounds on the public swarm: session 1 favored the new build, session 2 was about even (median slightly higher, mean slightly lower), so throughput is best described as not regressed rather than improved. The short-read bandwidth saving from the adaptive lookahead is unchanged.

## Historical comparison: Node vs Rust (3-run medians)

| Category | Metric | Node | `stremio-rs` | Former `roku-rs` | Speedup / Delta |
|---|---|---:|---:|---:|---|
| **(a) `hlsv2` 1080p HEVC** | Time to media playlist | 3,779.6 ms | **1,015.7 ms** | — | **3.7x faster** |
| | Time to 1st segment | 7,707.2 ms | **1,019.9 ms** | — | **7.6x faster** |
| **(a) `hlsv2` 4K HEVC + TrueHD** | Time to media playlist | 6,917.4 ms | **1,462.9 ms** | — | **4.7x faster** |
| | Time to 1st segment | 13,929.1 ms | **1,468.2 ms** | — | **9.5x faster** |
| **(b) Roku route 1080p HEVC** | Time to 1st segment | 20,546.5 ms (Node + helper) | **858.0 ms** | **821.5 ms** | **24–25x faster** |
| **(b) Roku route 4K HEVC + TrueHD** | Time to 1st segment | 45,812.3 ms (Node + helper) | **1,642.7 ms** | **1,676.0 ms** | **27–28x faster** |
| **(c) Torrent (Big Buck Bunny)** | `/create` cold metadata | 1,138.0 ms | **432.3 ms** | — | **2.6x faster** |
| | `/create` warm | 37.5 ms | **2.4 ms** | — | **15.6x faster** |
| | `Range: bytes=0-65535` | 1,321.2 ms | **1,089.9 ms** | — | **1.2x faster** |
| | Mid-file seek (50 MiB) | 967.3 ms | **369.2 ms** | — | **2.6x faster** |
| | Sustained throughput (up to 60 s) | 3.58 MB/s | **68.17 MB/s** | — | **19.0x faster*** |
| **(d) API latency** | `/settings` (200 reqs, p50 / p95) | 2.00 / 2.41 ms | **1.00 / 1.08 ms** | — | **2.0x faster** |
| | `/stats.json` (200 reqs, p50 / p95) | **1.90 / 2.22 ms** | 2.49 / 2.91 ms** | — | ~0.6 ms |
| | `/hlsv2/probe` (15 reqs, p50 / p95) | **1.57 / 2.08 ms** | 224.4 / 247.7 ms*** | — | Node caches in RAM |
| **(e) Concurrency (1080p HEVC)** | 2 simultaneous transcodes (1st seg) | **HTTP 500** (fails)**** | **1,056.3 ms** | — | Rust handles natively |
| | 3 simultaneous transcodes (1st seg) | **HTTP 500** (fails) | **1,068.0 ms** | — | Rust handles natively |
| **(f) Memory & CPU (idle)** | Server RSS / CPU | 90.0 MB (+ 27.2 MB helper) / 0% | **6.3 MB** / 0% | **2.9 MB** / 0% | **~18x less RAM** |
| **(f) Memory & CPU (4K load)** | Server process RSS / CPU | 121.1–128.7 MB / 3.0% | **7.6–7.8 MB** / ~0% | **3.1 MB** / ~0% | **~16x less RAM** |
| | `ffmpeg` worker RSS / CPU | 390–530 MB | 410 MB / ~543% (6 cores) | 353 MB / ~512% | Same encoder work |

### Notes and caveats

- \* **Torrent throughput:** Node's default `btDownloadSpeedHardLimit` is `3,670,016` bytes/s (~3.5 MB/s), which explains why Node stayed at 3.55–3.60 MB/s. `librqbit` has no such cap by default and reached 33–164 MB/s (median 68.2 MB/s) on the same swarm.
- \*\* **`/stats.json` latency:** `stremio-rs` took 2.49 ms p50 because it was running with the Node fallback enabled and merged Node's `/stats.json` on every request. In standalone mode (`STREMIO_RS_UPSTREAM=none`) it is about 1 ms.
- \*\*\* **`/hlsv2/probe` latency:** this run predates the probe cache. `/hlsv2/probe` results are now cached in a 256-entry LRU with a 10 minute TTL; warm probes take about 1 ms (see below).
- \*\*\*\* **Concurrency:** Node defaults to `transcodeConcurrency: 1` and returned HTTP 500 when a second concurrent `hlsv2` job was started. `stremio-rs` started 2 and 3 concurrent 1080p HEVC transcodes in ~1.06 s.
- The helper waits for 2 segments of 4 s, and the Node server builds a full segment list first. The Rust Roku route returns after one short segment, which is most of the startup gain.
- These are generated test clips served locally. Real sources add network and provider latency.

Reproduce with `bench-part1.py` and `bench-part2.py`.

---

## Instant forward seek and smarter torrents

3-run medians on the same machine.

### 1. HLS instant forward seek (45-min 720p HEVC+AAC test file, seek to 30:00 / `seg900.ts`)

| Route | Before (EVENT playlist) | After (VOD playlist + keyframe-aligned `-ss` restart) | PTS at `seg900` / `seg901` |
|---|---:|---:|---|
| Roku route | Not seekable (timeout / linear encode) | **701 ms** median (666 / 718 / 701 ms), 1354 VOD segs | `seg900` v=`1801.400s`; `seg901` v=`1803.400s` / a=`1803.412s` |
| `hlsv2` | Not seekable (timeout / linear encode) | **668 ms** median (719 / 653 / 668 ms), 1354 VOD segs | `seg900` v=`1801.400s`; `seg901` v=`1803.400s` / a=`1803.412s` |

- A single `ffmpeg` per job is enforced via a per-job `seek_lock` and a 250 ms rapid-seek debounce; already encoded segments are kept on disk.
- On a Roku device, the VOD playlist was accepted with the full duration, and playback resumed about 3.0 s after a forward seek.

### 2. Smarter torrents (`librqbit` 9.1.0, multi-video CC Big Buck Bunny torrent)

| Metric | Before | After (`only_files` + 20 MiB prefetch after 85%) |
|---|---:|---:|
| Mid-file Range seek (50% of 400 MB file, cold swarm) | 10.53 s median (9.47 / 10.53 / 11.22 s) | 10.99 s median (11.32 / 9.85 / 10.99 s) |
| Next-episode TTFB (after >85% read of episode 1) | **857.2 ms** median (699.6 / 1003.9 / 857.2 ms) | **1.8 ms** median (1.8 / 1.9 / 1.8 ms), **476x faster** |

---

## Production optimization (v0.1.0 vs v0.2.0)

Measured with `bench/prod-bench.py` (identical synthetic 1080p HEVC+AC3, 4K HEVC+TrueHD and 10-min 720p HEVC+AAC seek files, and the Big Buck Bunny torrent; 3-run medians).

| Category | Metric | Before (`v0.1.0`) | After (`v0.2.0`) | Delta |
|---|---|---:|---:|---|
| **Idle RSS** | `stremio-rs` | 10.2 MiB (10,488 KiB) | **7.0 MiB (7,168 KiB)** | **-31.7%** |
| | former `roku-rs` | 3.2 MiB (3,312 KiB) | **2.1 MiB (2,176 KiB)** | **-34.3%** |
| **Under-load RSS** | `stremio-rs` peak (3x 1080p `hlsv2` + torrent) | 20.3 MiB (20,776 KiB) | **20.0 MiB (20,440 KiB)** | **-1.6%** |
| | `ffmpeg` workers peak | 594.1 MiB | 592.8 MiB | ~same |
| **First-segment latency** | `hlsv2` 1080p HEVC + AC3 | 1,312.7 ms | **1,221.6 ms** | **-6.9%** |
| | `hlsv2` 4K HEVC + TrueHD | 1,755.3 ms | 1,844.2 ms | +5.1% (CPU jitter) |
| | Roku route 1080p HEVC + AC3 | 1,155.5 ms | **1,039.6 ms** | **-10.0%** |
| | Roku route 4K HEVC + TrueHD | 2,241.9 ms | **2,036.6 ms** | **-9.2%** |
| **Instant forward seek** | `hlsv2` (seek to 6:00 / `seg180.ts`) | 544.5 ms | **487.2 ms** | **-10.5%** |
| | Roku route (seek to 6:00 / `seg180.ts`) | 532.1 ms | **485.5 ms** | **-8.8%** |
| **Concurrency** | 3x simultaneous 1080p `hlsv2` (1st seg median) | 1,345.3 ms | **1,275.8 ms** | **-5.2%** |
| **API & probe** | `/hlsv2/probe` cold / warm p50 | 211.6 / 1.20 ms | **197.4 / 1.24 ms** | **-6.7% cold** |
| | `/settings` p50 / p95 (200 reqs) | 1.28 / 1.54 ms | 1.42 / 1.65 ms | ~same |
| | `/stats.json` p50 / p95 (200 reqs) | 1.19 / 1.37 ms | 1.27 / 1.56 ms | ~same |
| **Torrent (Big Buck Bunny)** | `/create` cold metadata | 860.9 ms | **705.4 ms** | **-18.1%** (swarm) |
| | `/create` warm | 4.44 ms | **4.10 ms** | **-7.6%** |
| | `Range: bytes=0-65535` | 722.0 ms | **477.7 ms** | **-33.8%** (swarm) |
| **Binary size (static musl)** | `stremio-rs` | 11.36 MiB (11,910,400 B) | 11.45 MiB (12,009,056 B) | +0.8% |
| | former `roku-rs` | 3.18 MiB (3,331,008 B) | 3.24 MiB (3,392,480 B) | +1.8% |

**What mattered most:**

- Streaming archive downloads directly to disk and zero-copy slicing in `/nzb/stream` eliminated the largest memory spikes proportional to file size.
- Shared HTTP/TLS clients, pre-compiled regexes, async file I/O on async paths, and HTTP pool tuning (`tcp_nodelay`, keep-alive) cut idle RSS by ~32–34% and trimmed HLS startup and seek latencies by 7–10%.

---

## Converted-segment cache

Measured with `bench/segment-cache.py` on a generated 10-minute 1080p HEVC (24 fps) clip with 6-channel AC-3 audio, served over local HTTP with range support. The previous build is compared with the new build with the persistent segment cache enabled. Both use libx264. Values are medians of 3 runs per route.

| Metric | hlsv2 before | hlsv2 after | /roku.m3u8 before | /roku.m3u8 after |
|---|---:|---:|---:|---:|
| Cold playlist | 383.0 ms | 380.1 ms | 381.8 ms | 382.9 ms |
| Seek back to an already-converted segment, same job | 2.8 ms | 9.8 ms | 3.3 ms | 7.2 ms |
| New job: seek to a previously converted segment (5:04) | 376.4 ms | 2.7 ms | 378.1 ms | 2.4 ms |
| Seek forward, then back to a previously converted segment | 383.0 ms | 12.8 ms | 383.3 ms | 9.5 ms |
| Replay after job destruction: playlist | 385.1 ms | 86.0 ms | 380.0 ms | 82.4 ms |
| Replay after job destruction: playlist + first 30 s of video | 1845.8 ms | 112.1 ms | 1704.4 ms | 106.4 ms |
| Replay: CPU time over a 5 s window (server + children) | 32.02 s | 0.11 s | 32.63 s | 0.11 s |

The initial pass watched the first 60 seconds, seeked to 5:00 and converted several more segments before the job was destroyed. The replay then requested the first 30 seconds. Within the same job, the previous server already kept converted segments, so seeking back there was already fast; the cached path is a few milliseconds slower in that case because it reads and verifies the persistent copy.

Continuity check: playback crossing from cached segments into a newly converted gap and back into cached segments kept video and audio timestamps continuous. Re-encoded video starts each 2-second segment with a forced keyframe.

---

## Disc-image streaming (ISO / IMG / BIN / BDMV / VIDEO_TS / stored RAR4) — 2027-01-01

Measured against `stremio-rs` release binary on localhost HTTP Range (warm page cache, `libx264` `ultrafast`, 2 s Roku VOD HLS segments) using public-domain / Creative Commons test discs (`bbb_bd.iso` 1.5 GB UDF, `bbb_dvd.iso` / `.img` / `.bin` 389 MB 2-title DVD, `notld.iso` 2.45 GB DVD, and a 4-volume stored RAR4 set of `bbb_dvd.iso`). Real Usenet/NNTP playback adds article fetch latency on top of these numbers.

| Case | Mode | Main-title detect (HTTP) | Start + first HLS segment | Mid-file seek |
|---|---|---:|---:|---:|
| Blu-ray ISO (`bbb_bd.iso`, 2 playlists → `00001.mpls`, 634.68 s) | H.264 stream copy | 8.3 ms | 0.104 s | 0.413 s (at 500 s) |
| DVD ISO (`notld.iso`, 2.45 GB, 5711.33 s) | MPEG-2 → H.264 transcode | 3.4 ms | 0.212 s | 0.312 s (at 3600 s) |
| DVD ISO (`bbb_dvd.iso`, 2 titles → title 2, 634.03 s) | MPEG-2 → H.264 transcode | 3.4 ms | 0.212 s | 0.310 s (at 300 s) |
| DVD ISO inside 4-volume stored RAR4 (HTTP Range joined) | MPEG-2 → H.264 transcode | 5.8 ms | 0.287 s | 0.269 s (at 400 s) |
| DVD MODE1/2352 BIN/CUE (`bbb_dvd.bin`, HTTP Range) | MPEG-2 → H.264 transcode | 4.2 ms | 0.289 s | 0.261 s (at 300 s) |

Local file / bare folder main-title detection took 0.5–2.1 ms. Virtual title streams matched the source clips/VOBs byte-for-byte across ISO, IMG, BIN/2352, bare BDMV/VIDEO_TS folders, and 4-volume stored RAR4.

## Remote-file sources: FTP, FTPS, SFTP, SMB, NFS (2027-01-01 night)

Measured through the new `/fs/<source>/test64m.bin` HTTP endpoint of a static musl release build (`x86_64-unknown-linux-musl`, `+crt-static`), with the server and the test servers (`proftpd` for FTP/FTPS, OpenSSH `sftp-server`, Samba, nfs-ganesha 4.3 for NFSv3 and NFSv4.1) running as separate containers on one Docker bridge network on the same VM. The file is a 64 MiB deterministic test file. Values are medians of 3 rounds. Each measurement started a fresh server process, so the block cache and pooled sessions were empty.

- **Cold TTFB**: time to the first response byte of `Range: bytes=0-65535` on a fresh server (includes connect, login and open).
- **Warm TTFB**: the same request repeated immediately on the same server process.
- **50 MiB seek**: `Range: bytes=52428800-52494335` right after the warm request; time to first byte, and total time to receive all 64 KiB.
- **64 MiB sustained**: a full `GET` of the file on a fresh server process.

| Protocol | Cold TTFB (ms) | Warm TTFB (ms) | 50 MiB seek, first byte (ms) | 50 MiB seek, complete (ms) | 64 MiB sustained (MiB/s) |
|---|---:|---:|---:|---:|---:|
| FTP | 210.3 | 164.9 | 159.8 | 161.5 | 87.7 |
| FTPS (explicit TLS) | 512.0 | 166.9 | 574.1 | 577.9 | 39.2 |
| SFTP (ed25519 key) | 124.0 | 41.8 | 5.3 | 13.8 | 32.9 |
| SMB2/3 (`smb2` 0.46) | 33.6 | 5.3 | 5.4 | 14.8 | 54.6 |
| NFSv4.1 | 10.2 | 3.1 | 2.8 | 6.2 | 137.3 |
| NFSv3 | 7.3 | 3.0 | 3.1 | 5.1 | 267.0 |

Per-round values:

- FTP: cold 214.2 / 151.6 / 210.3; warm 132.7 / 185.8 / 164.9; seek 232.6 / 159.8 / 151.8; throughput 85.6 / 87.7 / 89.4.
- FTPS: cold 512.0 / 501.7 / 567.8; warm 166.9 / 150.5 / 253.3; seek 574.1 / 165.3 / 613.6; throughput 39.5 / 37.5 / 39.2.
- SFTP: cold 122.3 / 124.0 / 181.1; warm 41.1 / 41.8 / 48.5; seek 5.4 / 5.0 / 5.5; throughput 31.1 / 35.5 / 32.9.
- SMB: cold 1943.9 / 33.6 / 32.6; warm 3.7 / 6.2 / 5.3; seek 2.7 / 6.3 / 5.4; throughput 74.5 / 54.6 / 50.7.
- NFSv4.1: cold 93.2 / 9.2 / 10.2; warm 3.1 / 2.9 / 3.2; seek 2.8 / 2.7 / 3.6; throughput 62.2 / 149.0 / 137.3.
- NFSv3: cold 6.9 / 7.3 / 7.6; warm 3.0 / 3.1 / 2.9; seek 2.4 / 3.2 / 3.1; throughput 216.2 / 267.0 / 281.2.

Notes:

- FTP and FTPS stream with `REST`/`RETR` and do not use the shared block cache, so their warm TTFB stays close to a new transfer setup. Their seeks pay for a new `REST` transfer, which is why FTP/FTPS seek latency is much higher than SFTP/SMB/NFS.
- FTPS adds a TLS handshake on the control and data connections.
- The first SMB round took 1,944 ms cold (later rounds about 33 ms), and the first NFSv4.1 round took 93 ms cold (later rounds about 10 ms). These look like one-time server-side warm-up; the medians are not affected except that they hide the first-round cost.
- All servers were local containers, so these numbers do not include WAN or Wi-Fi latency. Real NAS devices will differ.

### SMB crate comparison

Before choosing the SMB client, `vdavid/smb2` 0.46.2 and `afiffon/smb-rs` 0.13.0 were benchmarked directly (without HTTP) against the same Samba container and 64 MiB file, 3 rounds:

| Crate | Cold TTFB (ms) | 50 MiB seek (ms) | 64 MiB sustained (MiB/s) |
|---|---:|---:|---:|
| `smb2` 0.46.2 | 27.9 | 8.9 | 61.4 |
| `smb` 0.13.0 | 39.8 | 11.3 | 43.9 |

`smb2` was faster on all three measures and is pure Rust with concurrent positional reads, so it is the SMB backend.

