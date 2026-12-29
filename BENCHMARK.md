# Benchmarks: official Node streaming server v4.23.0 vs `stremio-rs`

Results are 3-run medians, measured on the same Linux machine (6 vCPU cores, 4 GB RAM, CPU-only `libx264`, no GPU) with the same inputs.

- **Node:** official `stremio/server:v4.23.0`, plus a small Python remux helper that was previously used to produce Roku-friendly MPEG-TS output.
- **Rust:** `stremio-rs` (native `hlsv2`, the Roku route, `librqbit` torrent engine). Some earlier runs also measured `roku-rs`, a separate Roku-only transcoder that has since been merged into `stremio-rs`.

All HLS tests use locally generated synthetic MKV samples (`1080p HEVC + AC3 6ch` and `4K HEVC + TrueHD 6ch`) served over HTTP with Range support. Torrent tests use the CC-licensed **Big Buck Bunny** torrent (`dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c`, 276 MB MP4) with torrent caches cleared between runs.

---

## Node vs Rust (3-run medians)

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
