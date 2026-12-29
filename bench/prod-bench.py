#!/usr/bin/env python3
"""
Production optimization benchmark for stremio-rs (11473) and roku-rs (11472).
Measures (3-run medians):
  - Binary sizes (/opt/stremio-rs, /opt/roku-rs)
  - Idle RSS (stremio-rs, roku-rs)
  - API latency: /settings, /stats.json (200 reqs p50/p95), /hlsv2/probe (15 reqs cold + warm)
  - First-segment latency: hlsv2 1080p, hlsv2 4K, roku-rs 1080p, roku-rs 4K
  - Instant forward seek latency: 10-min 720p HEVC+AAC, seek to 6:00 (seg180.ts) on hlsv2 & roku-rs
  - Torrent (Big Buck Bunny): cold /create, warm /create, Range 0-64K
  - Under-load RSS: 3 concurrent 1080p hlsv2 conversions + active BBB torrent stream
No secrets or private URLs. Cleans up test torrents after running.
"""
import concurrent.futures
import http.server
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request

RS_ROKU = "http://127.0.0.1:11472"
RS_FULL = "http://127.0.0.1:11473"
MEDIA_PORT = 18997
WORKDIR = "/tmp/rs-prod-bench"
BBB_IH = "dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c"
BBB_IDX = 1

def ensure_samples():
    os.makedirs(WORKDIR, exist_ok=True)
    s1080 = os.path.join(WORKDIR, "sample_1080p_hevc.mkv")
    s4k = os.path.join(WORKDIR, "sample_4k_hevc_truehd.mkv")
    sseek = os.path.join(WORKDIR, "sample_seek_10m.mkv")
    if not os.path.exists(s1080):
        print("Generating 1080p HEVC + AC3 6ch 20s sample...", flush=True)
        subprocess.run([
            "ffmpeg", "-y", "-nostdin", "-loglevel", "error",
            "-f", "lavfi", "-i", "testsrc2=size=1920x1080:rate=24:duration=20",
            "-f", "lavfi", "-i", "sine=frequency=440:duration=20",
            "-c:v", "libx265", "-preset", "ultrafast", "-c:a", "ac3", "-ac", "6", s1080
        ], check=True)
    if not os.path.exists(s4k):
        print("Generating 4K HEVC + TrueHD 6ch 15s sample...", flush=True)
        subprocess.run([
            "ffmpeg", "-y", "-nostdin", "-loglevel", "error",
            "-f", "lavfi", "-i", "testsrc2=size=3840x2160:rate=24:duration=15",
            "-f", "lavfi", "-i", "sine=frequency=440:duration=15",
            "-c:v", "libx265", "-preset", "ultrafast", "-strict", "-2",
            "-c:a", "truehd", "-ac", "6", s4k
        ], check=True)
    if not os.path.exists(sseek):
        print("Generating 10-min 720p HEVC + AAC seek sample...", flush=True)
        subprocess.run([
            "ffmpeg", "-y", "-nostdin", "-loglevel", "error",
            "-f", "lavfi", "-i", "color=c=blue:s=1280x720:r=24:d=600",
            "-f", "lavfi", "-i", "sine=frequency=440:duration=600",
            "-c:v", "libx265", "-preset", "ultrafast", "-x265-params", "keyint=48:min-keyint=48",
            "-c:a", "aac", "-b:a", "96k", sseek
        ], check=True)
    return s1080, s4k, sseek

class RangeHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_HEAD(self):
        path = os.path.join(WORKDIR, self.path.split("?", 1)[0].lstrip("/"))
        if not os.path.isfile(path):
            self.send_error(404); return
        self.send_response(200)
        self.send_header("Content-Length", str(os.path.getsize(path)))
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Type", "video/x-matroska")
        self.end_headers()
    def do_GET(self):
        path = os.path.join(WORKDIR, self.path.split("?", 1)[0].lstrip("/"))
        if not os.path.isfile(path):
            self.send_error(404); return
        total = os.path.getsize(path)
        rng = self.headers.get("Range")
        if rng and rng.startswith("bytes="):
            m = re.match(r"bytes=(\d+)-(\d*)", rng)
            s = int(m.group(1))
            e = min(int(m.group(2)) if m.group(2) else total - 1, total - 1)
            self.send_response(206)
            self.send_header("Content-Range", f"bytes {s}-{e}/{total}")
            self.send_header("Content-Length", str(e - s + 1))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Type", "video/x-matroska")
            self.end_headers()
            with open(path, "rb") as f:
                f.seek(s)
                rem = e - s + 1
                while rem > 0:
                    c = f.read(min(65536, rem))
                    if not c: break
                    try: self.wfile.write(c)
                    except (BrokenPipeError, ConnectionResetError): return
                    rem -= len(c)
        else:
            self.send_response(200)
            self.send_header("Content-Length", str(total))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Type", "video/x-matroska")
            self.end_headers()
            with open(path, "rb") as f:
                while True:
                    c = f.read(65536)
                    if not c: break
                    try: self.wfile.write(c)
                    except (BrokenPipeError, ConnectionResetError): return

def http_req(url, method="GET", headers=None, data=None, timeout=120):
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, r.read()

def get_rss_kb(name):
    try:
        out = subprocess.check_output(["pgrep", "-x", name]).decode().strip().splitlines()
    except subprocess.CalledProcessError:
        return 0
    total = 0
    for pid in out:
        try:
            with open(f"/proc/{pid}/status") as f:
                for line in f:
                    if line.startswith("VmRSS:"):
                        total += int(line.split()[1])
        except FileNotFoundError:
            pass
    return total

def wait_no_ffmpeg(timeout=15):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if subprocess.run(["pgrep", "-x", "ffmpeg"], stdout=subprocess.DEVNULL).returncode != 0:
            return
        time.sleep(0.2)

def run_hlsv2(base, media_url, job_id):
    enc = urllib.parse.quote(media_url, safe="")
    t0 = time.perf_counter()
    _, master = http_req(f"{base}/hlsv2/{job_id}/master.m3u8?mediaURL={enc}&maxAudioChannels=2&audioCodecs=aac")
    mpath = None
    for line in master.decode("utf-8", "replace").splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            mpath = line
            break
    if not mpath:
        raise RuntimeError("No media playlist in master.m3u8")
    murl = mpath if mpath.startswith("http") else f"{base}/hlsv2/{job_id}/{mpath}" if not mpath.startswith("/") else f"{base}{mpath}"
    _, mpl = http_req(murl)
    t_pl = (time.perf_counter() - t0) * 1000
    seg = None
    for line in mpl.decode("utf-8", "replace").splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            seg = line
            break
    if not seg:
        raise RuntimeError("No segment in media playlist")
    base_dir = murl.rsplit("/", 1)[0]
    surl = seg if seg.startswith("http") else (f"{base}{seg}" if seg.startswith("/") else f"{base_dir}/{seg}")
    _, sdata = http_req(surl)
    t_seg = (time.perf_counter() - t0) * 1000
    try: http_req(f"{base}/hlsv2/{job_id}/destroy")
    except Exception: pass
    return t_pl, t_seg, len(sdata)

def run_roku(base, media_url):
    enc = urllib.parse.quote(media_url, safe="")
    t0 = time.perf_counter()
    _, mpl = http_req(f"{base}/roku.m3u8?mediaURL={enc}")
    t_pl = (time.perf_counter() - t0) * 1000
    seg = None
    for line in mpl.decode("utf-8", "replace").splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            seg = line
            break
    if not seg:
        raise RuntimeError("No segment in roku playlist")
    surl = urllib.parse.urljoin(f"{base}/roku.m3u8", seg)
    _, sdata = http_req(surl)
    t_seg = (time.perf_counter() - t0) * 1000
    return t_pl, t_seg, len(sdata)

def run_seek_hlsv2(base, media_url, job_id):
    enc = urllib.parse.quote(media_url, safe="")
    _, master = http_req(f"{base}/hlsv2/{job_id}/master.m3u8?mediaURL={enc}&maxAudioChannels=2&audioCodecs=aac")
    mpath = [l.strip() for l in master.decode().splitlines() if l.strip() and not l.startswith("#")][0]
    murl = mpath if mpath.startswith("http") else f"{base}/hlsv2/{job_id}/{mpath}" if not mpath.startswith("/") else f"{base}{mpath}"
    _, mpl = http_req(murl)
    segs = [l.strip() for l in mpl.decode().splitlines() if l.strip() and not l.startswith("#")]
    base_dir = murl.rsplit("/", 1)[0]
    # fetch seg0 first so ffmpeg is running
    s0 = segs[0]
    http_req(s0 if s0.startswith("http") else (f"{base}{s0}" if s0.startswith("/") else f"{base_dir}/{s0}"))
    # seek to ~6:00 (seg index 180 or ~60% into playlist)
    idx = min(180, len(segs) - 2)
    target = segs[idx]
    turl = target if target.startswith("http") else (f"{base}{target}" if target.startswith("/") else f"{base_dir}/{target}")
    t0 = time.perf_counter()
    _, sdata = http_req(turl)
    t_seek = (time.perf_counter() - t0) * 1000
    try: http_req(f"{base}/hlsv2/{job_id}/destroy")
    except Exception: pass
    return t_seek, len(sdata)

def run_seek_roku(base, media_url):
    enc = urllib.parse.quote(media_url, safe="")
    _, mpl = http_req(f"{base}/roku.m3u8?mediaURL={enc}")
    segs = [l.strip() for l in mpl.decode().splitlines() if l.strip() and not l.startswith("#")]
    s0 = segs[0]
    http_req(urllib.parse.urljoin(f"{base}/roku.m3u8", s0))
    idx = min(180, len(segs) - 2)
    target = segs[idx]
    turl = urllib.parse.urljoin(f"{base}/roku.m3u8", target)
    t0 = time.perf_counter()
    _, sdata = http_req(turl)
    t_seek = (time.perf_counter() - t0) * 1000
    return t_seek, len(sdata)

def bench_api(url, n=200):
    times = []
    for _ in range(n):
        t0 = time.perf_counter()
        http_req(url)
        times.append((time.perf_counter() - t0) * 1000)
    times.sort()
    return statistics.median(times), times[int(0.95 * len(times))]

def main():
    ensure_samples()
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", MEDIA_PORT), RangeHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()

    u1080 = f"http://127.0.0.1:{MEDIA_PORT}/sample_1080p_hevc.mkv"
    u4k = f"http://127.0.0.1:{MEDIA_PORT}/sample_4k_hevc_truehd.mkv"
    useek = f"http://127.0.0.1:{MEDIA_PORT}/sample_seek_10m.mkv"

    results = {}
    results["bin_stremio_rs_bytes"] = os.path.getsize("/opt/stremio-rs")
    results["bin_roku_rs_bytes"] = os.path.getsize("/opt/roku-rs")

    wait_no_ffmpeg()
    time.sleep(0.5)
    results["idle_rss_stremio_kb"] = get_rss_kb("stremio-rs")
    results["idle_rss_roku_kb"] = get_rss_kb("roku-rs")

    # API latency
    results["api_settings_ms"] = bench_api(f"{RS_FULL}/settings", 200)
    results["api_stats_ms"] = bench_api(f"{RS_FULL}/stats.json", 200)
    probe_url = f"{RS_FULL}/hlsv2/probe?mediaURL={urllib.parse.quote(f'{u1080}?p={int(time.time())}', safe='')}"
    t0 = time.perf_counter(); http_req(probe_url); results["probe_cold_ms"] = (time.perf_counter() - t0) * 1000
    results["probe_warm_ms"] = bench_api(probe_url, 15)

    # First-segment latency (3 runs each)
    for label, fn in [
        ("hlsv2_1080p", lambda i: run_hlsv2(RS_FULL, u1080, f"b1080_{int(time.time())}_{i}")),
        ("hlsv2_4k", lambda i: run_hlsv2(RS_FULL, u4k, f"b4k_{int(time.time())}_{i}")),
        ("roku_1080p", lambda i: run_roku(RS_ROKU, f"{u1080}?r={int(time.time())}_{i}")),
        ("roku_4k", lambda i: run_roku(RS_ROKU, f"{u4k}?r={int(time.time())}_{i}")),
    ]:
        pls, segs = [], []
        for i in range(3):
            wait_no_ffmpeg()
            pl, sg, _ = fn(i)
            pls.append(pl); segs.append(sg)
            time.sleep(0.3)
        results[label] = {"pl_med_ms": statistics.median(pls), "seg_med_ms": statistics.median(segs), "seg_runs": segs}

    # Seek latency (3 runs each)
    for label, fn in [
        ("seek_hlsv2", lambda i: run_seek_hlsv2(RS_FULL, useek, f"bseek_{int(time.time())}_{i}")),
        ("seek_roku", lambda i: run_seek_roku(RS_ROKU, f"{useek}?r={int(time.time())}_{i}")),
    ]:
        runs = []
        for i in range(3):
            wait_no_ffmpeg()
            ms, _ = fn(i)
            runs.append(ms)
            time.sleep(0.3)
        results[label] = {"med_ms": statistics.median(runs), "runs": runs}

    # Torrent cold/warm create + Range 0-64K (3 runs)
    cold_runs, warm_runs, rng_runs = [], [], []
    for i in range(3):
        try: http_req(f"{RS_FULL}/{BBB_IH}/remove")
        except Exception: pass
        time.sleep(0.5)
        t0 = time.perf_counter()
        http_req(f"{RS_FULL}/{BBB_IH}/create", method="POST", data=b"{}", headers={"Content-Type": "application/json"})
        cold_runs.append((time.perf_counter() - t0) * 1000)

        t0 = time.perf_counter()
        http_req(f"{RS_FULL}/{BBB_IH}/create", method="POST", data=b"{}", headers={"Content-Type": "application/json"})
        warm_runs.append((time.perf_counter() - t0) * 1000)

        t0 = time.perf_counter()
        http_req(f"{RS_FULL}/{BBB_IH}/{BBB_IDX}", headers={"Range": "bytes=0-65535"})
        rng_runs.append((time.perf_counter() - t0) * 1000)

    results["torrent_cold_ms"] = {"med": statistics.median(cold_runs), "runs": cold_runs}
    results["torrent_warm_ms"] = {"med": statistics.median(warm_runs), "runs": warm_runs}
    results["torrent_range_ms"] = {"med": statistics.median(rng_runs), "runs": rng_runs}

    # Under-load RSS: 3 concurrent 1080p hlsv2 + active BBB torrent range stream
    wait_no_ffmpeg()
    peak_stremio = 0
    peak_ffmpeg = 0
    stop_flag = threading.Event()
    def monitor():
        nonlocal peak_stremio, peak_ffmpeg
        while not stop_flag.is_set():
            peak_stremio = max(peak_stremio, get_rss_kb("stremio-rs"))
            peak_ffmpeg = max(peak_ffmpeg, get_rss_kb("ffmpeg"))
            time.sleep(0.1)
    mt = threading.Thread(target=monitor, daemon=True)
    mt.start()
    ts = int(time.time())
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        futs = [
            ex.submit(run_hlsv2, RS_FULL, u1080, f"load_{ts}_0"),
            ex.submit(run_hlsv2, RS_FULL, u1080, f"load_{ts}_1"),
            ex.submit(run_hlsv2, RS_FULL, u1080, f"load_{ts}_2"),
            ex.submit(http_req, f"{RS_FULL}/{BBB_IH}/{BBB_IDX}", "GET", {"Range": "bytes=0-1048575"}),
        ]
        conc_segs = [f.result()[1] for f in futs[:3]]
        futs[3].result()
    stop_flag.set()
    mt.join()
    results["load_3x_hlsv2_seg_ms"] = {"med": statistics.median(conc_segs), "runs": conc_segs}
    results["load_peak_rss_stremio_kb"] = peak_stremio
    results["load_peak_rss_ffmpeg_kb"] = peak_ffmpeg

    # Clean up test torrent
    try: http_req(f"{RS_FULL}/{BBB_IH}/remove")
    except Exception: pass
    wait_no_ffmpeg()

    print(json.dumps(results, indent=2))
    srv.shutdown()

if __name__ == "__main__":
    main()
