#!/usr/bin/env python3
"""
Full head-to-head benchmark (Part 1): Node (11470) + roku-hls (11471) vs Rust stremio-rs (11473) / roku-rs (11472).
Measures: (f) idle RSS, (d) API latency p50/p95, (a) hlsv2 1080p/4K, (b) Roku route 1080p/4K,
(e) 2x and 3x concurrent 1080p transcodes, and (f) under-load RSS/CPU.
All inputs are locally generated synthetic media — no secrets or external stream URLs.
"""
import concurrent.futures
import http.server
import json
import os
import re
import statistics
import subprocess
import threading
import time
import urllib.parse
import urllib.request

NODE = "http://127.0.0.1:11470"
PY_ROKU = "http://127.0.0.1:11471"
RS_ROKU = "http://127.0.0.1:11472"
RS_FULL = "http://127.0.0.1:11473"
MEDIA_PORT = 18995
WORKDIR = "/tmp/rs-full-bench"

def ensure_samples():
    os.makedirs(WORKDIR, exist_ok=True)
    s1080 = os.path.join(WORKDIR, "sample_1080p_hevc.mkv")
    s4k = os.path.join(WORKDIR, "sample_4k_hevc_truehd.mkv")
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
    return s1080, s4k

class RangeHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_HEAD(self):
        path = os.path.join(WORKDIR, self.path.lstrip("/"))
        if not os.path.isfile(path):
            self.send_error(404); return
        self.send_response(200)
        self.send_header("Content-Length", str(os.path.getsize(path)))
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Type", "video/x-matroska")
        self.end_headers()
    def do_GET(self):
        path = os.path.join(WORKDIR, self.path.lstrip("/"))
        if not os.path.isfile(path):
            self.send_error(404); return
        total = os.path.getsize(path)
        rng = self.headers.get("Range")
        if rng and rng.startswith("bytes="):
            m = re.match(r"bytes=(\d+)-(\d*)", rng)
            s = int(m.group(1))
            e = int(m.group(2)) if m.group(2) else total - 1
            e = min(e, total - 1)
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
                    chunk = f.read(min(65536, rem))
                    if not chunk: break
                    try:
                        self.wfile.write(chunk)
                    except (BrokenPipeError, ConnectionResetError):
                        return
                    rem -= len(chunk)
        else:
            self.send_response(200)
            self.send_header("Content-Length", str(total))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Type", "video/x-matroska")
            self.end_headers()
            with open(path, "rb") as f:
                while True:
                    chunk = f.read(65536)
                    if not chunk: break
                    try:
                        self.wfile.write(chunk)
                    except (BrokenPipeError, ConnectionResetError):
                        return

def start_media_server():
    srv = http.server.ThreadingHTTPServer(("0.0.0.0", MEDIA_PORT), RangeHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv

def http_get(url, timeout=120):
    req = urllib.request.Request(url)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, r.read()

def get_proc_stats():
    out = subprocess.check_output(["ps", "-eo", "pid,pcpu,rss,comm"], text=True)
    res = {}
    for line in out.splitlines()[1:]:
        parts = line.split(None, 3)
        if len(parts) < 4: continue
        pid, cpu, rss, comm = parts
        if comm in ("node", "python3", "roku-rs", "stremio-rs", "ffmpeg"):
            # Skip our own benchmark python3
            if comm == "python3" and int(pid) == os.getpid():
                continue
            cur = res.get(comm, {"cpu": 0.0, "rss_kb": 0, "count": 0})
            cur["cpu"] += float(cpu)
            cur["rss_kb"] += int(rss)
            cur["count"] += 1
            res[comm] = cur
    return {k: {"cpu": round(v["cpu"], 1), "rss_mb": round(v["rss_kb"] / 1024.0, 1), "n": v["count"]} for k, v in res.items()}

def wait_no_ffmpeg():
    for _ in range(30):
        r = subprocess.run(["pgrep", "-x", "ffmpeg"], stdout=subprocess.DEVNULL)
        if r.returncode != 0:
            return
        time.sleep(0.2)

def pct(vals, p):
    s = sorted(vals)
    idx = min(len(s) - 1, int(round((p / 100.0) * (len(s) - 1))))
    return round(s[idx], 2)

def bench_api(base, media_url):
    enc = urllib.parse.quote(media_url, safe="")
    out = {}
    for name, path, n in [
        ("settings", "/settings", 200),
        ("stats", "/stats.json", 200),
        ("probe", f"/hlsv2/probe?mediaURL={enc}", 15),
    ]:
        times = []
        for _ in range(n):
            t0 = time.perf_counter()
            http_get(base + path, timeout=30)
            times.append((time.perf_counter() - t0) * 1000.0)
        out[name] = {"n": n, "p50_ms": pct(times, 50), "p95_ms": pct(times, 95)}
    return out

def run_hlsv2_once(base, media_url, job_id):
    enc = urllib.parse.quote(media_url, safe="")
    t0 = time.perf_counter()
    _, master = http_get(f"{base}/hlsv2/{job_id}/master.m3u8?mediaURL={enc}&maxAudioChannels=2&audioCodecs=aac")
    master_txt = master.decode("utf-8", "replace")
    # Pick first video media playlist
    mpath = None
    for line in master_txt.splitlines():
        line = line.strip()
        if line and not line.startswith("#") and ".m3u8" in line:
            mpath = line
            break
    if not mpath:
        # Node sometimes puts video in EXT-X-MEDIA TYPE=VIDEO URI="..."
        m = re.search(r'URI="([^"]+\.m3u8[^"]*)"', master_txt)
        if m: mpath = m.group(1)
    assert mpath, f"No media playlist in master:\n{master_txt[:300]}"
    media_url_full = urllib.parse.urljoin(f"{base}/hlsv2/{job_id}/master.m3u8", mpath)
    _, pl = http_get(media_url_full)
    t_pl = (time.perf_counter() - t0) * 1000.0
    pl_txt = pl.decode("utf-8", "replace")
    seg = None
    for line in pl_txt.splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            seg = line
            break
    assert seg, f"No segment in playlist:\n{pl_txt[:300]}"
    seg_url = urllib.parse.urljoin(media_url_full, seg)
    _, seg_data = http_get(seg_url)
    t_seg = (time.perf_counter() - t0) * 1000.0
    load_stats = get_proc_stats()
    try:
        http_get(f"{base}/hlsv2/{job_id}/destroy", timeout=10)
    except Exception:
        pass
    return {"pl_ms": round(t_pl, 1), "seg_ms": round(t_seg, 1), "seg_bytes": len(seg_data), "load": load_stats}

def run_roku_once(base, media_url):
    enc = urllib.parse.quote(media_url, safe="")
    t0 = time.perf_counter()
    _, pl = http_get(f"{base}/roku.m3u8?mediaURL={enc}")
    t_pl = (time.perf_counter() - t0) * 1000.0
    pl_txt = pl.decode("utf-8", "replace")
    seg = None
    for line in pl_txt.splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            seg = line
            break
    assert seg, f"No segment in roku playlist:\n{pl_txt[:300]}"
    seg_url = urllib.parse.urljoin(f"{base}/roku.m3u8", seg)
    _, seg_data = http_get(seg_url)
    t_seg = (time.perf_counter() - t0) * 1000.0
    try:
        http_get(f"{base}/stop", timeout=10)
    except Exception:
        pass
    return {"pl_ms": round(t_pl, 1), "seg_ms": round(t_seg, 1), "seg_bytes": len(seg_data)}

def med3(fn):
    runs = []
    for i in range(3):
        wait_no_ffmpeg()
        time.sleep(0.4)
        runs.append(fn(i))
    return {
        "pl_med_ms": round(statistics.median(r["pl_ms"] for r in runs), 1),
        "seg_med_ms": round(statistics.median(r["seg_ms"] for r in runs), 1),
        "runs_seg_ms": [r["seg_ms"] for r in runs],
        "last_load": runs[-1].get("load"),
    }

def bench_concurrency(base, media_url, n_conc, tag):
    med_max = []
    for r in range(3):
        wait_no_ffmpeg()
        time.sleep(0.5)
        def one(k):
            jid = f"c{tag}_{r}_{k}_{int(time.time()*1000)%100000}"
            return run_hlsv2_once(base, media_url, jid)["seg_ms"]
        with concurrent.futures.ThreadPoolExecutor(max_workers=n_conc) as ex:
            futs = [ex.submit(one, k) for k in range(n_conc)]
            vals = [f.result() for f in futs]
        med_max.append(max(vals))
    return {"median_max_ms": round(statistics.median(med_max), 1), "runs_max_ms": [round(x, 1) for x in med_max]}

def main():
    ensure_samples()
    srv = start_media_server()
    u1080 = f"http://127.0.0.1:{MEDIA_PORT}/sample_1080p_hevc.mkv"
    u4k = f"http://127.0.0.1:{MEDIA_PORT}/sample_4k_hevc_truehd.mkv"
    results = {}

    wait_no_ffmpeg()
    time.sleep(0.5)
    results["idle_procs"] = get_proc_stats()
    print("IDLE:", json.dumps(results["idle_procs"]), flush=True)

    print("Running (d) API latency...", flush=True)
    results["api_node"] = bench_api(NODE, u1080)
    results["api_rust"] = bench_api(RS_FULL, u1080)
    print("API_NODE:", json.dumps(results["api_node"]), flush=True)
    print("API_RUST:", json.dumps(results["api_rust"]), flush=True)

    print("Running (a) hlsv2 1080p HEVC (3x)...", flush=True)
    results["hlsv2_1080p_node"] = med3(lambda i: run_hlsv2_once(NODE, u1080, f"n1080_{i}_{int(time.time())}"))
    results["hlsv2_1080p_rust"] = med3(lambda i: run_hlsv2_once(RS_FULL, u1080, f"r1080_{i}_{int(time.time())}"))
    print("HLSV2_1080P:", json.dumps({"node": results["hlsv2_1080p_node"], "rust": results["hlsv2_1080p_rust"]}), flush=True)

    print("Running (a) hlsv2 4K HEVC/TrueHD (3x)...", flush=True)
    results["hlsv2_4k_node"] = med3(lambda i: run_hlsv2_once(NODE, u4k, f"n4k_{i}_{int(time.time())}"))
    results["hlsv2_4k_rust"] = med3(lambda i: run_hlsv2_once(RS_FULL, u4k, f"r4k_{i}_{int(time.time())}"))
    print("HLSV2_4K:", json.dumps({"node": results["hlsv2_4k_node"], "rust": results["hlsv2_4k_rust"]}), flush=True)

    print("Running (b) Roku route 1080p & 4K (3x)...", flush=True)
    results["roku_1080p_py"] = med3(lambda i: run_roku_once(PY_ROKU, u1080))
    results["roku_1080p_rokurs"] = med3(lambda i: run_roku_once(RS_ROKU, u1080))
    results["roku_1080p_stremiors"] = med3(lambda i: run_roku_once(RS_FULL, u1080))
    results["roku_4k_py"] = med3(lambda i: run_roku_once(PY_ROKU, u4k))
    results["roku_4k_rokurs"] = med3(lambda i: run_roku_once(RS_ROKU, u4k))
    results["roku_4k_stremiors"] = med3(lambda i: run_roku_once(RS_FULL, u4k))
    print("ROKU:", json.dumps({k: results[k] for k in results if k.startswith("roku_")}), flush=True)

    print("Running (e) Concurrency 2x and 3x 1080p HEVC (3x each)...", flush=True)
    results["conc2_node"] = bench_concurrency(NODE, u1080, 2, "n2")
    results["conc2_rust"] = bench_concurrency(RS_FULL, u1080, 2, "r2")
    results["conc3_node"] = bench_concurrency(NODE, u1080, 3, "n3")
    results["conc3_rust"] = bench_concurrency(RS_FULL, u1080, 3, "r3")
    print("CONC:", json.dumps({k: results[k] for k in results if k.startswith("conc")}), flush=True)

    wait_no_ffmpeg()
    srv.shutdown()
    with open(os.path.join(WORKDIR, "part1.json"), "w") as f:
        json.dump(results, f, indent=2)
    print("PART1_DONE", flush=True)

if __name__ == "__main__":
    main()
