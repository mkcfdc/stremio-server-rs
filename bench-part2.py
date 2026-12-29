#!/usr/bin/env python3
"""
Full head-to-head benchmark (Part 2):
- (e) 2x and 3x simultaneous 1080p HEVC transcodes (Node vs Rust)
- (f) Instantaneous CPU% and RSS under active 4K transcode load (via top)
- (c) Torrent benchmark (Big Buck Bunny) on Node (11470) vs Rust (11473), 3x median:
      cold/warm /create, Range 0-64K, mid-file 50 MiB seek, sustained throughput (up to 60 s).
"""
import concurrent.futures
import http.server
import json
import os
import re
import shutil
import statistics
import subprocess
import threading
import time
import urllib.parse
import urllib.request

NODE = "http://127.0.0.1:11470"
RS_FULL = "http://127.0.0.1:11473"
MEDIA_PORT = 18996
WORKDIR = "/tmp/rs-full-bench"
BBB_IH = "dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c"
BBB_IDX = 1

class RangeHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_HEAD(self):
        path = os.path.join(WORKDIR, self.path.lstrip("/"))
        if not os.path.isfile(path): self.send_error(404); return
        self.send_response(200)
        self.send_header("Content-Length", str(os.path.getsize(path)))
        self.send_header("Accept-Ranges", "bytes")
        self.end_headers()
    def do_GET(self):
        path = os.path.join(WORKDIR, self.path.lstrip("/"))
        if not os.path.isfile(path): self.send_error(404); return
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
            self.end_headers()
            with open(path, "rb") as f:
                f.seek(s); rem = e - s + 1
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

def wait_no_ffmpeg():
    for _ in range(30):
        if subprocess.run(["pgrep", "-x", "ffmpeg"], stdout=subprocess.DEVNULL).returncode != 0:
            return
        time.sleep(0.2)

def run_hlsv2_once(base, media_url, job_id):
    enc = urllib.parse.quote(media_url, safe="")
    t0 = time.perf_counter()
    _, master = http_req(f"{base}/hlsv2/{job_id}/master.m3u8?mediaURL={enc}&maxAudioChannels=2&audioCodecs=aac")
    master_txt = master.decode("utf-8", "replace")
    mpath = None
    for line in master_txt.splitlines():
        line = line.strip()
        if line and not line.startswith("#") and ".m3u8" in line:
            mpath = line; break
    if not mpath:
        m = re.search(r'URI="([^"]+\.m3u8[^"]*)"', master_txt)
        if m: mpath = m.group(1)
    media_url_full = urllib.parse.urljoin(f"{base}/hlsv2/{job_id}/master.m3u8", mpath)
    _, pl = http_req(media_url_full)
    seg = next(l.strip() for l in pl.decode("utf-8", "replace").splitlines() if l.strip() and not l.startswith("#"))
    _, _ = http_req(urllib.parse.urljoin(media_url_full, seg))
    t_seg = (time.perf_counter() - t0) * 1000.0
    try: http_req(f"{base}/hlsv2/{job_id}/destroy", timeout=10)
    except Exception: pass
    return round(t_seg, 1)

def sample_top():
    out = subprocess.check_output(["top", "-bn2", "-d", "1", "-w", "120"], text=True)
    # Take second snapshot
    blocks = out.split("top - ")
    snap = blocks[-1] if len(blocks) > 1 else out
    res = {}
    for line in snap.splitlines():
        parts = line.split()
        if len(parts) >= 12 and parts[0].isdigit():
            comm = parts[11]
            if comm in ("node", "python3", "roku-rs", "stremio-rs", "ffmpeg"):
                if comm == "python3" and int(parts[0]) == os.getpid():
                    continue
                cpu = float(parts[8])
                # RES may have suffix or KiB
                res_s = parts[5]
                if res_s.endswith("g"): mb = float(res_s[:-1]) * 1024
                elif res_s.endswith("m"): mb = float(res_s[:-1])
                else: mb = float(res_s) / 1024.0
                cur = res.get(comm, {"cpu": 0.0, "rss_mb": 0.0, "n": 0})
                cur["cpu"] = round(cur["cpu"] + cpu, 1)
                cur["rss_mb"] = round(cur["rss_mb"] + mb, 1)
                cur["n"] += 1
                res[comm] = cur
    return res

def clear_torrent(base, is_node):
    try:
        http_req(f"{base}/{BBB_IH}/remove", timeout=15)
    except Exception:
        pass
    try:
        http_req(f"{base}/removeAll", method="POST", data=b"{}", headers={"Content-Type": "application/json"}, timeout=15)
    except Exception:
        pass
    if is_node:
        # Clear Node docker cache for BBB infohash if present
        subprocess.run(["docker", "exec", "stremio-server", "rm", "-rf", f"/root/.stremio-server/stremio-cache/{BBB_IH}"], stderr=subprocess.DEVNULL)
    else:
        shutil.rmtree("/var/lib/stremio-rs/torrents", ignore_errors=True)
        os.makedirs("/var/lib/stremio-rs/torrents", exist_ok=True)
    time.sleep(1.0)

def bench_torrent(base, is_node, runs=3):
    cold_create, warm_create, r0_ms, seek50_ms, tput_mbps = [], [], [], [], []
    for i in range(runs):
        clear_torrent(base, is_node)
        # 1. Cold /create
        t0 = time.perf_counter()
        http_req(f"{base}/{BBB_IH}/create", method="POST", data=b"{}", headers={"Content-Type": "application/json"}, timeout=60)
        cold_create.append(round((time.perf_counter() - t0) * 1000.0, 1))
        # 2. Warm /create
        t0 = time.perf_counter()
        http_req(f"{base}/{BBB_IH}/create", method="POST", data=b"{}", headers={"Content-Type": "application/json"}, timeout=30)
        warm_create.append(round((time.perf_counter() - t0) * 1000.0, 1))
        # 3. Range 0-65535
        t0 = time.perf_counter()
        _, b0 = http_req(f"{base}/{BBB_IH}/{BBB_IDX}", headers={"Range": "bytes=0-65535"}, timeout=60)
        r0_ms.append(round((time.perf_counter() - t0) * 1000.0, 1))
        assert len(b0) == 65536, f"expected 65536 got {len(b0)}"
        # 4. Mid-file seek (50 MiB)
        t0 = time.perf_counter()
        _, b50 = http_req(f"{base}/{BBB_IH}/{BBB_IDX}", headers={"Range": "bytes=52428800-52494335"}, timeout=60)
        seek50_ms.append(round((time.perf_counter() - t0) * 1000.0, 1))
        assert len(b50) == 65536, f"expected 65536 got {len(b50)}"
        # 5. Sustained throughput (only run once on run 0 or all 3 up to 60s; BBB is 276 MB so finishes fast on 2.5G Rogers!)
        # Measure full stream up to 60 s via curl
        t0 = time.perf_counter()
        p = subprocess.run(
            ["curl", "-s", "--max-time", "60", "-o", "/dev/null", "-w", "%{size_download} %{time_total}", f"{base}/{BBB_IH}/{BBB_IDX}"],
            capture_output=True, text=True
        )
        parts = p.stdout.strip().split()
        if len(parts) == 2 and float(parts[1]) > 0:
            mb = float(parts[0]) / (1024.0 * 1024.0)
            sec = float(parts[1])
            tput_mbps.append(round(mb / sec, 2))
        print(f"  [{'node' if is_node else 'rust'}] run {i+1}: cold={cold_create[-1]}ms warm={warm_create[-1]}ms r0={r0_ms[-1]}ms seek50={seek50_ms[-1]}ms tput={tput_mbps[-1] if tput_mbps else '?'}MB/s", flush=True)
    clear_torrent(base, is_node)
    return {
        "cold_create_med_ms": round(statistics.median(cold_create), 1),
        "warm_create_med_ms": round(statistics.median(warm_create), 1),
        "range0_med_ms": round(statistics.median(r0_ms), 1),
        "seek50m_med_ms": round(statistics.median(seek50_ms), 1),
        "tput_med_MBps": round(statistics.median(tput_mbps), 2) if tput_mbps else None,
        "runs": {"cold": cold_create, "warm": warm_create, "r0": r0_ms, "seek50": seek50_ms, "tput": tput_mbps},
    }

def main():
    srv = http.server.ThreadingHTTPServer(("0.0.0.0", MEDIA_PORT), RangeHandler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    u1080 = f"http://127.0.0.1:{MEDIA_PORT}/sample_1080p_hevc.mkv"
    u4k = f"http://127.0.0.1:{MEDIA_PORT}/sample_4k_hevc_truehd.mkv"
    out = {}

    print("=== (e) Concurrency: 2x and 3x simultaneous 1080p HEVC ===", flush=True)
    for n in (2, 3):
        meds = []
        for r in range(3):
            wait_no_ffmpeg()
            time.sleep(0.4)
            with concurrent.futures.ThreadPoolExecutor(max_workers=n) as ex:
                futs = [ex.submit(run_hlsv2_once, RS_FULL, u1080, f"rc{n}_{r}_{k}_{int(time.time())}") for k in range(n)]
                vals = [f.result() for f in futs]
            meds.append(max(vals))
        out[f"conc{n}_rust"] = {"median_ms": round(statistics.median(meds), 1), "runs_ms": meds}
        print(f"CONC{n}_RUST:", out[f"conc{n}_rust"], flush=True)

    # Check Node concurrency behavior explicitly
    wait_no_ffmpeg()
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
            futs = [ex.submit(run_hlsv2_once, NODE, u1080, f"nc2_{k}_{int(time.time())}") for k in range(2)]
            vals = [f.result() for f in futs]
        out["conc2_node"] = {"ok": True, "vals": vals}
    except Exception as e:
        out["conc2_node"] = {"ok": False, "error": str(e)}
    print("CONC2_NODE:", out["conc2_node"], flush=True)

    print("=== (f) Active CPU% & RSS under 4K transcode load ===", flush=True)
    for label, base in [("node", NODE), ("rust", RS_FULL)]:
        wait_no_ffmpeg()
        enc = urllib.parse.quote(u4k, safe="")
        jid = f"load_{label}_{int(time.time())}"
        http_req(f"{base}/hlsv2/{jid}/master.m3u8?mediaURL={enc}&maxAudioChannels=2&audioCodecs=aac")
        time.sleep(1.5)
        out[f"load_4k_{label}"] = sample_top()
        try: http_req(f"{base}/hlsv2/{jid}/destroy", timeout=10)
        except Exception: pass
        wait_no_ffmpeg()
        print(f"LOAD_4K_{label.upper()}:", json.dumps(out[f"load_4k_{label}"]), flush=True)

    print("=== (c) Torrent benchmark: Big Buck Bunny (3x each, cache cleared between runs) ===", flush=True)
    out["torrent_rust"] = bench_torrent(RS_FULL, is_node=False, runs=3)
    out["torrent_node"] = bench_torrent(NODE, is_node=True, runs=3)
    print("TORRENT_RUST:", json.dumps(out["torrent_rust"]), flush=True)
    print("TORRENT_NODE:", json.dumps(out["torrent_node"]), flush=True)

    srv.shutdown()
    with open(os.path.join(WORKDIR, "part2.json"), "w") as f:
        json.dump(out, f, indent=2)
    print("PART2_DONE", flush=True)

if __name__ == "__main__":
    main()
