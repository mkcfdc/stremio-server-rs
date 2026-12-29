#!/usr/bin/env python3
"""Compare converted-segment caching between two stremio-rs builds.

usage: bench/segment-cache.py <before-binary> <after-binary> [--runs 3] [--media file.mkv]

Generates a 10-minute 1080p HEVC + AC-3 clip unless --media is given.
Prints one JSON object per run and median results. Uses only local files.
"""
import argparse
import http.server
import json
import os
import re
import shutil
import socket
import statistics
import subprocess
import tempfile
import threading
import time
import urllib.parse
import urllib.request

CLK = os.sysconf("SC_CLK_TCK")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class RangeHandler(http.server.BaseHTTPRequestHandler):
    media = ""

    def log_message(self, *args):
        pass

    def do_HEAD(self):
        self.serve(False)

    def do_GET(self):
        self.serve(True)

    def serve(self, body):
        st = os.stat(self.media)
        size = st.st_size
        start, end = 0, size - 1
        m = re.fullmatch(r"bytes=(\d+)-(\d*)", self.headers.get("Range", ""))
        if m:
            start = int(m.group(1))
            if m.group(2):
                end = min(int(m.group(2)), size - 1)
        if start >= size:
            self.send_error(416)
            return
        self.send_response(206 if m else 200)
        self.send_header("Content-Type", "video/x-matroska")
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Length", str(end - start + 1))
        self.send_header("ETag", f'"{size}-{st.st_mtime_ns}"')
        if m:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        self.end_headers()
        if not body:
            return
        try:
            with open(self.media, "rb") as f:
                f.seek(start)
                left = end - start + 1
                while left > 0:
                    chunk = f.read(min(262144, left))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    left -= len(chunk)
        except (BrokenPipeError, ConnectionResetError):
            pass


def get(url):
    t0 = time.perf_counter()
    with urllib.request.urlopen(url, timeout=120) as r:
        data = r.read()
        if r.status != 200:
            raise RuntimeError(f"HTTP {r.status}")
    return data, (time.perf_counter() - t0) * 1000


def stat(pid):
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()
    except (FileNotFoundError, ProcessLookupError):
        return None


def cpu(pid):
    """CPU seconds of the server and all its current and reaped children."""
    for _ in range(2):
        main = stat(pid)
        if main is None:
            return 0.0
        total = sum(int(main[i]) for i in (11, 12, 13, 14))
        for entry in os.listdir("/proc"):
            if entry.isdigit():
                st = stat(entry)
                if st and int(st[1]) == pid and st[0] != "Z":
                    total += int(st[11]) + int(st[12])
        return total / CLK
    return 0.0


def run_once(binary, before, route, media_url, work):
    cache = tempfile.mkdtemp(prefix="cache-", dir=work)
    port = free_port()
    env = dict(os.environ)
    env.update({
        "STREMIO_RS_BIND": "127.0.0.1",
        "STREMIO_RS_PORT": str(port),
        "STREMIO_RS_CACHE": cache,
        "STREMIO_RS_UPSTREAM": "none",
        "STREMIO_RS_ENCODER": "libx264",
        "STREMIO_RS_SEGMENT_CACHE_MAX": "0" if before else "2G",
        "STREMIO_RS_TORRENTS": "0",
        "CASTING_DISABLED": "1",
    })
    log = open(os.path.join(work, "server.log"), "a")
    proc = subprocess.Popen([binary], env=env, stdout=log, stderr=log)
    base = f"http://127.0.0.1:{port}"
    q = urllib.parse.quote(media_url, safe="")
    counter = 0

    def open_playlist():
        nonlocal counter
        counter += 1
        jid = f"bench{counter}"
        if route == "roku":
            data, ms = get(f"{base}/roku.m3u8?url={q}")
            first = next(l for l in data.decode().splitlines() if l and not l.startswith("#"))
            prefix = f"{base}/" + first.rsplit("/", 1)[0]
            stop = f"{base}/stop"
        else:
            _, ms = get(f"{base}/hlsv2/{jid}/master.m3u8?mediaURL={q}")
            _, ms2 = get(f"{base}/hlsv2/{jid}/video0.m3u8?mediaURL={q}")
            ms += ms2
            prefix = f"{base}/hlsv2/{jid}"
            stop = f"{base}/hlsv2/{jid}/destroy"
        return (lambda n: get(f"{prefix}/seg{n}.ts")[1]), (lambda: get(stop)), ms

    try:
        for _ in range(100):
            try:
                get(base + "/health")
                break
            except OSError:
                time.sleep(0.1)
        res = {}
        seg, stop, res["cold_playlist_ms"] = open_playlist()
        for n in range(0, 30):
            seg(n)
            time.sleep(0.1)
        seg(150)
        for n in range(151, 155):
            seg(n)
        res["seek_back_same_job_ms"] = seg(5)
        stop()
        time.sleep(0.5)

        # Replay from the beginning after destroying the job.
        c0 = cpu(proc.pid)
        t0 = time.perf_counter()
        seg, stop, res["replay_playlist_ms"] = open_playlist()
        times = [seg(n) for n in range(0, 15)]
        res["replay_first_segment_ms"] = times[0]
        res["replay_total_ms"] = (time.perf_counter() - t0) * 1000
        res["replay_segment_median_ms"] = statistics.median(times)
        # Give an unthrottled encoder a fixed window so CPU is comparable.
        time.sleep(max(0.0, 5.0 - (time.perf_counter() - t0)))
        res["replay_cpu_s"] = cpu(proc.pid) - c0
        stop()
        time.sleep(0.5)

        # New job: jump forward to a converted middle position, then to an
        # unconverted position, then back to earlier converted segments.
        seg, stop, _ = open_playlist()
        res["new_job_seek_converted_ms"] = seg(152)
        seg(250)
        time.sleep(0.3)
        res["seek_back_after_far_seek_ms"] = seg(153)
        stop()
        return res
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        log.close()
        shutil.rmtree(cache, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("before")
    ap.add_argument("after")
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--media")
    args = ap.parse_args()
    with tempfile.TemporaryDirectory(prefix="segment-cache-bench-") as work:
        media = args.media
        if not media:
            media = os.path.join(work, "clip.mkv")
            subprocess.run([
                "ffmpeg", "-y", "-nostdin", "-loglevel", "error",
                "-f", "lavfi", "-i", "testsrc2=size=1920x1080:rate=24:duration=600",
                "-f", "lavfi", "-i", "sine=frequency=440:duration=600",
                "-c:v", "libx265", "-preset", "ultrafast",
                "-x265-params", "keyint=48:min-keyint=48",
                "-c:a", "ac3", "-ac", "6", media,
            ], check=True)
        media = os.path.abspath(media)
        RangeHandler.media = media
        handler = RangeHandler
        httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        media_url = f"http://127.0.0.1:{httpd.server_address[1]}/" + urllib.parse.quote(os.path.basename(media))
        results = {}
        try:
            for route in ("hlsv2", "roku"):
                for i in range(args.runs):
                    for label, binary in (("before", args.before), ("after", args.after)):
                        r = run_once(os.path.abspath(binary), label == "before", route, media_url, work)
                        results.setdefault((route, label), []).append(r)
                        print(json.dumps({"route": route, "build": label, "run": i + 1,
                                          **{k: round(v, 3) for k, v in r.items()}}), flush=True)
        finally:
            httpd.shutdown()
        for (route, label), rows in results.items():
            med = {k: round(statistics.median(r[k] for r in rows), 3) for k in rows[0]}
            print(json.dumps({"route": route, "build": label, "median": med}), flush=True)


if __name__ == "__main__":
    main()
