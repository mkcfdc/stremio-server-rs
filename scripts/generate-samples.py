#!/usr/bin/env python3
"""Regenerate the synthetic AV capability samples embedded in src/samples.rs.

Requires Python 3 and ffmpeg with the native aac and ac3 encoders and libx265.
Run from anywhere: python3 scripts/generate-samples.py
"""

import base64
import pathlib
import re
import subprocess
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
TARGET = ROOT / "src" / "samples.rs"

AUDIO = [
    "-f", "lavfi", "-i",
    "sine=frequency=440:sample_rate=44100:duration=0.1",
]
SAMPLES = {
    "aac-6chan.wav": AUDIO + [
        "-af", "pan=5.1|c0=c0|c1=c0|c2=c0|c3=c0|c4=c0|c5=c0",
        "-c:a", "aac", "-profile:a", "aac_low", "-b:a", "64k",
        "-f", "wav",
    ],
    "ac3-2chan.wav": [
        "-f", "lavfi", "-i",
        "sine=frequency=440:sample_rate=44100:duration=0.17",
        "-af", "aformat=channel_layouts=stereo",
        "-c:a", "ac3", "-b:a", "192k",
        "-f", "wav",
    ],
    "hevc.mkv": [
        "-f", "lavfi", "-i",
        "testsrc=size=1920x960:rate=25:duration=0.2",
        "-c:v", "libx265", "-preset", "medium", "-pix_fmt", "yuv420p",
        "-x265-params", "crf=45:keyint=25:bframes=0:pools=1:frame-threads=1:log-level=error:info=0",
        "-an", "-f", "matroska",
    ],
}


def main():
    source = TARGET.read_text()
    with tempfile.TemporaryDirectory() as tmp:
        for name, args in SAMPLES.items():
            output = pathlib.Path(tmp) / name
            subprocess.run(
                [
                    "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
                    *args, "-map_metadata", "-1",
                    "-fflags", "+bitexact", "-flags:a", "+bitexact",
                    "-flags:v", "+bitexact", str(output),
                ],
                check=True,
            )
            check = subprocess.run(
                [
                    "ffmpeg", "-hide_banner", "-loglevel", "error", "-xerror",
                    "-i", str(output), "-f", "null", "-",
                ],
                capture_output=True,
                text=True,
            )
            if check.returncode != 0 or check.stderr.strip():
                raise SystemExit(f"{name} failed to decode: {check.stderr}")
            data = output.read_bytes()
            encoded = base64.b64encode(data).decode("ascii")
            pattern = re.compile(
                r'(filename: "' + re.escape(name) + r'",\s*mime: "[^"]+",\s*b64: ")[^"]*(")'
            )
            source, count = pattern.subn(lambda m: m.group(1) + encoded + m.group(2), source)
            if count != 1:
                raise SystemExit(f"could not find unique sample entry for {name}")
            print(f"{name}: {len(data)} bytes")
    TARGET.write_text(source)


if __name__ == "__main__":
    main()
