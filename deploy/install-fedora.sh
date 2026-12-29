#!/usr/bin/env bash
# Install stremio-rs as a systemd service on Fedora (or another dnf-based Linux).
# Run as root from a checkout, or with a prebuilt ./stremio-rs binary next to this script
# or in the repository root.
#
#   sudo deploy/install-fedora.sh                  # build with cargo if available, else use ./stremio-rs
#   sudo ENCODER=h264_vaapi deploy/install-fedora.sh
#   sudo PORT=11470 OPEN_FIREWALL=1 deploy/install-fedora.sh   # also open the port in firewalld
#
# Does not change the firewall unless OPEN_FIREWALL=1.
set -euo pipefail

PORT="${PORT:-11470}"
ENCODER="${ENCODER:-auto}"
PREFIX=/opt/stremio-rs
UNIT=/etc/systemd/system/stremio-rs.service
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"

if [ "$(id -u)" -ne 0 ]; then
  echo "run as root" >&2
  exit 1
fi

echo "== packages"
dnf install -y ffmpeg >/dev/null 2>&1 || true
if ! command -v ffmpeg >/dev/null || ! command -v ffprobe >/dev/null; then
  echo "ffmpeg/ffprobe not found. On Fedora, RPM Fusion provides ffmpeg: sudo dnf install ffmpeg" >&2
  exit 1
fi

echo "== VAAPI check (optional; libx264 is used when VAAPI H.264 encoding is unavailable)"
if ! command -v vainfo >/dev/null; then
  dnf install -y libva-utils >/dev/null 2>&1 || true
fi
VA_OK=0
if command -v vainfo >/dev/null && [ -e /dev/dri/renderD128 ]; then
  if vainfo --display drm --device /dev/dri/renderD128 2>/dev/null | grep -q 'VAProfileH264.*VAEntrypointEncSlice\|VAEntrypointEncSlice.*H264'; then
    VA_OK=1
  fi
  # Some vainfo versions print the entrypoint on the following line; fall back to a looser check.
  if [ "$VA_OK" -eq 0 ] && vainfo --display drm --device /dev/dri/renderD128 2>/dev/null | grep -A3 VAProfileH264High | grep -q VAEntrypointEncSlice; then
    VA_OK=1
  fi
fi
if ! ffmpeg -hide_banner -encoders 2>/dev/null | grep -q h264_vaapi; then
  VA_OK=0
fi
if [ "$VA_OK" -eq 1 ]; then
  echo "VAAPI H.264 encode entrypoint found."
else
  echo "VAAPI H.264 encode entrypoint not found; stremio-rs will use libx264."
  echo "On Fedora, stock Mesa disables H.264/HEVC VA-API for some AMD GPUs; RPM Fusion's mesa-va-drivers-freeworld enables it."
fi

echo "== binary"
mkdir -p "$PREFIX"
if [ -x "$HERE/stremio-rs" ]; then
  install -m 755 "$HERE/stremio-rs" "$PREFIX/stremio-rs"
elif [ -x "$ROOT/stremio-rs" ]; then
  install -m 755 "$ROOT/stremio-rs" "$PREFIX/stremio-rs"
elif command -v cargo >/dev/null && [ -f "$ROOT/Cargo.toml" ]; then
  (cd "$ROOT" && cargo build --release --locked)
  install -m 755 "$ROOT/target/release/stremio-rs" "$PREFIX/stremio-rs"
else
  echo "no stremio-rs binary found and no cargo to build one" >&2
  exit 1
fi

echo "== data directory and service user"
id -u stremio-rs >/dev/null 2>&1 || useradd --system --home-dir /var/lib/stremio-rs --shell /sbin/nologin stremio-rs
mkdir -p /var/lib/stremio-rs
chown stremio-rs:stremio-rs /var/lib/stremio-rs
touch /var/lib/stremio-rs.log
chown stremio-rs:stremio-rs /var/lib/stremio-rs.log

echo "== service"
sed -e "s/^Environment=STREMIO_RS_PORT=.*/Environment=STREMIO_RS_PORT=$PORT/" \
    -e "s/^Environment=STREMIO_RS_ENCODER=.*/Environment=STREMIO_RS_ENCODER=$ENCODER/" \
    "$HERE/stremio-rs.service" > "$UNIT"
# Run as an unprivileged user and allow access to GPU render nodes when present.
sed -i "/^\[Service\]/a User=stremio-rs\nGroup=stremio-rs\nSupplementaryGroups=render video" "$UNIT"
chmod 644 "$UNIT"
systemctl daemon-reload
systemctl enable --now stremio-rs.service
sleep 1
systemctl --no-pager --lines=0 status stremio-rs.service || true

if [ "${OPEN_FIREWALL:-0}" = "1" ]; then
  echo "== firewalld: opening TCP $PORT"
  firewall-cmd --permanent --add-port="$PORT"/tcp
  firewall-cmd --reload
else
  echo "firewall not changed. To allow other devices to reach port $PORT: sudo firewall-cmd --permanent --add-port=$PORT/tcp && sudo firewall-cmd --reload"
fi

curl -fsS "http://127.0.0.1:$PORT/health" && echo " stremio-rs healthy"
