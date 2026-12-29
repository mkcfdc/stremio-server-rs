#!/bin/sh
set -eu

[ "$#" -gt 0 ] || set -- stremio-rs

fail() { echo "docker-entrypoint: $*" >&2; exit 1; }

# Map official image variables; non-empty STREMIO_RS_* values take precedence.
default_env() {
    name="$1"
    alternate="$2"
    fallback="$3"
    current="$(printenv "$name" || true)"
    [ -z "$current" ] || return 0
    value="$(printenv "$alternate" || true)"
    [ -n "$value" ] || value="$fallback"
    export "$name=$value"
}

service="$1"
case "$service" in
  stremio-rs|/usr/local/bin/stremio-rs) service=stremio-rs ;;
  *) service=other ;;
esac

if [ "$service" = stremio-rs ]; then
    default_env STREMIO_RS_PORT PORT 11470
    default_env STREMIO_RS_FFMPEG FFMPEG_BIN ffmpeg
    default_env STREMIO_RS_FFPROBE FFPROBE_BIN ffprobe
    [ "${STREMIO_DOCKER_INIT:-}" = 1 ] || {
        # Keep Rust data separate: startup cleanup removes stale Rust cache directories.
        # The official server's files in the same volume remain available for rollback.
        if [ -z "${STREMIO_RS_CACHE:-}" ]; then
            base="${APP_PATH:-/root/.stremio-server}"
            export STREMIO_RS_CACHE="${base%/}/stremio-rs"
            export STREMIO_DOCKER_MIGRATE=1
        fi
    }
    data="$STREMIO_RS_CACHE"
    health_port="$STREMIO_RS_PORT"
    health_bind="${STREMIO_RS_BIND:-0.0.0.0}"
else
    data=""
fi

if [ "$(id -u)" = 0 ]; then
    if [ -n "$data" ]; then
        case "$data" in
          /|/.|//) fail "refusing to use / as the data directory" ;;
          /*) ;;
          *) fail "data directory must be an absolute path" ;;
        esac
        [ ! -L "$data" ] || fail "refusing to use a symbolic link as the data directory"
        mkdir -p "$data"

        # Only grant traversal through directories leading to the mounted data.
        parent="$(dirname "$data")"
        if [ "$service" = stremio-rs ] && [ "${STREMIO_DOCKER_MIGRATE:-}" = 1 ]; then
            if [ ! "$(stat -c %u "$parent")" = 10001 ]; then
                chmod o+x "$parent"
            fi
        fi

        find "$data" -xdev \( ! -user 10001 -o ! -group 10001 \) -exec chown -h 10001:10001 {} +

        if [ "$service" = stremio-rs ] && [ ! -e "$data/settings.json" ]; then
            if [ "${STREMIO_DOCKER_MIGRATE:-}" = 1 ] || [ -n "${APP_PATH:-}${SETTINGS_PATH:-}" ]; then
                migrate=1
            else
                migrate=0
            fi
        else
            migrate=0
        fi
    fi

    # Grant the service user access to passed-through GPU render devices.
    if [ -d /dev/dri ]; then
        for dev in /dev/dri /dev/dri/*; do
            [ -e "$dev" ] || continue
            gid="$(stat -c %g "$dev")"
            [ "$gid" != 0 ] && [ "$gid" != 10001 ] || continue
            group="$(awk -F: -v g="$gid" '$3==g {print $1; exit}' /etc/group)"
            if [ -z "$group" ]; then
                group="stremio-gpu-$gid"
                addgroup -g "$gid" "$group"
            fi
            if ! awk -F: -v g="$gid" '$3==g {n=split($4,a,","); for(i=1;i<=n;i++) if(a[i]=="stremio") found=1} END{exit !found}' /etc/group; then
                addgroup stremio "$group"
            fi
        done
    fi
else
    migrate=0
    if [ "$service" = stremio-rs ] && [ ! -e "$data/settings.json" ]; then
        if [ "${STREMIO_DOCKER_MIGRATE:-}" = 1 ] || [ -n "${APP_PATH:-}${SETTINGS_PATH:-}" ]; then
            migrate=1
        fi
    fi
fi

if [ "$service" = stremio-rs ] && [ "$migrate" = 1 ]; then
    python3 - "$data" "${SETTINGS_PATH:-${APP_PATH:-/root/.stremio-server}}/server-settings.json" <<'PY'
import json, os, sys, tempfile

dest, source = sys.argv[1], sys.argv[2]
if os.path.exists(source):
    try:
        with open(source, encoding="utf-8") as f:
            settings = json.load(f)
        if not isinstance(settings, dict):
            raise ValueError("expected a JSON object")
    except (OSError, ValueError):
        print("docker-entrypoint: warning: could not import official server settings; original file left unchanged", file=sys.stderr)
    else:
        settings.pop("serverVersion", None)
        settings["appPath"] = dest
        settings["cacheRoot"] = dest
        settings["cacheRootsToClean"] = []
        os.makedirs(dest, exist_ok=True)
        fd, tmp = tempfile.mkstemp(prefix=".settings-", dir=dest)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(settings, f, indent=2)
            os.chmod(tmp, 0o644)
            if os.geteuid() == 0:
                os.chown(tmp, 10001, 10001)
            os.replace(tmp, os.path.join(dest, "settings.json"))
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)
        print("docker-entrypoint: imported settings from the official Stremio server", file=sys.stderr)
PY
fi

if [ "$(id -u)" = 0 ]; then
    export STREMIO_DOCKER_INIT=1
    exec su-exec stremio:stremio /usr/local/bin/docker-entrypoint.sh "$@"
fi

if [ -n "$data" ]; then
    mkdir -p "$data" 2>/dev/null || true
    [ -d "$data" ] && [ -w "$data" ] && [ -x "$data" ] || fail "data directory $data is not writable by uid $(id -u)"
    printf '%s\n%s\n' "$health_port" "$health_bind" > /tmp/stremio-rs-health
fi

if [ "$service" = stremio-rs ]; then
    prefix=STREMIO_RS
    selected="$(printenv "${prefix}_ENCODER" || true)"
    if [ -n "$selected" ]; then
        echo "docker-entrypoint: encoder=$selected (configured)" >&2
    else
        selected=libx264
        reason="no usable VAAPI render device"
        device="$(printenv "${prefix}_VAAPI_DEVICE" || true)"
        ff="$(printenv "${prefix}_FFMPEG" || true)"
        candidates="$device"
        if [ -z "$candidates" ]; then
            for dev in /dev/dri/renderD*; do
                [ -e "$dev" ] || continue
                candidates="$candidates $dev"
            done
        fi
        for dev in $candidates; do
            [ -e "$dev" ] || continue
            if timeout -k 1 5 "$ff" -nostdin -hide_banner -loglevel error \
                -init_hw_device "vaapi=va:$dev" -filter_hw_device va \
                -f lavfi -i 'testsrc2=size=320x240:rate=1' -frames:v 1 \
                -vf 'format=nv12,hwupload' -c:v h264_vaapi -f null - \
                >/dev/null 2>&1; then
                selected=h264_vaapi
                reason="VAAPI test encode passed on $dev"
                export "${prefix}_VAAPI_DEVICE=$dev"
                break
            fi
        done
        export "${prefix}_ENCODER=$selected"
        echo "docker-entrypoint: encoder=$selected (auto: $reason)" >&2
    fi
fi

exec "$@"
