#!/bin/sh
set -eu
[ -r /tmp/stremio-rs-health ] || exit 1
{ read -r port; read -r bind || true; } < /tmp/stremio-rs-health
case "$bind" in
  ""|0.0.0.0) host=127.0.0.1 ;;
  ::|\[::\]) host='[::1]' ;;
  \[*\]) host="$bind" ;;
  *:*) host="[$bind]" ;;
  *) host="$bind" ;;
esac
result="$(wget -q -T 4 -Y off -O - "http://$host:$port/health")"
[ "$result" = ok ]
