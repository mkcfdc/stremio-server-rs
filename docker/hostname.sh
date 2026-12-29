#!/bin/sh
# BusyBox hostname does not support -I, which stremio-rs uses for /network-info.
if [ "$#" -eq 1 ] && [ "$1" = "-I" ]; then
    ip -o addr show 2>/dev/null | awk '$2 != "lo" && $2 !~ /^lo(:|$)/ {
        split($4, a, "/");
        if (a[1] !~ /^fe80:/) printf "%s ", a[1]
    } END { print "" }'
else
    exec /bin/hostname "$@"
fi
