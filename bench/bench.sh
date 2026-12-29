#!/bin/bash
# usage: bench.sh <label> <playlist-base-url> <source-url> <param-name> <seconds>
# Prints timings, codecs and CPU/RSS averages. Never prints the source URL.
LABEL=$1; BASE=$2; SRC=$3; PARAM=$4; RUN=${5:-40}
Q=$(python3 -c 'import urllib.parse,sys;print(urllib.parse.quote(sys.argv[1],safe=""))' "$SRC")
D=/tmp/bench-$LABEL; rm -rf $D; mkdir -p $D
now(){ date +%s.%N; }
T0=$(now)
code=$(curl -s -m 180 -o $D/pl.m3u8 -w '%{http_code}' "$BASE?$PARAM=$Q${EXTRA:-}")
T1=$(now)
SEG=$(grep -v '^#' $D/pl.m3u8 | head -1)
SURL=$(python3 - "$BASE" "$SEG" <<'PY2'
import sys, urllib.parse
print(urllib.parse.urljoin(sys.argv[1], sys.argv[2]))
PY2
)
scode=$(curl -s -m 60 -o $D/seg.ts -w '%{http_code}' "$SURL")
T2=$(now)
f(){ printf '%.2f' "$1"; }
echo "$LABEL playlist http=$code at $(f $(echo "$T1 - $T0" | bc))s; first segment http=$scode at $(f $(echo "$T2 - $T0" | bc))s; segments listed: $(grep -c EXTINF $D/pl.m3u8)"
echo "$LABEL playlist tags: $(grep -E 'EXT-X-(PLAYLIST-TYPE|MEDIA:|TARGETDURATION)' $D/pl.m3u8 | tr '\n' ' ')"
echo "$LABEL codecs: $(ffprobe -v error -show_entries stream=codec_type,codec_name,profile,width,height,channels -of csv=p=0 $D/seg.ts 2>&1 | tr '\n' ' ')"
echo "$LABEL first segment duration: $(ffprobe -v error -show_entries format=duration -of csv=p=0 $D/seg.ts 2>&1)"

clk=$(getconf CLK_TCK)
ticks() {
  local tot=0 u
  for p in $(pgrep -f "$1"); do
    [ -r /proc/$p/stat ] || continue
    u=$(awk '{print $14+$15}' /proc/$p/stat)
    tot=$((tot+u))
  done
  echo $tot
}
rss() {
  local tot=0 r
  for p in $(pgrep -f "$1"); do
    [ -r /proc/$p/status ] || continue
    r=$(awk '/VmRSS/{print $2}' /proc/$p/status); tot=$((tot+${r:-0}))
  done
  echo $tot
}
NODE='node server.js'
PY='python3 /opt/roku-hls-proxy.py'
RS='^/opt/roku-rs'
FF='ffmpeg'
sleep 3
pn=$(ticks "$NODE"); pp=$(ticks "$PY"); pr=$(ticks "$RS"); pf=$(ticks "$FF")
tp=$(now)
sn=0; sp=0; sr=0; sf=0; n=0; rn=0; rp=0; rr=0; rf=0
end=$(( $(date +%s) + RUN ))
while [ $(date +%s) -lt $end ]; do
  sleep 2
  cn=$(ticks "$NODE"); cp=$(ticks "$PY"); cr=$(ticks "$RS"); cf=$(ticks "$FF")
  tc=$(now); dt=$(echo "$tc - $tp" | bc)
  sn=$(echo "$sn + ($cn - $pn) / $clk / $dt * 100" | bc -l)
  sp=$(echo "$sp + ($cp - $pp) / $clk / $dt * 100" | bc -l)
  sr=$(echo "$sr + ($cr - $pr) / $clk / $dt * 100" | bc -l)
  sf=$(echo "$sf + ($cf - $pf) / $clk / $dt * 100" | bc -l)
  pn=$cn; pp=$cp; pr=$cr; pf=$cf; tp=$tc
  rn=$((rn + $(rss "$NODE"))); rp=$((rp + $(rss "$PY"))); rr=$((rr + $(rss "$RS"))); rf=$((rf + $(rss "$FF")))
  n=$((n+1))
done
g(){ echo "$1/$n" | bc -l | xargs printf '%.1f'; }
m(){ echo "$1/$n/1024" | bc -l | xargs printf '%.1f'; }
echo "$LABEL steady avg CPU% over ~${RUN}s ($n samples): node=$(g $sn) helper-py=$(g $sp) roku-rs=$(g $sr) ffmpeg-all=$(g $sf)"
echo "$LABEL avg RSS MiB: node=$(m $rn) helper-py=$(m $rp) roku-rs=$(m $rr) ffmpeg-all=$(m $rf)"
echo "$LABEL ffmpeg procs:"; ps -eo pid,rss,args | grep ffmpeg | grep -v grep | sed -E 's#https?://[^ ]+#<url>#g' | awk '{printf "  pid=%s rss=%.1fMiB %s\n", $1, $2/1024, $3}'
echo "$LABEL docker stats: $(docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}')"
