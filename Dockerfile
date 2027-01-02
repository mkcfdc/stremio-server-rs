FROM rust:1-alpine AS builder
RUN apk add --no-cache musl-dev build-base cmake perl pkgconfig git
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/build/target,id=stremio-rs-target \
    set -eu; \
    arch="$(uname -m)"; \
    case "$arch" in \
      x86_64|aarch64) ;; \
      *) echo "Unsupported architecture: $arch" >&2; exit 1 ;; \
    esac; \
    target="$arch-unknown-linux-musl"; \
    cargo fetch --locked --target "$target"; \
    RUSTFLAGS="-C target-feature=+crt-static" cargo build --release --locked --offline --target "$target" --bins; \
    mkdir -p /out; \
    cp "target/$target/release/stremio-rs" /out/

# Minimal static ffmpeg/ffprobe: common decoders/demuxers/parsers, libx264 + AAC encoders,
# VAAPI (h264_vaapi, hwupload, scale_vaapi), HLS/MPEG-TS/MP4/Matroska muxers, HTTPS via OpenSSL.
FROM alpine:3.25 AS ffmpeg
ARG FFMPEG_VERSION=9.1
ARG X264_COMMIT=master
RUN apk add --no-cache meson ninja bash build-base nasm pkgconf linux-headers coreutils curl xz bzip2 \
    openssl-dev openssl-libs-static zlib-dev zlib-static libva-dev
WORKDIR /src
RUN set -eu; \
    curl -fsSL https://code.videolan.org/videolan/x264/-/archive/stable/x264-stable.tar.bz2 | tar xj; \
    cd x264-stable; \
    ./configure --prefix=/opt/ff --enable-static --disable-cli --disable-opencl --disable-avs --enable-pic >/dev/null; \
    make -j"$(nproc)" >/dev/null; make install >/dev/null
RUN set -eu; \
    curl -fsSL https://github.com/videolan/dav1d/archive/refs/tags/1.5.5.tar.gz | tar xz; \
    cd dav1d-1.5.5; \
    meson setup build --prefix=/opt/ff --default-library=static -Denable_tools=false -Denable_tests=false >/dev/null || meson setup build --prefix=/opt/ff --default-library=static; \
    ninja -C build >/dev/null; ninja -C build install >/dev/null
RUN set -eu; \
    curl -fsSL "https://ffmpeg.org/releases/ffmpeg-${FFMPEG_VERSION}.tar.xz" | tar xJ; \
    cd "ffmpeg-${FFMPEG_VERSION}"; \
    export PKG_CONFIG_PATH=/opt/ff/lib/pkgconfig; \
    ./configure --prefix=/opt/ffout \
      --pkg-config-flags=--static --extra-cflags="-I/opt/ff/include" --extra-ldflags="-L/opt/ff/lib" \
      --enable-static --disable-shared --enable-gpl --enable-version3 --enable-small \
      --enable-libx264 --enable-libdav1d --enable-openssl --enable-vaapi \
      --disable-everything --disable-autodetect --disable-doc --disable-debug --disable-ffplay \
      --disable-network \
      --enable-network --enable-protocol=file,http,https,tcp,tls,httpproxy,pipe,crypto \
      --enable-zlib \
      --enable-decoder=h264,hevc,av1,libdav1d,vp8,vp9,mpeg1video,mpeg2video,mpeg4,msmpeg4v1,msmpeg4v2,msmpeg4v3,vc1,wmv1,wmv2,wmv3,h263,theora,mjpeg,png,gif,webp,prores,dvvideo,flv,vp6,vp6f,rv40 \
      --enable-decoder=aac,aac_latm,ac3,eac3,dts,dca,truehd,mlp,flac,mp1,mp2,mp3,opus,vorbis,alac,wmav1,wmav2,wmapro,wmalossless,pcm_s16le,pcm_s16be,pcm_s24le,pcm_s32le,pcm_f32le,pcm_f64le,pcm_u8,pcm_s16le_planar,pcm_s24le_planar,pcm_bluray,pcm_dvd,adpcm_ms,nellymoser,cook,sipr,atrac3,atrac3p,mp3adu \
      --enable-decoder=subrip,srt,ass,ssa,webvtt,movtext,hdmv_pgs_subtitle,dvdsub,dvbsub,text \
      --enable-decoder=pgssub,dvdsub \
      --enable-parser=h264,hevc,av1,vp8,vp9,mpegvideo,mpeg4video,vc1,aac,aac_latm,ac3,dca,flac,opus,vorbis,mpegaudio,mlp,png,mjpeg \
      --enable-demuxer=mov,matroska,mpegts,mpegps,mpegvideo,avi,flv,asf,ogg,flac,aac,ac3,eac3,dts,mp3,wav,hls,concat,image2,srt,webvtt,ass,rm,wtv,mxf,dv,mjpeg,gif,png_pipe,data \
      --enable-encoder=libx264,aac,mjpeg,png,ass,srt,webvtt,pcm_s16le \
      --enable-encoder=h264_vaapi \
      --enable-muxer=hls,mpegts,mp4,mov,matroska,mjpeg,image2,ass,srt,webvtt,null,mp4,s16le \
      --enable-muxer=ipod \
      --enable-filter=scale,format,aformat,aresample,anull,null,hwupload,hwdownload,scale_vaapi,copy,null \
      --enable-bsf=h264_mp4toannexb,hevc_mp4toannexb,extract_extradata,aac_adtstoasc,null,dca_core,mjpeg2jpeg,dovi_rpu,dovi_split,hevc_metadata,av1_metadata \
      --enable-hwaccel=h264_vaapi,hevc_vaapi,vp9_vaapi,av1_vaapi,mpeg2_vaapi,vc1_vaapi \
      >/tmp/conf.log 2>&1 || { tail -40 /tmp/conf.log; exit 1; }; \
    make -j"$(nproc)" >/dev/null; \
    make install >/dev/null; \
    strip /opt/ffout/bin/ffmpeg /opt/ffout/bin/ffprobe; \
    ls -la /opt/ffout/bin /opt/ffout/lib

FROM alpine:3.25 AS tools
ARG SEVENZIP_VERSION=26.06
ARG SEVENZIP_FILE=2606
ADD https://github.com/yt-dlp/yt-dlp/releases/download/2026.12.12/yt-dlp /tmp/yt-dlp
RUN set -eu; \
    echo "64dc23fcd1838b1c085d20b4e60c63add7d8847f93348f58f28dc91ddf9a07cf  /tmp/yt-dlp" | sha256sum -c -; \
    case "$(uname -m)" in \
      x86_64) arch=x64; sum=2b539cf067b2ad48e1baa5093dbaa8818b73542d1222a0ffde9dc5f2922ea62e ;; \
      aarch64) arch=arm64; sum=edcc408aacce77da5223728f2eceb5e9f6dc713b8a9df934ad21e2a7f7560627 ;; \
      *) exit 1 ;; \
    esac; \
    mkdir -p /out/bin /out/licenses; \
    wget -q -O /tmp/7z.tar.xz "https://github.com/ip7z/7zip/releases/download/${SEVENZIP_VERSION}/7z${SEVENZIP_FILE}-linux-${arch}.tar.xz"; \
    echo "$sum  /tmp/7z.tar.xz" | sha256sum -c -; \
    tar -xJf /tmp/7z.tar.xz -C /tmp 2>/dev/null || { apk add --no-cache python3 >/dev/null; python3 -c 'import tarfile; tarfile.open("/tmp/7z.tar.xz").extractall("/tmp/7z", filter="data")'; }; \
    if [ -f /tmp/7zzs ]; then install -m 755 /tmp/7zzs /out/bin/7zz; else install -m 755 /tmp/7z/7zzs /out/bin/7zz; fi; \
    ln -s 7zz /out/bin/7z; \
    install -m 755 /tmp/yt-dlp /out/bin/yt-dlp; \
    cp /tmp/7z/License.txt /out/licenses/7-Zip-License.txt 2>/dev/null || cp /tmp/License.txt /out/licenses/7-Zip-License.txt

# Shared runtime: stremio-rs only (it serves /roku.m3u8 itself), minimal ffmpeg, 7-Zip, yt-dlp on a slim python3.
FROM alpine:3.25 AS runtime-base
ARG VERSION=0.3.0
ARG REVISION=unknown
LABEL org.opencontainers.image.title="stremio-server-rs" \
      org.opencontainers.image.description="Rust Stremio streaming server with Roku MPEG-TS HLS" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"

RUN set -eu; \
    apk add --no-cache ca-certificates su-exec tini python3 libva; \
    find /usr/lib/python3.14 -name "__pycache__" -type d -prune -exec rm -rf {} +; \
    rm -rf /usr/lib/python3.14/test /usr/lib/python3.14/idlelib /usr/lib/python3.14/tkinter \
           /usr/lib/python3.14/turtledemo /usr/lib/python3.14/ensurepip /usr/lib/python3.14/lib2to3 \
           /usr/lib/python3.14/pydoc_data /usr/lib/python3.14/config-3.14-*; \
    addgroup -g 10001 stremio; \
    adduser -D -H -u 10001 -G stremio -h /home/stremio -s /sbin/nologin stremio; \
    mkdir -p /home/stremio /root/.stremio-server/stremio-rs; \
    chown stremio:stremio /home/stremio /root/.stremio-server /root/.stremio-server/stremio-rs; \
    chmod 711 /root; \
    chmod 755 /root/.stremio-server

COPY --from=builder /out/stremio-rs /usr/local/bin/
COPY --from=ffmpeg /opt/ffout/bin/ffmpeg /opt/ffout/bin/ffprobe /usr/local/bin/
COPY --from=tools /out/bin/ /usr/local/bin/
COPY --from=tools /out/licenses/ /usr/share/licenses/7zip/
COPY docker/entrypoint.sh /usr/local/bin/docker-entrypoint.sh
COPY docker/healthcheck.sh /usr/local/bin/docker-healthcheck.sh
COPY docker/hostname.sh /usr/local/bin/hostname
RUN chmod 755 /usr/local/bin/docker-entrypoint.sh /usr/local/bin/docker-healthcheck.sh /usr/local/bin/hostname

ENV HOME=/home/stremio \
    STREMIO_RS_UPSTREAM=none \
    RUST_LOG=info \
    PYTHONDONTWRITEBYTECODE=1
WORKDIR /home/stremio
VOLUME ["/root/.stremio-server"]
EXPOSE 11470/tcp
EXPOSE 12470/tcp
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 CMD ["/usr/local/bin/docker-healthcheck.sh"]
STOPSIGNAL SIGTERM
ENTRYPOINT ["/sbin/tini", "--", "/usr/local/bin/docker-entrypoint.sh"]
CMD ["stremio-rs"]

# :gpu adds VAAPI drivers (Mesa gallium for AMD, Intel iHD for Gen8+).
FROM runtime-base AS gpu
RUN set -eu; \
    apk add --no-cache libva mesa-va-gallium; \
    if [ "$(uname -m)" = x86_64 ]; then apk add --no-cache intel-media-driver; fi
LABEL org.opencontainers.image.description="Rust Stremio streaming server with Roku MPEG-TS HLS and VAAPI GPU encoding"

# :latest / :mini, CPU only (libx264). Default target.
FROM runtime-base AS cpu
