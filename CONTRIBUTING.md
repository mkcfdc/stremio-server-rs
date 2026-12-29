# Contributing

Thanks for your interest in `stremio-server-rs`.

## Development

Requirements: Rust 1.85 or newer, `ffmpeg` and `ffprobe`. `7z`/`7zz` and `yt-dlp` are needed only for the archive and YouTube routes.

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
```

Please make sure all three pass before opening a pull request, and add tests for behaviour changes.

## Guidelines

- Keep changes focused and describe the user-visible effect in the pull request.
- Keep the HTTP API compatible with streaming server v4.23.0 unless a change is clearly documented.
- Do not commit secrets, API keys, stream URLs, add-on URLs, or media files you do not have the right to share. Use generated test media.
- Do not contribute code, binaries or assets copied from proprietary Stremio software.
- Keep logs free of URLs; use the existing redacting logger.

## License

By contributing, you agree that your contributions will be licensed under the MIT OR Apache-2.0 dual license, without additional terms.
