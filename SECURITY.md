# Security policy

## Supported versions

Only the latest release and the `main` branch receive security fixes.

## Reporting a vulnerability

Please do not open a public issue for security problems. Report them privately through GitHub's private vulnerability reporting on this repository ("Security" tab, "Report a vulnerability"), if enabled. Include the version or commit, steps to reproduce, and the impact. You should receive an acknowledgement within a few days.

## Deployment notes

- `stremio-rs` has **no authentication**. Anyone who can reach its port can use it, including starting torrents, conversions and proxied requests. Run it only on a trusted LAN, or behind a VPN or an authenticating reverse proxy. Do not expose it directly to the internet.
- The server fetches URLs supplied by clients (stream sources, subtitles, archives, `/proxy`). Treat it like any service that makes outbound requests on behalf of its users.

### `/proxy` policy

For compatibility with streaming server v4.23.0, `/proxy` and `/proxy/:opts/*rest` accept any `http://` or `https://` target by default (`STREMIO_RS_PROXY_POLICY=open`). On a shared or untrusted network this can be abused to reach other hosts.

To restrict it:

- `STREMIO_RS_PROXY_POLICY=block-private` blocks `localhost`, `.local`, loopback, RFC 1918 private ranges, link-local / cloud metadata (`169.254.169.254`), CGNAT (`100.64.0.0/10`), and IPv6 ULA/loopback targets, including after DNS resolution.
- `STREMIO_RS_PROXY_POLICY=allowlist` with `STREMIO_RS_PROXY_ALLOWLIST=example.com,cdn.example.org` allows only the listed hostnames and their subdomains.

Only `http` and `https` targets are accepted in every mode.

## Logging

Logs are structured and URLs are redacted, so stream URLs, tokens and API keys should not appear in logs. If you find a case where they do, please report it as above.
