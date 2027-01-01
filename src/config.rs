//! Environment-based configuration, validation, and opt-in proxy security policy.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::PathBuf;

pub fn env_or(k: &str, d: &str) -> String {
    std::env::var(k)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| d.to_string())
}

/// Read `primary`, falling back to the legacy roku-rs variable `legacy`, then `d`.
pub fn env_or2(primary: &str, legacy: &str, d: &str) -> String {
    for k in [primary, legacy] {
        if let Ok(v) = std::env::var(k) {
            if !v.is_empty() {
                return v;
            }
        }
    }
    d.to_string()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProxyPolicy {
    /// Default: allow any HTTP(S) target (preserves Stremio v4.23.0 LAN compatibility).
    Open,
    /// Block loopback, RFC1918 private, link-local, metadata, and IPv6 ULA targets.
    BlockPrivate,
    /// Allow only targets whose host matches one of the configured suffixes/domains.
    Allowlist(Vec<String>),
}

impl ProxyPolicy {
    pub fn from_env() -> Self {
        let mode = env_or("STREMIO_RS_PROXY_POLICY", "open").to_ascii_lowercase();
        match mode.as_str() {
            "block-private" | "block_private" | "no-private" => Self::BlockPrivate,
            "allowlist" | "allow-list" => {
                let raw = env_or("STREMIO_RS_PROXY_ALLOWLIST", "");
                let list: Vec<String> = raw
                    .split(',')
                    .map(|s| s.trim().trim_start_matches('.').to_ascii_lowercase())
                    .filter(|s| !s.is_empty())
                    .collect();
                Self::Allowlist(list)
            }
            _ => Self::Open,
        }
    }

    pub async fn check_url(&self, raw: &str) -> Result<(), &'static str> {
        let parsed = url::Url::parse(raw).map_err(|_| "invalid proxy URL")?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err("proxy scheme must be http or https");
        }
        match self {
            Self::Open => Ok(()),
            Self::Allowlist(hosts) => {
                let host = parsed
                    .host_str()
                    .map(|h| h.trim_matches(['[', ']']).to_ascii_lowercase())
                    .ok_or("proxy target missing host")?;
                if hosts
                    .iter()
                    .any(|allowed| host == *allowed || host.ends_with(&format!(".{}", allowed)))
                {
                    Ok(())
                } else {
                    Err("proxy target host not in allowlist")
                }
            }
            Self::BlockPrivate => {
                let host = parsed
                    .host_str()
                    .map(|h| h.trim_matches(['[', ']']).to_ascii_lowercase())
                    .ok_or("proxy target missing host")?;
                if host == "localhost" || host.ends_with(".localhost") || host.ends_with(".local") {
                    return Err("proxy target blocked by policy");
                }
                if let Ok(ip) = host.parse::<IpAddr>() {
                    if is_non_public_ip(ip) {
                        return Err("proxy target IP blocked by policy");
                    }
                    return Ok(());
                }
                let port = parsed.port_or_known_default().unwrap_or(80);
                let addrs = tokio::net::lookup_host((host.as_str(), port))
                    .await
                    .map_err(|_| "proxy DNS resolution failed")?;
                let mut saw_any = false;
                for sa in addrs {
                    saw_any = true;
                    if is_non_public_ip(sa.ip()) {
                        return Err("proxy target resolved to private IP");
                    }
                }
                if !saw_any {
                    return Err("proxy DNS returned no addresses");
                }
                Ok(())
            }
        }
    }
}

pub fn is_non_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_non_public_v4(v4),
        IpAddr::V6(v6) => is_non_public_v6(v6),
    }
}

fn is_non_public_v4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_unspecified()
        || ip.is_multicast()
        || (o[0] == 100 && (o[1] & 0b1100_0000) == 64) // CGNAT 100.64.0.0/10
        || (o[0] == 192 && o[1] == 0 && o[2] == 0)
        || (o[0] == 198 && (o[1] == 18 || o[1] == 19))
}

fn is_non_public_v6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_non_public_v4(v4);
    }
    let seg0 = ip.segments()[0];
    ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        || (seg0 & 0xfe00) == 0xfc00 // fc00::/7 ULA
        || (seg0 & 0xffc0) == 0xfe80 // fe80::/10 link-local
}

pub const DEFAULT_NZB_MAX_BYTES: usize = 64 * 1024 * 1024;

pub fn parse_nzb_max_bytes(value: &str) -> usize {
    value
        .trim()
        .parse::<usize>()
        .ok()
        .filter(|n| *n > 0)
        .unwrap_or(DEFAULT_NZB_MAX_BYTES)
}

#[derive(Clone)]
pub struct Config {
    pub bind: String,
    pub port: u16,
    pub upstream: String,
    pub cache: PathBuf,
    pub ffmpeg: String,
    pub ffprobe: String,
    pub encoder: String,
    pub vaapi_device: String,
    pub hwdecode: String,
    pub preset: String,
    pub crf: String,
    pub max_width: u32,
    pub idle_sec: u64,
    pub max_transcodes: usize,
    pub max_body_bytes: usize,
    pub nzb_max_bytes: usize,
    pub proxy_policy: ProxyPolicy,
    /// Segment cache size cap in bytes; 0 disables the cache.
    pub segment_cache_max: u64,
    /// Segment cache TTL; zero means no time-based expiry.
    pub segment_cache_ttl: std::time::Duration,
    /// Serve /status and /metrics.
    pub metrics: bool,
    /// BIF thumbnail cache size cap in bytes; 0 disables BIF generation.
    pub bif_cache_max: u64,
    /// Interval between BIF scrub thumbnails in seconds (10..=30).
    pub bif_interval_secs: u64,
}

impl Config {
    pub fn from_env() -> Self {
        let port: u16 = env_or("STREMIO_RS_PORT", "11470")
            .parse()
            .ok()
            .filter(|&p| p > 0)
            .unwrap_or(11470);
        let encoder_raw =
            env_or2("STREMIO_RS_ENCODER", "ROKU_RS_ENCODER", "libx264").to_lowercase();
        let encoder = match encoder_raw.as_str() {
            "libx264" | "h264_vaapi" | "h264_amf" | "auto" => encoder_raw,
            other => {
                crate::util::log_warn(&format!(
                    "unknown encoder '{}', falling back to libx264",
                    other
                ));
                "libx264".to_string()
            }
        };
        let upstream = match std::env::var("STREMIO_RS_UPSTREAM") {
            Ok(v) if v.is_empty() || v.eq_ignore_ascii_case("none") => String::new(),
            Ok(v) => v.trim_end_matches('/').to_string(),
            Err(_) => String::new(),
        };
        Self {
            bind: env_or("STREMIO_RS_BIND", "0.0.0.0"),
            port,
            upstream,
            cache: PathBuf::from(env_or2(
                "STREMIO_RS_CACHE",
                "ROKU_RS_CACHE",
                "/var/lib/stremio-rs",
            )),
            ffmpeg: env_or2("STREMIO_RS_FFMPEG", "ROKU_RS_FFMPEG", "ffmpeg"),
            ffprobe: env_or2("STREMIO_RS_FFPROBE", "ROKU_RS_FFPROBE", "ffprobe"),
            encoder,
            vaapi_device: env_or2(
                "STREMIO_RS_VAAPI_DEVICE",
                "ROKU_RS_VAAPI_DEVICE",
                "/dev/dri/renderD128",
            ),
            hwdecode: env_or2("STREMIO_RS_HWDECODE", "ROKU_RS_HWDECODE", "auto").to_lowercase(),
            preset: env_or2("STREMIO_RS_PRESET", "ROKU_RS_PRESET", "ultrafast"),
            crf: env_or2("STREMIO_RS_CRF", "ROKU_RS_CRF", "23"),
            max_width: env_or2("STREMIO_RS_MAX_WIDTH", "ROKU_RS_MAX_WIDTH", "1280")
                .parse::<u32>()
                .unwrap_or(1280)
                .clamp(320, 3840),
            idle_sec: env_or2("STREMIO_RS_IDLE_SEC", "ROKU_RS_IDLE_SEC", "180")
                .parse::<u64>()
                .unwrap_or(180)
                .clamp(15, 86400),
            max_transcodes: env_or2("STREMIO_RS_MAX_TRANSCODES", "ROKU_RS_MAX_TRANSCODES", "4")
                .parse::<usize>()
                .unwrap_or(4)
                .clamp(1, 16),
            max_body_bytes: env_or("STREMIO_RS_MAX_BODY_BYTES", "2097152")
                .parse::<usize>()
                .unwrap_or(2 * 1024 * 1024)
                .clamp(64 * 1024, 32 * 1024 * 1024),
            nzb_max_bytes: parse_nzb_max_bytes(&env_or("STREMIO_RS_NZB_MAX_BYTES", "")),
            proxy_policy: ProxyPolicy::from_env(),
            metrics: crate::monitor::parse_enabled(&env_or("STREMIO_RS_METRICS", "1")),
            segment_cache_max: crate::hls::segcache::parse_size(&env_or(
                "STREMIO_RS_SEGMENT_CACHE_MAX",
                "5G",
            ))
            .unwrap_or(5 * 1024 * 1024 * 1024),
            segment_cache_ttl: crate::hls::segcache::parse_duration(&env_or(
                "STREMIO_RS_SEGMENT_CACHE_TTL",
                "24h",
            ))
            .unwrap_or(std::time::Duration::from_secs(86400)),
            bif_cache_max: crate::hls::segcache::parse_size(&env_or(
                "STREMIO_RS_BIF_CACHE_MAX",
                "512M",
            ))
            .unwrap_or(512 * 1024 * 1024),
            bif_interval_secs: env_or("STREMIO_RS_BIF_INTERVAL_SECS", "30")
                .parse::<u64>()
                .unwrap_or(20)
                .clamp(10, 30),
        }
    }
}
