//! HTTPS listener (the official server's port 12470) and the Stremio
//! certificate flow behind /get-https.
//!
//! The official server.js serves the same app over TLS on 12470 and, on
//! GET /get-https?authKey=&ipAddress=, asks
//! https://api.strem.io/api/certificateGet for a certificate. The reply's
//! result.certificate is a JSON string whose commonName is
//! *.<id>.stremio.rocks; the domain returned to the client is
//! <ip-with-dashes>.<id>.stremio.rocks, which resolves to that IP. The
//! certificate and key (base64-encoded PEM) are cached in httpsCert.json.
//!
//! Here the certificate is cached in the cache directory, reloaded at startup and
//! renewed automatically before it expires. The authKey from the request is
//! only forwarded to the certificate API: it is never logged or written to disk.
//! STREMIO_RS_TLS_CERT / STREMIO_RS_TLS_KEY replace the Stremio certificate
//! with a user-supplied one (for example from Tailscale or a personal domain).

use crate::{log, util::log_warn, Shared};
use axum::{
    extract::{RawQuery, State as AxState},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use base64::Engine;
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use std::{
    net::Ipv4Addr,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

pub const CERT_FILE: &str = "httpsCert.json";
pub const DEFAULT_CERT_ENDPOINT: &str = "https://api.strem.io/api/certificateGet";
/// Renew a cached Stremio certificate this long before it expires.
const RENEW_BEFORE: Duration = Duration::from_secs(14 * 86400);
const RENEW_CHECK_INTERVAL: Duration = Duration::from_secs(6 * 3600);
const RETRY_INTERVAL: Duration = Duration::from_secs(3600);

/// Request extension marking connections accepted on the HTTPS listener.
#[derive(Clone, Copy, Debug)]
pub struct SecureTransport;

#[derive(Clone, Debug)]
pub struct TlsConfig {
    pub enabled: bool,
    pub port: u16,
    /// User-supplied certificate chain and key (both set or both unset).
    pub user_cert: Option<(PathBuf, PathBuf)>,
    pub cert_endpoint: String,
}

impl TlsConfig {
    pub fn from_env() -> Self {
        use crate::config::env_or;
        let off = |v: String| {
            matches!(
                v.to_ascii_lowercase().as_str(),
                "0" | "false" | "off" | "no"
            )
        };
        let mut enabled = !off(env_or("STREMIO_RS_HTTPS", "1"));
        if std::env::var("NO_HTTPS_SERVER")
            .map(|v| !v.is_empty() && v != "0")
            .unwrap_or(false)
        {
            enabled = false;
        }
        let port = env_or("STREMIO_RS_HTTPS_PORT", "12470")
            .parse::<u16>()
            .ok()
            .filter(|&p| p > 0)
            .unwrap_or(12470);
        let cert = env_or("STREMIO_RS_TLS_CERT", "");
        let key = env_or("STREMIO_RS_TLS_KEY", "");
        let user_cert = match (cert.is_empty(), key.is_empty()) {
            (true, true) => None,
            (false, false) => Some((PathBuf::from(cert), PathBuf::from(key))),
            _ => {
                log_warn("HTTPS: STREMIO_RS_TLS_CERT and STREMIO_RS_TLS_KEY must both be set; ignoring the one that is set");
                None
            }
        };
        Self {
            enabled,
            port,
            user_cert,
            cert_endpoint: env_or("STREMIO_RS_HTTPS_CERT_ENDPOINT", DEFAULT_CERT_ENDPOINT),
        }
    }
}

/// Certificate cached on disk. Field names match the official httpsCert.json.
#[derive(Clone)]
pub struct StoredCert {
    pub domain: String,
    pub key: String,
    pub cert: String,
    pub not_before: String,
    pub not_after: String,
    /// IP the certificate was requested for (added by stremio-rs; used for renewal).
    pub ip_address: Option<String>,
}

impl StoredCert {
    fn from_json(txt: &str) -> Option<Self> {
        let v: serde_json::Value = serde_json::from_str(txt).ok()?;
        let f = |k: &str| v.get(k).and_then(|x| x.as_str()).map(|x| x.to_string());
        Some(Self {
            domain: f("domain")?,
            key: f("key")?,
            cert: f("cert")?,
            not_before: f("notBefore")?,
            not_after: f("notAfter")?,
            ip_address: f("ipAddress"),
        })
    }

    fn to_json(&self) -> String {
        let mut v = serde_json::json!({
            "domain": self.domain,
            "key": self.key,
            "cert": self.cert,
            "notBefore": self.not_before,
            "notAfter": self.not_after,
        });
        if let Some(ip) = &self.ip_address {
            v["ipAddress"] = serde_json::Value::String(ip.clone());
        }
        v.to_string()
    }
}

impl std::fmt::Debug for StoredCert {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never print key material.
        f.debug_struct("StoredCert")
            .field("domain", &self.domain)
            .field("not_after", &self.not_after)
            .finish()
    }
}

#[derive(Debug, Default)]
struct CertResolver {
    current: RwLock<Option<Arc<CertifiedKey>>>,
    expires_at: std::sync::atomic::AtomicU64,
    // 0 = starting/stopped, 1 = listening, 2 = failed
    listener: std::sync::atomic::AtomicU8,
    domain: RwLock<Option<String>>,
    port: std::sync::atomic::AtomicU16,
}

impl ResolvesServerCert for CertResolver {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        self.current.read().ok().and_then(|g| g.clone())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    None,
    Stremio,
    User,
}

pub struct TlsManager {
    pub cfg: TlsConfig,
    resolver: Arc<CertResolver>,
    state: tokio::sync::Mutex<State>,
    /// Serializes certificate requests so concurrent calls share one fetch.
    fetch_lock: tokio::sync::Mutex<()>,
    cache_dir: PathBuf,
}

#[derive(Debug)]
struct State {
    source: Source,
    stored: Option<StoredCert>,
    user_domain: Option<String>,
    listening_port: Option<u16>,
}

impl TlsManager {
    pub fn new(cfg: TlsConfig, cache_dir: PathBuf) -> Self {
        Self {
            cfg,
            resolver: Arc::new(CertResolver::default()),
            state: tokio::sync::Mutex::new(State {
                source: Source::None,
                stored: None,
                user_domain: None,
                listening_port: None,
            }),
            fetch_lock: tokio::sync::Mutex::new(()),
            cache_dir,
        }
    }

    fn cert_path(&self) -> PathBuf {
        self.cache_dir.join(CERT_FILE)
    }

    /// Load the user certificate or the cached Stremio certificate.
    pub async fn load_initial(&self) {
        if let Some((cert, key)) = &self.cfg.user_cert {
            match load_user_cert(cert, key) {
                Ok((ck, domain)) => {
                    self.set_key(ck, domain.as_deref());
                    let mut st = self.state.lock().await;
                    st.source = Source::User;
                    st.user_domain = domain.clone();
                    log(&format!(
                        "HTTPS: using user-supplied certificate{}",
                        domain.map(|d| format!(" for {}", d)).unwrap_or_default()
                    ));
                }
                Err(e) => log_warn(&format!("HTTPS: cannot load user certificate: {}", e)),
            }
            return;
        }
        let mut candidates = vec![self.cert_path()];
        if let Some(parent) = self.cache_dir.parent() {
            // Certificate left by the official server in the same data volume.
            candidates.push(parent.join(CERT_FILE));
        }
        for path in candidates {
            let Ok(txt) = tokio::fs::read_to_string(&path).await else {
                continue;
            };
            let Some(stored) = StoredCert::from_json(&txt) else {
                continue;
            };
            if !dates_valid(&stored, now_secs()) {
                log("HTTPS: cached certificate is expired or not yet valid");
                let mut st = self.state.lock().await;
                if st.stored.is_none() {
                    st.stored = Some(stored);
                }
                continue;
            }
            match certified_key(stored.cert.as_bytes(), stored.key.as_bytes()) {
                Ok(ck) => {
                    self.set_key(ck, Some(&stored.domain));
                    let mut st = self.state.lock().await;
                    st.source = Source::Stremio;
                    st.stored = Some(stored.clone());
                    log(&format!(
                        "HTTPS: loaded cached certificate for {}",
                        stored.domain
                    ));
                    return;
                }
                Err(e) => log_warn(&format!("HTTPS: cached certificate unusable: {}", e)),
            }
        }
    }

    fn address_for(&self, domain: &str) -> Option<String> {
        if !self.cfg.enabled || domain.is_empty() || domain.starts_with('*') {
            return None;
        }
        if !domain
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'.' || c == b'-' || c == b'_')
        {
            return None;
        }
        let actual = self
            .resolver
            .port
            .load(std::sync::atomic::Ordering::Relaxed);
        let port = if actual != 0 { actual } else { self.cfg.port };
        Some(format!("https://{}:{}", domain, port))
    }

    fn log_address(&self) {
        let domain = self.resolver.domain.read().ok().and_then(|d| d.clone());
        if let Some(url) = domain.as_deref().and_then(|d| self.address_for(d)) {
            crate::util::log_https_address(&url);
        }
    }

    fn set_key(&self, ck: CertifiedKey, domain: Option<&str>) {
        let expiry = ck
            .end_entity_cert()
            .ok()
            .and_then(|c| cert_not_after(c.as_ref()))
            .unwrap_or(0);
        if let Ok(mut g) = self.resolver.current.write() {
            *g = Some(Arc::new(ck));
            if let Ok(mut d) = self.resolver.domain.write() {
                *d = domain.map(str::to_string);
            }
            self.resolver
                .expires_at
                .store(expiry, std::sync::atomic::Ordering::Relaxed);
        }
    }

    pub(crate) fn monitor_summary(&self) -> crate::monitor::HttpsSummary {
        use std::sync::atomic::Ordering::Relaxed;
        let r = &self.resolver;
        let listener = r.listener.load(Relaxed);
        let listening = listener == 1;
        let (has_cert, expires_at) = r
            .current
            .try_read()
            .map(|g| (g.is_some(), r.expires_at.load(Relaxed)))
            .unwrap_or_else(|_| {
                let e = r.expires_at.load(Relaxed);
                (e > 0, e)
            });
        let state = if !self.cfg.enabled {
            "disabled"
        } else if listener == 2 {
            "error"
        } else if !listening {
            "starting"
        } else if !has_cert {
            "waiting_for_certificate"
        } else if expires_at > 0 && now_secs() > expires_at {
            "expired"
        } else {
            "active"
        };
        let url = if listening && has_cert {
            r.domain
                .try_read()
                .ok()
                .and_then(|d| d.as_deref().and_then(|d| self.address_for(d)))
        } else {
            None
        };
        crate::monitor::HttpsSummary {
            state,
            enabled: self.cfg.enabled,
            listening,
            expires_at,
            url,
        }
    }

    pub async fn set_listening_port(&self, port: Option<u16>) {
        if let Some(p) = port {
            self.resolver
                .port
                .store(p, std::sync::atomic::Ordering::Relaxed);
        }
        self.resolver.listener.store(
            u8::from(port.is_some()),
            std::sync::atomic::Ordering::Relaxed,
        );
        self.state.lock().await.listening_port = port;
    }

    pub fn server_config(&self) -> rustls::ServerConfig {
        #[allow(deprecated)]
        let mut cfg = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_cert_resolver(self.resolver.clone());
        cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        cfg
    }

    fn listener_failed(&self) {
        self.resolver
            .listener
            .store(2, std::sync::atomic::Ordering::Relaxed);
        crate::monitor::https_error();
    }

    /// Fetch a new certificate from the Stremio API, cache it and activate it.
    async fn fetch(
        &self,
        app: &Shared,
        ip: Ipv4Addr,
        auth_key: Option<&str>,
    ) -> Result<StoredCert, String> {
        let result = self.fetch_inner(app, ip, auth_key).await;
        if result.is_err() {
            crate::monitor::https_error();
        }
        result
    }

    async fn fetch_inner(
        &self,
        app: &Shared,
        ip: Ipv4Addr,
        auth_key: Option<&str>,
    ) -> Result<StoredCert, String> {
        let mut body = serde_json::json!({ "ipAddress": ip.to_string() });
        if let Some(k) = auth_key.filter(|k| !k.is_empty()) {
            body["authKey"] = serde_json::Value::String(k.to_string());
        }
        let resp = app
            .client
            .post(&self.cfg.cert_endpoint)
            .header("content-type", "application/json")
            .timeout(Duration::from_secs(30))
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| {
                format!(
                    "certificate API request failed: {}",
                    crate::util::redact_urls(&e.to_string())
                )
            })?;
        if !resp.status().is_success() {
            return Err(format!(
                "certificate API returned HTTP {}",
                resp.status().as_u16()
            ));
        }
        let bytes = resp
            .bytes()
            .await
            .map_err(|_| "certificate API response unreadable".to_string())?;
        let mut stored = parse_api_response(&bytes, ip)?;
        if !dates_valid(&stored, now_secs()) {
            return Err("certificate is expired or not yet valid".into());
        }
        let ck = certified_key(stored.cert.as_bytes(), stored.key.as_bytes())?;
        stored.ip_address = Some(ip.to_string());
        self.save(&stored).await;
        let mut st = self.state.lock().await;
        if st.source != Source::User {
            self.set_key(ck, Some(&stored.domain));
            st.source = Source::Stremio;
            // The listener may not be up yet; startup then logs the address.
            if self
                .resolver
                .listener
                .load(std::sync::atomic::Ordering::Relaxed)
                == 1
            {
                self.log_address();
            }
        }
        st.stored = Some(stored.clone());
        Ok(stored)
    }

    async fn save(&self, stored: &StoredCert) {
        let txt = stored.to_json();
        let path = self.cert_path();
        let tmp = path.with_extension("json.tmp");
        let write = async {
            tokio::fs::write(&tmp, txt.as_bytes()).await?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ =
                    tokio::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600)).await;
            }
            tokio::fs::rename(&tmp, &path).await
        };
        if let Err(e) = write.await {
            log_warn(&format!("HTTPS: could not cache certificate: {}", e));
        }
    }

    fn fresh_for(stored: &StoredCert, ip: Ipv4Addr, now: u64) -> bool {
        let fresh = parse_rfc3339(&stored.not_after)
            .map(|na| now + RENEW_BEFORE.as_secs() < na)
            .unwrap_or(false);
        fresh && dates_valid(stored, now) && stored_ip(stored) == Some(ip)
    }

    /// Background renewal of the cached Stremio certificate.
    pub async fn renewal_loop(self: Arc<Self>, app: Shared) {
        if self.cfg.user_cert.is_some() {
            return;
        }
        loop {
            let wait = {
                let _guard = self.fetch_lock.lock().await;
                let (stored, source) = {
                    let st = self.state.lock().await;
                    (st.stored.clone(), st.source)
                };
                match stored {
                    Some(s) if source != Source::User => {
                        let now = now_secs();
                        let due = parse_rfc3339(&s.not_after)
                            .map(|na| now + RENEW_BEFORE.as_secs() >= na)
                            .unwrap_or(true);
                        if !due {
                            RENEW_CHECK_INTERVAL
                        } else if let Some(ip) = stored_ip(&s) {
                            match self.fetch(&app, ip, None).await {
                                Ok(n) => {
                                    log(&format!(
                                        "HTTPS: renewed certificate for {} (valid until {})",
                                        n.domain, n.not_after
                                    ));
                                    RENEW_CHECK_INTERVAL
                                }
                                Err(e) => {
                                    log_warn(&format!("HTTPS: certificate renewal failed: {}", e));
                                    RETRY_INTERVAL
                                }
                            }
                        } else {
                            RENEW_CHECK_INTERVAL
                        }
                    }
                    _ => RENEW_CHECK_INTERVAL,
                }
            };
            tokio::time::sleep(wait).await;
        }
    }
}

fn stored_ip(s: &StoredCert) -> Option<Ipv4Addr> {
    if let Some(ip) = s.ip_address.as_deref().and_then(|v| v.parse().ok()) {
        return Some(ip);
    }
    // Official files only carry the domain: "<a>-<b>-<c>-<d>.<id>.stremio.rocks".
    let first = s.domain.split('.').next()?;
    first.replace('-', ".").parse().ok()
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Parse YYYY-MM-DDTHH:MM:SS(.fff)?Z (the API format) into Unix seconds.
pub fn parse_rfc3339(s: &str) -> Option<u64> {
    let s = s.trim();
    let b = s.as_bytes();
    if b.len() < 20
        || b[4] != b'-'
        || b[7] != b'-'
        || b[10] != b'T'
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let n = |a: usize, z: usize| s.get(a..z)?.parse::<i64>().ok();
    let (y, mo, d) = (n(0, 4)?, n(5, 7)?, n(8, 10)?);
    let (h, mi, se) = (n(11, 13)?, n(14, 16)?, n(17, 19)?);
    let rest = &s[19..];
    let rest = if let Some(frac) = rest.strip_prefix('.') {
        let end = frac.find(|c: char| !c.is_ascii_digit())?;
        &frac[end..]
    } else {
        rest
    };
    if rest != "Z"
        || !(1..=12).contains(&mo)
        || !(1..=31).contains(&d)
        || h > 23
        || mi > 59
        || se > 60
    {
        return None;
    }
    // Days from civil (Howard Hinnant).
    let y2 = if mo <= 2 { y - 1 } else { y };
    let era = y2.div_euclid(400);
    let yoe = y2 - era * 400;
    let mp = (mo + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe - 719468;
    let secs = days * 86400 + h * 3600 + mi * 60 + se;
    u64::try_from(secs).ok()
}

fn dates_valid(s: &StoredCert, now: u64) -> bool {
    match (parse_rfc3339(&s.not_before), parse_rfc3339(&s.not_after)) {
        (Some(nb), Some(na)) => now >= nb && now <= na,
        _ => false,
    }
}

/// Build the stored certificate from the certificate API reply.
pub fn parse_api_response(bytes: &[u8], ip: Ipv4Addr) -> Result<StoredCert, String> {
    let json: serde_json::Value = serde_json::from_slice(bytes)
        .map_err(|_| "certificate API reply is not JSON".to_string())?;
    let cert_str = json
        .get("result")
        .and_then(|r| r.get("certificate"))
        .and_then(|c| c.as_str())
        .ok_or_else(|| {
            let msg = json
                .get("error")
                .and_then(|e| e.get("message"))
                .and_then(|m| m.as_str())
                .unwrap_or("no certificate in reply");
            format!("certificate API: {}", msg)
        })?;
    let cert: serde_json::Value = serde_json::from_str(cert_str)
        .map_err(|_| "certificate payload is not JSON".to_string())?;
    let common_name = cert
        .get("commonName")
        .and_then(|c| c.as_str())
        .ok_or("certificate payload has no commonName")?;
    let contents = cert
        .get("contents")
        .ok_or("certificate payload has no contents")?;
    let field = |k: &str| {
        contents
            .get(k)
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .ok_or_else(|| format!("certificate payload has no {}", k))
    };
    let decode = |k: &str| -> Result<String, String> {
        let raw = field(k)?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(raw.trim())
            .map_err(|_| format!("{} is not base64", k))?;
        String::from_utf8(bytes).map_err(|_| format!("{} is not PEM text", k))
    };
    let suffix = common_name.replace('*', "");
    if !suffix.starts_with('.') || suffix.len() < 3 {
        return Err("unexpected certificate commonName".into());
    }
    Ok(StoredCert {
        domain: format!("{}{}", ip.to_string().replace('.', "-"), suffix),
        key: decode("PrivateKey")?,
        cert: decode("Certificate")?,
        not_before: field("NotBefore")?,
        not_after: field("NotAfter")?,
        ip_address: Some(ip.to_string()),
    })
}

fn certified_key(cert_pem: &[u8], key_pem: &[u8]) -> Result<CertifiedKey, String> {
    let certs = CertificateDer::pem_slice_iter(cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "certificate PEM is invalid".to_string())?;
    if certs.is_empty() {
        return Err("no certificate found in PEM".into());
    }
    let key = PrivateKeyDer::from_pem_slice(key_pem)
        .map_err(|_| "private key PEM is invalid".to_string())?;
    let signing = rustls::crypto::ring::sign::any_supported_type(&key)
        .map_err(|_| "private key type is not supported".to_string())?;
    let ck = CertifiedKey::new(certs, signing);
    ck.keys_match()
        .map_err(|_| "private key does not match certificate".to_string())?;
    Ok(ck)
}

fn load_user_cert(cert: &Path, key: &Path) -> Result<(CertifiedKey, Option<String>), String> {
    let cert_pem =
        std::fs::read(cert).map_err(|e| format!("cannot read certificate file: {}", e.kind()))?;
    let key_pem = std::fs::read(key).map_err(|e| format!("cannot read key file: {}", e.kind()))?;
    let ck = certified_key(&cert_pem, &key_pem)?;
    let domain = ck
        .end_entity_cert()
        .ok()
        .and_then(|c| cert_dns_name(c.as_ref()));
    Ok((ck, domain))
}

// ---------- minimal DER reader for the certificate's DNS name ----------

/// Returns (tag, content start, content end, next position).
fn der_tlv(b: &[u8], pos: usize) -> Option<(u8, usize, usize, usize)> {
    let tag = *b.get(pos)?;
    let first = *b.get(pos + 1)?;
    let (len, hdr) = if first < 0x80 {
        (first as usize, 2)
    } else {
        let n = (first & 0x7f) as usize;
        if n == 0 || n > 4 {
            return None;
        }
        let mut len = 0usize;
        for i in 0..n {
            len = (len << 8) | *b.get(pos + 2 + i)? as usize;
        }
        (len, 2 + n)
    };
    let start = pos + hdr;
    let end = start.checked_add(len)?;
    if end > b.len() {
        return None;
    }
    Some((tag, start, end, end))
}

fn der_children(b: &[u8], start: usize, end: usize) -> Vec<(u8, usize, usize)> {
    let mut out = Vec::new();
    let mut pos = start;
    while pos < end {
        match der_tlv(b, pos) {
            Some((tag, s, e, next)) if next <= end => {
                out.push((tag, s, e));
                pos = next;
            }
            _ => break,
        }
    }
    out
}

/// First DNS subjectAltName, else the subject common name. Wildcards are skipped.
pub fn cert_dns_name(der: &[u8]) -> Option<String> {
    // Certificate ::= SEQUENCE { tbsCertificate, signatureAlgorithm, signature }
    let (_, cs, ce, _) = der_tlv(der, 0)?;
    let tbs = der_children(der, cs, ce)
        .into_iter()
        .find(|c| c.0 == 0x30)?;
    let fields = der_children(der, tbs.1, tbs.2);
    // Optional [0] version, serial, signature, issuer, validity, subject, spki, ..., [3] extensions
    let subject_idx = if fields.first().map(|f| f.0) == Some(0xa0) {
        5
    } else {
        4
    };
    let mut san = None;
    let mut cn = None;
    for f in &fields {
        if f.0 == 0xa3 {
            let exts = der_children(der, f.1, f.2);
            let Some(list) = exts.first() else { continue };
            for ext in der_children(der, list.1, list.2) {
                let parts = der_children(der, ext.1, ext.2);
                let is_san = parts
                    .first()
                    .map(|p| p.0 == 0x06 && der[p.1..p.2] == [0x55, 0x1d, 0x11])
                    .unwrap_or(false);
                if !is_san {
                    continue;
                }
                let Some(oct) = parts.iter().find(|p| p.0 == 0x04) else {
                    continue;
                };
                let Some(seq) = der_tlv(der, oct.1) else {
                    continue;
                };
                for (tag, s, e) in der_children(der, seq.1, seq.2) {
                    if tag == 0x82 {
                        let name = String::from_utf8_lossy(&der[s..e]).to_string();
                        if !name.starts_with('*') {
                            san = Some(name);
                            break;
                        }
                    }
                }
            }
        }
    }
    if san.is_none() {
        if let Some(subject) = fields.get(subject_idx) {
            'outer: for rdn in der_children(der, subject.1, subject.2) {
                for atv in der_children(der, rdn.1, rdn.2) {
                    let parts = der_children(der, atv.1, atv.2);
                    if parts.len() == 2 && der[parts[0].1..parts[0].2] == [0x55, 0x04, 0x03] {
                        let v = String::from_utf8_lossy(&der[parts[1].1..parts[1].2]).to_string();
                        if !v.starts_with('*') {
                            cn = Some(v);
                        }
                        break 'outer;
                    }
                }
            }
        }
    }
    san.or(cn)
}

/// Extract the certificate's notAfter time from DER (UTCTime or GeneralizedTime).
fn cert_not_after(der: &[u8]) -> Option<u64> {
    let (tag, cs, ce, _) = der_tlv(der, 0)?;
    if tag != 0x30 {
        return None;
    }
    let tbs = *der_children(der, cs, ce).first()?;
    if tbs.0 != 0x30 {
        return None;
    }
    let fields = der_children(der, tbs.1, tbs.2);
    let idx = if fields.first()?.0 == 0xa0 { 4 } else { 3 };
    let validity = *fields.get(idx)?;
    if validity.0 != 0x30 {
        return None;
    }
    let times = der_children(der, validity.1, validity.2);
    let &(tag, s, e) = times.get(1)?;
    let t = std::str::from_utf8(der.get(s..e)?).ok()?;
    let (year, rest) = match tag {
        0x17 if t.len() == 13 => {
            let yy: u32 = t.get(..2)?.parse().ok()?;
            (if yy >= 50 { 1900 + yy } else { 2000 + yy }, t.get(2..)?)
        }
        0x18 if t.len() == 15 => (t.get(..4)?.parse().ok()?, t.get(4..)?),
        _ => return None,
    };
    if !t.is_ascii() {
        return None;
    }
    parse_rfc3339(&format!(
        "{:04}-{}-{}T{}:{}:{}{}",
        year,
        rest.get(0..2)?,
        rest.get(2..4)?,
        rest.get(4..6)?,
        rest.get(6..8)?,
        rest.get(8..10)?,
        rest.get(10..)?
    ))
}

// ---------- /get-https ----------

fn cannot_get_certificate() -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "Cannot get valid certificate",
    )
        .into_response()
}

fn reply(ip: Option<String>, domain: &str, port: u16) -> Response {
    Json(serde_json::json!({
        "ipAddress": ip,
        "domain": domain,
        "port": port
    }))
    .into_response()
}

/// GET /get-https?authKey=&ipAddress=: same request and reply as the official server.
pub async fn get_https(AxState(app): AxState<Shared>, RawQuery(q): RawQuery) -> Response {
    let q = q.unwrap_or_default();
    let tls = &app.tls;
    let ip = crate::query_str(&q, &["ipAddress"]).and_then(|v| v.trim().parse::<Ipv4Addr>().ok());
    let auth_key = crate::query_str(&q, &["authKey"]);

    async fn snapshot(tls: &TlsManager) -> (Source, Option<StoredCert>, Option<String>, u16) {
        let st = tls.state.lock().await;
        (
            st.source,
            st.stored.clone(),
            st.user_domain.clone(),
            st.listening_port.unwrap_or(0),
        )
    }
    let (source, stored, user_domain, port) = snapshot(tls).await;

    if source == Source::User {
        return match user_domain {
            Some(domain) => reply(ip.map(|i| i.to_string()), &domain, port),
            None => cannot_get_certificate(),
        };
    }

    let Some(ip) = ip else {
        return cannot_get_certificate();
    };

    // Reuse a valid cached certificate for the same IP.
    if source == Source::Stremio {
        if let Some(s) = &stored {
            if TlsManager::fresh_for(s, ip, now_secs()) {
                return reply(Some(ip.to_string()), &s.domain, port);
            }
        }
    }

    let _guard = tls.fetch_lock.lock().await;
    // Another request may have fetched it while we waited.
    let (source, stored, _, port) = snapshot(tls).await;
    if source == Source::Stremio {
        if let Some(s) = &stored {
            if TlsManager::fresh_for(s, ip, now_secs()) {
                return reply(Some(ip.to_string()), &s.domain, port);
            }
        }
    }
    match tls.fetch(&app, ip, auth_key.as_deref()).await {
        Ok(s) => {
            log(&format!(
                "HTTPS: obtained certificate for {} (valid until {})",
                s.domain, s.not_after
            ));
            reply(Some(ip.to_string()), &s.domain, port)
        }
        Err(e) => {
            log_warn(&format!("HTTPS: Cannot get valid certificate ({})", e));
            cannot_get_certificate()
        }
    }
}

// ---------- listener ----------

async fn mark_secure(mut req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    req.extensions_mut().insert(SecureTransport);
    next.run(req).await
}

/// Serve router over TLS on the configured HTTPS port until shutdown.
pub async fn serve_https(
    app: Shared,
    router: axum::Router,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) {
    let tls = app.tls.clone();
    // Load certificates even when the listener is off so /get-https can answer.
    tls.load_initial().await;
    if !tls.cfg.enabled {
        log("HTTPS: listener disabled");
        return;
    }
    if tls.cfg.port == app.cfg.port {
        tls.listener_failed();
        log_warn("HTTPS: port equals the HTTP port; listener not started");
        return;
    }
    let addr = format!("{}:{}", app.cfg.bind, tls.cfg.port);
    let listener = match tokio::net::TcpListener::bind(&addr).await {
        Ok(l) => l,
        Err(e) => {
            tls.listener_failed();
            log_warn(&format!("HTTPS: cannot bind {}: {}", addr, e));
            return;
        }
    };
    let port = listener
        .local_addr()
        .map(|a| a.port())
        .unwrap_or(tls.cfg.port);
    tls.set_listening_port(Some(port)).await;
    log(&format!("HTTPS: listening on {}", addr));
    tls.log_address();
    tokio::spawn(tls.clone().renewal_loop(app.clone()));

    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls.server_config()));
    let router = router.layer(axum::middleware::from_fn(mark_secure));
    let mut shutdown = std::pin::pin!(shutdown);
    loop {
        let (tcp, _) = tokio::select! {
            r = listener.accept() => match r {
                Ok(v) => v,
                Err(_) => continue,
            },
            _ = &mut shutdown => break,
        };
        let acceptor = acceptor.clone();
        let router = router.clone();
        tokio::spawn(async move {
            let _ = tcp.set_nodelay(true);
            let Ok(Ok(stream)) =
                tokio::time::timeout(Duration::from_secs(15), acceptor.accept(tcp)).await
            else {
                crate::monitor::https_error();
                return;
            };
            let io = hyper_util::rt::TokioIo::new(stream);
            let service = hyper_util::service::TowerToHyperService::new(router);
            let _ =
                hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new())
                    .serve_connection_with_upgrades(io, service)
                    .await;
        });
    }
    tls.set_listening_port(None).await;
}

#[cfg(test)]
pub(crate) mod tls_tests {
    use super::*;
    use std::process::Command;

    fn b64(s: &str) -> String {
        base64::engine::general_purpose::STANDARD.encode(s.as_bytes())
    }

    pub(crate) fn tmpdir(name: &str) -> PathBuf {
        let d =
            std::env::temp_dir().join(format!("stremio-rs-tls-{}-{}", name, crate::random_token()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// Self-signed certificate valid for 30 days.
    pub(crate) fn self_signed(dir: &Path, cn: &str, san: Option<&str>) -> (PathBuf, PathBuf) {
        let cert = dir.join(format!("{}.crt", cn));
        let key = dir.join(format!("{}.key", cn));
        let mut cmd = Command::new("openssl");
        cmd.args([
            "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "30", "-subj",
        ])
        .arg(format!("/CN={}", cn))
        .arg("-keyout")
        .arg(&key)
        .arg("-out")
        .arg(&cert);
        if let Some(san) = san {
            cmd.arg("-addext").arg(format!("subjectAltName={}", san));
        }
        cmd.args(["-addext", "basicConstraints=critical,CA:FALSE"]);
        let out = cmd.output().expect("openssl");
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        (cert, key)
    }

    pub(crate) fn api_reply(cert_pem: &str, key_pem: &str, nb: &str, na: &str) -> Vec<u8> {
        let inner = serde_json::json!({
            "commonName": "*.519b6502d940.stremio.rocks",
            "contents": {
                "PrivateKey": b64(key_pem),
                "Certificate": b64(cert_pem),
                "NotBefore": nb,
                "NotAfter": na,
            }
        });
        serde_json::json!({"result": {"certificate": inner.to_string()}})
            .to_string()
            .into_bytes()
    }

    #[test]
    fn rfc3339_parsing() {
        assert_eq!(parse_rfc3339("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_rfc3339("2026-11-24T12:33:57Z"), Some(1795523637));
        assert_eq!(parse_rfc3339("2026-11-24T12:33:57.123Z"), Some(1795523637));
        assert_eq!(parse_rfc3339("2024-02-29T00:00:00Z"), Some(1709164800));
        assert_eq!(parse_rfc3339("garbage"), None);
        assert_eq!(parse_rfc3339("2026-11-24 12:33:57Z"), None);
    }

    #[test]
    fn api_reply_domain_and_pem() {
        let dir = tmpdir("api");
        let (c, k) = self_signed(&dir, "leaf", None);
        let cert = std::fs::read_to_string(&c).unwrap();
        let key = std::fs::read_to_string(&k).unwrap();
        let reply = api_reply(&cert, &key, "2026-11-24T12:33:57Z", "2027-02-22T12:33:56Z");
        let stored = parse_api_response(&reply, "192.168.1.10".parse().unwrap()).unwrap();
        assert_eq!(stored.domain, "192-168-1-10.519b6502d940.stremio.rocks");
        assert!(stored.cert.contains("BEGIN CERTIFICATE"));
        assert!(stored.key.contains("PRIVATE KEY"));
        assert!(certified_key(stored.cert.as_bytes(), stored.key.as_bytes()).is_ok());
        assert_eq!(stored_ip(&stored), Some("192.168.1.10".parse().unwrap()));
        let round = StoredCert::from_json(&stored.to_json()).unwrap();
        assert_eq!(round.domain, stored.domain);
        // Official files have no ipAddress; it is recovered from the domain.
        let mut official = stored.clone();
        official.ip_address = None;
        assert_eq!(stored_ip(&official), Some("192.168.1.10".parse().unwrap()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn api_errors_are_reported_without_secrets() {
        let reply = br#"{"result":null,"error":{"message":"General HTTPS Certificate DNS Error"}}"#;
        let err = parse_api_response(reply, "192.0.2.1".parse().unwrap()).unwrap_err();
        assert!(err.contains("DNS Error"));
    }

    #[test]
    fn dns_name_from_certificate() {
        let dir = tmpdir("san");
        let (c, _) = self_signed(
            &dir,
            "example",
            Some("DNS:media.example.ts.net,DNS:alt.example"),
        );
        let pem = std::fs::read(&c).unwrap();
        let der = CertificateDer::pem_slice_iter(&pem)
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(
            cert_dns_name(der.as_ref()).as_deref(),
            Some("media.example.ts.net")
        );
        let (c2, _) = self_signed(&dir, "cn-only.example", None);
        let pem2 = std::fs::read(&c2).unwrap();
        let der2 = CertificateDer::pem_slice_iter(&pem2)
            .next()
            .unwrap()
            .unwrap();
        let name = cert_dns_name(der2.as_ref());
        assert!(
            name.is_none() || name.as_deref() == Some("cn-only.example"),
            "{:?}",
            name
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mismatched_key_is_rejected() {
        let dir = tmpdir("mismatch");
        let (c, _) = self_signed(&dir, "a", None);
        let (_, k) = self_signed(&dir, "b", None);
        let err =
            certified_key(&std::fs::read(&c).unwrap(), &std::fs::read(&k).unwrap()).unwrap_err();
        assert!(err.contains("does not match"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod tls_integration_tests {
    fn init() {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
    }
    use super::tls_tests::{api_reply, self_signed, tmpdir};
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    pub fn free_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    async fn wait_port(port: u16) {
        for _ in 0..100 {
            if tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .is_ok()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("port {} did not open", port);
    }

    fn test_app(cache: PathBuf, port: u16, tls_cfg: TlsConfig) -> Shared {
        let cfg = crate::Config {
            bind: "127.0.0.1".into(),
            port,
            upstream: String::new(),
            cache: cache.clone(),
            ffmpeg: "ffmpeg".into(),
            ffprobe: "ffprobe".into(),
            encoder: "libx264".into(),
            vaapi_device: "/dev/null".into(),
            hwdecode: "auto".into(),
            preset: "ultrafast".into(),
            crf: "23".into(),
            max_width: 1280,
            idle_sec: 60,
            max_transcodes: 4,
            max_body_bytes: 2 * 1024 * 1024,
            nzb_max_bytes: crate::config::DEFAULT_NZB_MAX_BYTES,
            proxy_policy: crate::config::ProxyPolicy::Open,
            metrics: true,
            segment_cache_max: 0,
            segment_cache_ttl: Duration::from_secs(86400),
            bif_cache_max: 512 * 1024 * 1024,
            bif_interval_secs: 20,
        };
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        Arc::new(crate::App {
            monitor: crate::monitor::Monitor::new(&cfg),
            bif: crate::bif::BifManager::new(&cfg.cache, cfg.bif_cache_max, cfg.bif_interval_secs),
            cfg,
            jobs: tokio::sync::Mutex::new(std::collections::HashMap::new()),
            tokens: tokio::sync::Mutex::new(std::collections::HashMap::new()),
            settings: tokio::sync::Mutex::new(crate::settings::default_settings(&cache)),
            client,
            relay_client: reqwest::Client::builder().build().unwrap(),
            torrents: None,
            casting: crate::casting::CastingManager::new(reqwest::Client::new()),
            archives: crate::archives::ArchiveManager::new(),
            disc: Arc::new(crate::disc::DiscManager::new()),
            nzb: crate::nzb::NzbManager::new(),
            probe_cache: crate::hls::ProbeCache::new(),
            hw_disabled: std::sync::atomic::AtomicBool::new(false),
            fs: crate::fs::FsManager::empty(),
            ftp: crate::ftp::FtpManager::new(),
            seg_cache: crate::hls::segcache::SegCache::open(&cache, 0, Duration::from_secs(60)),
            tls: Arc::new(TlsManager::new(tls_cfg, cache)),
        })
    }

    async fn start(app: &Shared) -> (u16, u16) {
        let http_port = app.cfg.port;
        let l = tokio::net::TcpListener::bind(("127.0.0.1", http_port))
            .await
            .unwrap();
        let router = crate::build_router(app.clone());
        let r1 = router.clone();
        tokio::spawn(async move {
            let _ = axum::serve(l, r1).await;
        });
        tokio::spawn(serve_https(app.clone(), router, std::future::pending()));
        (http_port, app.tls.cfg.port)
    }

    /// Mock certificate API; records request bodies.
    async fn mock_api(
        reply: Vec<u8>,
    ) -> (
        String,
        Arc<AtomicUsize>,
        Arc<tokio::sync::Mutex<Vec<String>>>,
    ) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/api/certificateGet", l.local_addr().unwrap());
        let hits = Arc::new(AtomicUsize::new(0));
        let bodies = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let (h, b) = (hits.clone(), bodies.clone());
        tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = l.accept().await else {
                    break;
                };
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    let n = s.read(&mut tmp).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&buf[..pos]).to_lowercase();
                        let len: usize = head
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length:"))
                            .and_then(|v| v.trim().parse().ok())
                            .unwrap_or(0);
                        if buf.len() >= pos + 4 + len {
                            b.lock().await.push(
                                String::from_utf8_lossy(&buf[pos + 4..pos + 4 + len]).to_string(),
                            );
                            break;
                        }
                    }
                }
                h.fetch_add(1, Ordering::SeqCst);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    reply.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
                let _ = s.write_all(&reply).await;
            }
        });
        (url, hits, bodies)
    }

    /// Client trusting ca, resolving name to the local listener.
    fn https_client(ca: &Path, name: &str) -> reqwest::Client {
        let cert = reqwest::Certificate::from_pem(&std::fs::read(ca).unwrap()).unwrap();
        reqwest::Client::builder()
            .add_root_certificate(cert)
            .resolve(name, "127.0.0.1:0".parse().unwrap())
            .build()
            .unwrap()
    }

    fn dates() -> (String, String) {
        ("2026-01-01T00:00:00Z".into(), "2099-01-01T00:00:00Z".into())
    }

    #[tokio::test]
    async fn get_https_fetches_caches_and_serves_tls() {
        init();
        const HOST: &str = "x.519b6502d940.stremio.rocks";
        let dir = tmpdir("it-stremio");
        let (c, k) = self_signed(
            &dir,
            "stremio-test",
            Some("DNS:*.519b6502d940.stremio.rocks"),
        );
        let (nb, na) = dates();
        let reply = api_reply(
            &std::fs::read_to_string(&c).unwrap(),
            &std::fs::read_to_string(&k).unwrap(),
            &nb,
            &na,
        );
        let (api, hits, bodies) = mock_api(reply).await;
        let cache = dir.join("cache");
        std::fs::create_dir_all(&cache).unwrap();
        let http_port = free_port();
        let https_port = free_port();
        let app = test_app(
            cache.clone(),
            http_port,
            TlsConfig {
                enabled: true,
                port: https_port,
                user_cert: None,
                cert_endpoint: api,
            },
        );
        start(&app).await;
        wait_port(https_port).await;
        let http = reqwest::Client::new();

        // Before a certificate exists the TLS handshake fails, like the official server.
        let client = https_client(&c, HOST);
        assert!(client
            .get(format!("https://{}:{}/health", HOST, https_port))
            .send()
            .await
            .is_err());

        // Missing ipAddress -> Node-compatible error.
        let r = http
            .get(format!("http://127.0.0.1:{}/get-https", http_port))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 500);
        assert_eq!(r.text().await.unwrap(), "Cannot get valid certificate");

        let r = http
            .get(format!(
                "http://127.0.0.1:{}/get-https?authKey=SECRET-AUTH-KEY&ipAddress=192.168.1.10",
                http_port
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        let v: serde_json::Value = r.json().await.unwrap();
        assert_eq!(v["domain"], "192-168-1-10.519b6502d940.stremio.rocks");
        assert_eq!(v["ipAddress"], "192.168.1.10");
        assert_eq!(v["port"], https_port);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        let body = bodies.lock().await[0].clone();
        assert!(body.contains("SECRET-AUTH-KEY"));
        assert!(body.contains("\"ipAddress\":\"192.168.1.10\""));

        let status: serde_json::Value =
            reqwest::get(format!("http://127.0.0.1:{}/status", http_port))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        let expected = format!(
            "https://192-168-1-10.519b6502d940.stremio.rocks:{}",
            https_port
        );
        assert_eq!(status["https"]["url"], expected);
        let metrics = reqwest::get(format!("http://127.0.0.1:{}/metrics", http_port))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(
            metrics
                .lines()
                .any(|l| l.starts_with("stremio_rs_https_info{")
                    && l.contains(&format!("url={}{}{}", '"', expected, '"'))
                    && l.ends_with(" 1")),
            "{}",
            metrics
        );

        // Cached on disk, private, without the authKey.
        let cached = std::fs::read_to_string(cache.join(CERT_FILE)).unwrap();
        assert!(!cached.contains("SECRET-AUTH-KEY"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(cache.join(CERT_FILE))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }

        // Second call is served from the cache.
        let r = http
            .get(format!(
                "http://127.0.0.1:{}/get-https?ipAddress=192.168.1.10",
                http_port
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // HTTPS now serves the same routes, and /settings reports an https baseUrl.
        let r = client
            .get(format!("https://{}:{}/health", HOST, https_port))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        let v: serde_json::Value = client
            .get(format!("https://{}:{}/settings", HOST, https_port))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            v["baseUrl"].as_str().unwrap().starts_with("https://"),
            "{}",
            v["baseUrl"]
        );
        let v: serde_json::Value = http
            .get(format!("http://127.0.0.1:{}/settings", http_port))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(v["baseUrl"].as_str().unwrap().starts_with("http://"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn cached_certificate_is_loaded_at_startup() {
        init();
        const HOST: &str = "x.519b6502d940.stremio.rocks";
        let dir = tmpdir("it-reload");
        let (c, k) = self_signed(
            &dir,
            "stremio-reload",
            Some("DNS:*.519b6502d940.stremio.rocks"),
        );
        let cache = dir.join("cache");
        std::fs::create_dir_all(&cache).unwrap();
        let (nb, na) = dates();
        let stored = StoredCert {
            domain: "192-168-1-10.519b6502d940.stremio.rocks".into(),
            key: std::fs::read_to_string(&k).unwrap(),
            cert: std::fs::read_to_string(&c).unwrap(),
            not_before: nb,
            not_after: na,
            ip_address: None,
        };
        std::fs::write(cache.join(CERT_FILE), stored.to_json()).unwrap();
        let (api, hits, _) = mock_api(b"{}".to_vec()).await;
        let https_port = free_port();
        let app = test_app(
            cache.clone(),
            free_port(),
            TlsConfig {
                enabled: true,
                port: https_port,
                user_cert: None,
                cert_endpoint: api,
            },
        );
        let (http_port, _) = start(&app).await;
        wait_port(https_port).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        let r = https_client(&c, HOST)
            .get(format!("https://{}:{}/health", HOST, https_port))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        let v: serde_json::Value = reqwest::get(format!(
            "http://127.0.0.1:{}/get-https?ipAddress=192.168.1.10",
            http_port
        ))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_eq!(v["domain"], "192-168-1-10.519b6502d940.stremio.rocks");
        assert_eq!(hits.load(Ordering::SeqCst), 0);
        let status: serde_json::Value =
            reqwest::get(format!("http://127.0.0.1:{}/status", http_port))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        let expected = format!(
            "https://192-168-1-10.519b6502d940.stremio.rocks:{}",
            https_port
        );
        assert_eq!(status["https"]["url"], expected);
        let metrics = reqwest::get(format!("http://127.0.0.1:{}/metrics", http_port))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(
            metrics
                .lines()
                .any(|l| l.starts_with("stremio_rs_https_info{")
                    && l.contains(&format!("url={}{}{}", '"', expected, '"'))
                    && l.ends_with(" 1")),
            "{}",
            metrics
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn user_certificate_is_served_and_reported() {
        init();
        const HOST: &str = "media.example.ts.net";
        let dir = tmpdir("it-user");
        let (c, k) = self_signed(&dir, "user", Some("DNS:media.example.ts.net"));
        let (api, hits, _) = mock_api(b"{}".to_vec()).await;
        let https_port = free_port();
        let app = test_app(
            dir.clone(),
            free_port(),
            TlsConfig {
                enabled: true,
                port: https_port,
                user_cert: Some((c.clone(), k)),
                cert_endpoint: api,
            },
        );
        let (http_port, _) = start(&app).await;
        wait_port(https_port).await;
        let r = https_client(&c, HOST)
            .get(format!("https://{}:{}/health", HOST, https_port))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        let v: serde_json::Value = reqwest::get(format!(
            "http://127.0.0.1:{}/get-https?ipAddress=192.168.1.10",
            http_port
        ))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_eq!(v["domain"], "media.example.ts.net");
        assert_eq!(v["port"], https_port);
        let monitor = https_client(&c, HOST)
            .get(format!("https://{}:{}/status", HOST, https_port))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(!monitor.contains(&c.to_string_lossy().to_string()));
        let monitor: serde_json::Value = serde_json::from_str(&monitor).unwrap();
        assert_eq!(monitor["https"]["state"], "active");
        assert_eq!(
            monitor["https"]["url"],
            format!("https://{}:{}", HOST, https_port)
        );
        assert_eq!(monitor["https"]["listening"], true);
        assert_eq!(monitor["healthy"], true);
        let remaining = monitor["https"]["certExpiresInSeconds"].as_u64().unwrap();
        assert!((29 * 86400..=30 * 86400).contains(&remaining));
        let metrics: String = reqwest::get(format!("http://127.0.0.1:{}/metrics", http_port))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(metrics.contains("stremio_rs_https_state{state=\"active\"} 1"));

        assert!(
            metrics
                .lines()
                .any(|l| l.starts_with("stremio_rs_https_info{")
                    && l.contains(&format!(
                        "url={}https://{}:{}{}",
                        char::from(34),
                        HOST,
                        https_port,
                        char::from(34)
                    ))
                    && l.ends_with(" 1")),
            "{}",
            metrics
        );
        // An expired certificate makes the server report itself unhealthy.
        app.tls
            .resolver
            .expires_at
            .store(1, std::sync::atomic::Ordering::Relaxed);
        let expired: serde_json::Value =
            reqwest::get(format!("http://127.0.0.1:{}/status", http_port))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        assert_eq!(expired["https"]["state"], "expired");
        assert_eq!(expired["healthy"], false);
        assert_eq!(hits.load(Ordering::SeqCst), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn disabled_listener_reports_port_zero() {
        init();
        let dir = tmpdir("it-off");
        let (c, k) = self_signed(&dir, "off", Some("DNS:media.example.ts.net"));
        let https_port = free_port();
        let app = test_app(
            dir.clone(),
            free_port(),
            TlsConfig {
                enabled: false,
                port: https_port,
                user_cert: Some((c, k)),
                cert_endpoint: String::new(),
            },
        );
        let (http_port, _) = start(&app).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(tokio::net::TcpStream::connect(("127.0.0.1", https_port))
            .await
            .is_err());
        let v: serde_json::Value =
            reqwest::get(format!("http://127.0.0.1:{}/get-https", http_port))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        assert_eq!(v["port"], 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
