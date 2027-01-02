//! Named remote-file source configuration loaded from a private JSON file.
//!
//! Credentials are wrapped in `SecretString` so `Debug` and logs never expose them.

use super::path::{reject_control_chars, validate_source_name};
use serde_json::Value;
use std::collections::HashMap;
use std::fmt;
use std::path::Path;

/// A secret value that always redacts itself in `Debug` and `Display`.
#[derive(Clone, Hash, PartialEq, Eq)]
pub struct SecretString(String);

impl SecretString {
    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceKind {
    Ftp,
    Ftps,
    Sftp,
    Smb,
    Nfs,
}

impl SourceKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Ftp => "ftp",
            Self::Ftps => "ftps",
            Self::Sftp => "sftp",
            Self::Smb => "smb",
            Self::Nfs => "nfs",
        }
    }
}

#[derive(Clone, Debug)]
pub struct SourceConfig {
    pub name: String,
    pub kind: SourceKind,
    pub host: String,
    pub port: u16,
    /// Root path beneath the remote server/share/export.
    pub root: String,
    /// SMB share name.
    pub share: Option<String>,
    /// NFS export path (e.g. `/volume1/media`).
    pub export: Option<String>,
    /// NFS protocol version (`"3"`, `"4"`, `"4.1"`, default `"4.1"`).
    pub nfs_version: String,
    pub uid: u32,
    pub gid: u32,
    pub noresvport: bool,
    pub mountport: Option<u16>,
    pub username: Option<String>,
    pub password: Option<SecretString>,
    pub private_key: Option<SecretString>,
    pub private_key_passphrase: Option<SecretString>,
    /// Optional SSH host key fingerprint (`SHA256:...`) for SFTP verification.
    pub host_key: Option<String>,
    /// Allow invalid/self-signed TLS certificates for FTPS (local/testing only; default false).
    pub tls_insecure: bool,
    /// Maximum pooled sessions/connections for this source.
    pub max_connections: usize,
}

impl SourceConfig {
    fn read_secret_field(
        obj: &serde_json::Map<String, Value>,
        file_key: &str,
        inline_key: &str,
    ) -> Result<Option<SecretString>, String> {
        if let Some(p) = obj
            .get(file_key)
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
        {
            let raw = std::fs::read_to_string(p)
                .map_err(|e| format!("failed to read {}: {}", file_key, e))?;
            let trimmed = raw.trim_end_matches(['\r', '\n']).to_string();
            return Ok(Some(SecretString::new(trimmed)));
        }
        if let Some(s) = obj.get(inline_key).and_then(|v| v.as_str()) {
            return Ok(Some(SecretString::new(s.to_string())));
        }
        Ok(None)
    }

    pub fn from_json(name: String, val: &Value) -> Result<Self, String> {
        validate_source_name(&name)?;
        let obj = val
            .as_object()
            .ok_or_else(|| format!("source '{}' must be a JSON object", name))?;
        let ty = obj
            .get("type")
            .and_then(|v| v.as_str())
            .ok_or_else(|| format!("source '{}' missing 'type'", name))?
            .to_ascii_lowercase();
        let kind = match ty.as_str() {
            "ftp" => SourceKind::Ftp,
            "ftps" => SourceKind::Ftps,
            "sftp" => SourceKind::Sftp,
            "smb" | "smb2" | "smb3" => SourceKind::Smb,
            "nfs" | "nfs3" | "nfs4" => SourceKind::Nfs,
            other => return Err(format!("source '{}' unsupported type '{}'", name, other)),
        };
        let host = obj
            .get("host")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| format!("source '{}' missing 'host'", name))?
            .to_string();
        reject_control_chars(&host, "host")?;

        let default_port = match kind {
            SourceKind::Ftp | SourceKind::Ftps => 21,
            SourceKind::Sftp => 22,
            SourceKind::Smb => 445,
            SourceKind::Nfs => 2049,
        };
        let port = obj
            .get("port")
            .and_then(|v| v.as_u64())
            .and_then(|p| u16::try_from(p).ok())
            .unwrap_or(default_port);

        let root = obj
            .get("root")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        reject_control_chars(&root, "root")?;

        let share = obj
            .get("share")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        if let Some(ref s) = share {
            reject_control_chars(s, "share")?;
        }
        if kind == SourceKind::Smb && share.as_deref().unwrap_or("").is_empty() {
            return Err(format!("SMB source '{}' missing 'share'", name));
        }

        let export = obj
            .get("export")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        if let Some(ref e) = export {
            reject_control_chars(e, "export")?;
        }
        if kind == SourceKind::Nfs && export.as_deref().unwrap_or("").is_empty() {
            return Err(format!("NFS source '{}' missing 'export'", name));
        }

        let nfs_version = obj
            .get("version")
            .and_then(|v| v.as_str())
            .unwrap_or("4.1")
            .to_string();
        let uid = obj.get("uid").and_then(|v| v.as_u64()).unwrap_or(1000) as u32;
        let gid = obj.get("gid").and_then(|v| v.as_u64()).unwrap_or(1000) as u32;
        let noresvport = obj
            .get("noresvport")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let mountport = obj
            .get("mountport")
            .and_then(|v| v.as_u64())
            .and_then(|p| u16::try_from(p).ok());

        let username = obj
            .get("username")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        if let Some(ref u) = username {
            reject_control_chars(u, "username")?;
        }

        let password = Self::read_secret_field(obj, "password_file", "password")?;
        if let Some(ref p) = password {
            if matches!(kind, SourceKind::Ftp | SourceKind::Ftps) {
                reject_control_chars(p.expose(), "password")?;
            }
        }
        let private_key = Self::read_secret_field(obj, "private_key_file", "private_key")?;
        let private_key_passphrase =
            Self::read_secret_field(obj, "private_key_passphrase_file", "private_key_passphrase")?;
        let host_key = obj
            .get("host_key")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let tls_insecure = obj
            .get("tls_insecure")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        let default_max_conn = match kind {
            SourceKind::Ftp | SourceKind::Ftps => 4,
            SourceKind::Sftp | SourceKind::Smb | SourceKind::Nfs => 2,
        };
        let max_connections = obj
            .get("max_connections")
            .and_then(|v| v.as_u64())
            .map(|n| (n as usize).clamp(1, 16))
            .unwrap_or(default_max_conn);

        Ok(Self {
            name,
            kind,
            host,
            port,
            root,
            share,
            export,
            nfs_version,
            uid,
            gid,
            noresvport,
            mountport,
            username,
            password,
            private_key,
            private_key_passphrase,
            host_key,
            tls_insecure,
            max_connections,
        })
    }
}

/// Load named sources from a JSON file (`{ "sources": { ... } }`).
pub fn load_sources_file(path: &Path) -> Result<HashMap<String, SourceConfig>, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| format!("failed to read fs sources file {}: {}", path.display(), e))?;
    parse_sources_json(&raw)
}

pub fn parse_sources_json(raw: &str) -> Result<HashMap<String, SourceConfig>, String> {
    let val: Value =
        serde_json::from_str(raw).map_err(|e| format!("invalid fs sources JSON: {}", e))?;
    let sources_obj = val
        .get("sources")
        .and_then(|v| v.as_object())
        .ok_or_else(|| "fs sources JSON must contain a top-level 'sources' object".to_string())?;
    let mut out = HashMap::with_capacity(sources_obj.len());
    for (name, cfg_val) in sources_obj {
        let cfg = SourceConfig::from_json(name.clone(), cfg_val)?;
        out.insert(name.clone(), cfg);
    }
    Ok(out)
}
