//! Fixed cast device list (CAST_DEVICES) probed by unicast only.
//!
//! Docker bridge networks do not carry LAN multicast, so mDNS/SSDP discovery finds
//! nothing there. Instead of host networking, CAST_DEVICES names the TVs:
//!
//!   CAST_DEVICES=roku|Bedroom Roku|192.168.0.229:8060,chromecast|Living Room TV|192.168.0.223
//!
//! Entries are separated by commas or semicolons; fields by '|'. The kind is
//! roku, chromecast or dlna. `kind|host` uses a default name. Each entry is
//! probed with unicast HTTP (Roku ECP /query/device-info, Chromecast
//! /setup/eureka_info, DLNA description) and listed only while it answers.

use super::CastDevice;
use std::time::Duration;

#[derive(Clone, Debug, PartialEq)]
pub struct StaticSpec {
    pub kind: String,
    pub name: String,
    pub host: String,
    pub port: u16,
}

pub fn parse_cast_devices(raw: &str) -> Vec<StaticSpec> {
    let mut out = Vec::new();
    for entry in raw.split([',', ';']) {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let parts: Vec<&str> = entry.split('|').map(|p| p.trim()).collect();
        let (kind, name, addr) = match parts.len() {
            2 => (parts[0], "", parts[1]),
            n if n >= 3 => (parts[0], parts[1], parts[2]),
            _ => continue,
        };
        let kind = kind.to_ascii_lowercase();
        if !matches!(kind.as_str(), "roku" | "chromecast" | "dlna") {
            continue;
        }
        let default_port = match kind.as_str() {
            "roku" => 8060,
            "chromecast" => 8009,
            _ => 0,
        };
        let addr = addr
            .trim_start_matches("http://")
            .trim_end_matches('/')
            .to_string();
        let (host, port) = match addr.rsplit_once(':') {
            Some((h, p)) if !h.contains(':') => {
                (h.to_string(), p.parse::<u16>().unwrap_or(default_port))
            }
            _ => (addr.clone(), default_port),
        };
        if host.is_empty() {
            continue;
        }
        let name = if name.is_empty() {
            match kind.as_str() {
                "roku" => "Roku".to_string(),
                "chromecast" => "Chromecast".to_string(),
                _ => "DLNA TV".to_string(),
            }
        } else {
            name.to_string()
        };
        out.push(StaticSpec {
            kind,
            name,
            host,
            port,
        });
    }
    out
}

pub fn device_id(spec: &StaticSpec) -> String {
    format!("{}-{}", spec.kind, spec.host.replace(['.', ':'], "-"))
}

impl super::CastingManager {
    pub fn static_specs(&self) -> Vec<StaticSpec> {
        parse_cast_devices(&crate::config::env_or("CAST_DEVICES", ""))
    }

    /// Probe every configured device once (unicast) and refresh the static entries.
    pub async fn probe_static(&self) {
        let specs = self.static_specs();
        if specs.is_empty() {
            return;
        }
        let mut found = Vec::new();
        for spec in &specs {
            if let Some(dev) = self.probe_one(spec).await {
                found.push(dev);
            }
        }
        let mut devs = self.devices.lock().await;
        devs.retain(|_, d| d.facility != "STATIC");
        for d in found {
            devs.insert(d.id.clone(), d);
        }
    }

    async fn probe_one(&self, spec: &StaticSpec) -> Option<CastDevice> {
        let id = device_id(spec);
        match spec.kind.as_str() {
            "roku" => {
                let port = if spec.port == 0 { 8060 } else { spec.port };
                let url = format!("http://{}:{}/query/device-info", spec.host, port);
                let xml = self
                    .http
                    .get(&url)
                    .timeout(Duration::from_secs(3))
                    .send()
                    .await
                    .ok()?
                    .text()
                    .await
                    .ok()?;
                if !xml.contains("<device-info") {
                    return None;
                }
                Some(CastDevice {
                    facility: "STATIC".into(),
                    id,
                    name: spec.name.clone(),
                    host: spec.host.clone(),
                    location: url,
                    dev_type: "tv".into(), // listed by Stremio desktop (shows type chromecast and tv)
                    icon: "roku".into(),
                    port,
                    av_transport_url: None,
                    rendering_control_url: None,
                })
            }
            "chromecast" => {
                let url = format!("http://{}:8008/setup/eureka_info", spec.host);
                let ok = self
                    .http
                    .get(&url)
                    .timeout(Duration::from_secs(3))
                    .send()
                    .await
                    .map(|r| r.status().is_success())
                    .unwrap_or(false);
                if !ok {
                    let port = if spec.port == 0 { 8009 } else { spec.port };
                    let addr = format!("{}:{}", spec.host, port);
                    tokio::time::timeout(
                        Duration::from_secs(3),
                        tokio::net::TcpStream::connect(&addr),
                    )
                    .await
                    .ok()?
                    .ok()?;
                }
                Some(CastDevice {
                    facility: "STATIC".into(),
                    id,
                    name: spec.name.clone(),
                    host: spec.host.clone(),
                    location: spec.host.clone(),
                    dev_type: "chromecast".into(),
                    icon: "chromecast".into(),
                    port: if spec.port == 0 { 8009 } else { spec.port },
                    av_transport_url: None,
                    rendering_control_url: None,
                })
            }
            "dlna" => {
                let loc = if spec.port == 0 {
                    format!("http://{}/description.xml", spec.host)
                } else {
                    format!("http://{}:{}/description.xml", spec.host, spec.port)
                };
                let xml = self
                    .http
                    .get(&loc)
                    .timeout(Duration::from_secs(3))
                    .send()
                    .await
                    .ok()?
                    .text()
                    .await
                    .ok()?;
                let mut dev = super::parse_upnp_description(&loc, &xml)?;
                dev.facility = "STATIC".into();
                dev.id = id;
                dev.name = spec.name.clone();
                Some(dev)
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_cast_devices() {
        let v = parse_cast_devices(
            "roku|Bedroom Roku|192.168.0.229:8060, chromecast|Living Room TV|192.168.0.223;dlna|192.168.0.5:1234",
        );
        assert_eq!(v.len(), 3);
        assert_eq!(v[0].kind, "roku");
        assert_eq!(v[0].name, "Bedroom Roku");
        assert_eq!(v[0].port, 8060);
        assert_eq!(v[1].kind, "chromecast");
        assert_eq!(v[1].host, "192.168.0.223");
        assert_eq!(v[1].port, 8009);
        assert_eq!(v[2].kind, "dlna");
        assert!(parse_cast_devices("bogus|x|1.2.3.4").is_empty());
        assert_eq!(device_id(&v[0]), "roku-192-168-0-229");
    }
}
