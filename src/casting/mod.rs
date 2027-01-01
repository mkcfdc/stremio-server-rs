//! Native casting engine for stremio-rs:
//!   - Chromecast discovery via mDNS (_googlecast._tcp.local) & CastV2 control
//!   - DLNA / UPnP MediaRenderer discovery via SSDP & SOAP AVTransport/RenderingControl
//!   - Routes: GET /casting, GET /casting/:dev, POST/GET /casting/:dev/player/*, /casting/:dev/transcode/*

mod discovery;
mod player;
mod static_devices;

use crate::Shared;
use axum::{
    extract::{Path as AxPath, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::Mutex;

pub use discovery::{extract_ssdp_location, parse_mdns_chromecast, parse_upnp_description};
pub use player::{casting_player, casting_transcode, roku_send};

#[derive(Clone, Debug)]
pub struct CastDevice {
    pub facility: String, // "MDNS" or "SSDP"
    pub id: String,
    pub name: String,
    pub host: String,
    pub location: String,
    pub dev_type: String, // "chromecast" or "tv"
    pub icon: String,
    #[allow(dead_code)]
    pub port: u16,
    pub av_transport_url: Option<String>,
    pub rendering_control_url: Option<String>,
}

impl CastDevice {
    pub fn to_json(&self) -> Value {
        json!({
            "facility": self.facility,
            "id": self.id,
            "name": self.name,
            "host": self.host,
            "location": self.location,
            "type": self.dev_type,
            "icon": self.icon,
            "playerUIRoles": ["playpause", "seek", "dub", "subtitles", "volume"],
            "usePlayerUI": true,
            "onlyHtml5Formats": false
        })
    }
}

#[derive(Clone, Debug)]
pub struct MediaStatus {
    pub audio: Vec<Value>,
    pub audio_track: Option<Value>,
    pub volume: u64,
    pub time: f64,
    pub paused: bool,
    pub state: u8, // 0=NothingSpecial,1=Opening,2=Buffering,3=Playing,4=Paused,5=Stopped,6=Ended,7=Error
    pub length: f64,
    pub source: Option<String>,
    pub subtitles_src: Option<String>,
    pub subtitles_delay: f64,
    pub subtitles_size: u64,
    /// Playable URL last handed to a Chromecast (HLS through this server).
    pub cast_url: Option<String>,
}

impl Default for MediaStatus {
    fn default() -> Self {
        Self {
            audio: Vec::new(),
            audio_track: None,
            volume: 100,
            time: 0.0,
            paused: false,
            state: 5,
            length: 0.0,
            source: None,
            subtitles_src: None,
            subtitles_delay: 0.0,
            subtitles_size: 2,
            cast_url: None,
        }
    }
}

impl MediaStatus {
    pub fn to_json(&self) -> Value {
        json!({
            "audio": self.audio,
            "audioTrack": self.audio_track,
            "volume": self.volume,
            "time": self.time,
            "paused": self.paused,
            "state": self.state,
            "length": self.length,
            "source": self.source,
            "subtitlesSrc": self.subtitles_src,
            "subtitlesDelay": self.subtitles_delay,
            "subtitlesSize": self.subtitles_size
        })
    }
}

pub struct CastingManager {
    pub devices: Mutex<HashMap<String, CastDevice>>,
    pub players: Mutex<HashMap<String, MediaStatus>>,
    http: reqwest::Client,
}

impl CastingManager {
    pub fn new(http: reqwest::Client) -> Arc<Self> {
        Arc::new(Self {
            devices: Mutex::new(HashMap::new()),
            players: Mutex::new(HashMap::new()),
            http,
        })
    }

    pub fn spawn_discovery(self: &Arc<Self>) {
        // Fixed device list (CAST_DEVICES), probed by unicast. Works on bridge networks.
        let mgr_static = self.clone();
        tokio::spawn(async move {
            loop {
                mgr_static.probe_static().await;
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });
        // Multicast discovery is opt-in: it only works with host networking.
        if crate::config::env_or("CASTING_MULTICAST", "0") != "1" {
            return;
        }
        let mgr_mdns = self.clone();
        tokio::spawn(async move {
            loop {
                let _ = mgr_mdns.run_mdns_probe().await;
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });
        let mgr_ssdp = self.clone();
        tokio::spawn(async move {
            loop {
                let _ = mgr_ssdp.run_ssdp_probe().await;
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });
    }

    pub fn http(&self) -> &reqwest::Client {
        &self.http
    }

    /// DLNA SOAP call that reports HTTP errors and UPnP faults.
    pub(crate) async fn dlna(
        &self,
        control_url: &str,
        service: &str,
        action: &str,
        body_inner: &str,
    ) -> Result<String, String> {
        let envelope = format!(
            r#"<?xml version="1.0" encoding="utf-8"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/"><s:Body><u:{action} xmlns:u="{service}">{body_inner}</u:{action}></s:Body></s:Envelope>"#
        );
        let resp = self
            .http
            .post(control_url)
            .timeout(Duration::from_secs(5))
            .header("Content-Type", r#"text/xml; charset="utf-8""#)
            .header("SOAPACTION", format!(r#""{}#{}""#, service, action))
            .body(envelope)
            .send()
            .await
            .map_err(|e| format!("DLNA {} failed: {}", action, e.without_url()))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() || text.contains("<errorCode>") {
            return Err(format!(
                "DLNA {} refused (HTTP {})",
                action,
                status.as_u16()
            ));
        }
        Ok(text)
    }

    /// Build a DNS PTR query packet for _googlecast._tcp.local
    fn build_mdns_query() -> Vec<u8> {
        let mut pkt = vec![
            0x00, 0x00, // ID
            0x00, 0x00, // Flags (standard query)
            0x00, 0x01, // QDCOUNT = 1
            0x00, 0x00, // ANCOUNT
            0x00, 0x00, // NSCOUNT
            0x00, 0x00, // ARCOUNT
        ];
        for label in ["_googlecast", "_tcp", "local"] {
            pkt.push(label.len() as u8);
            pkt.extend_from_slice(label.as_bytes());
        }
        pkt.push(0x00); // root
        pkt.extend_from_slice(&[0x00, 0x0c]); // QTYPE = PTR (12)
        pkt.extend_from_slice(&[0x00, 0x01]); // QCLASS = IN (1)
        pkt
    }

    async fn run_mdns_probe(&self) -> Result<(), String> {
        let sock = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))
            .await
            .map_err(|e| e.to_string())?;
        let mcast = SocketAddrV4::new(Ipv4Addr::new(224, 0, 0, 251), 5353);
        let q = Self::build_mdns_query();
        let _ = sock.send_to(&q, mcast).await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let mut buf = [0u8; 4096];
        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                break;
            }
            match tokio::time::timeout(rem, sock.recv_from(&mut buf)).await {
                Ok(Ok((n, src))) => {
                    if let Some(dev) = parse_mdns_chromecast(&buf[..n], src) {
                        self.devices.lock().await.insert(dev.id.clone(), dev);
                    }
                }
                _ => break,
            }
        }
        Ok(())
    }

    async fn run_ssdp_probe(&self) -> Result<(), String> {
        let sock = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0))
            .await
            .map_err(|e| e.to_string())?;
        let mcast = SocketAddrV4::new(Ipv4Addr::new(239, 255, 255, 250), 1900);
        for st in [
            "urn:schemas-upnp-org:device:MediaRenderer:1",
            "urn:schemas-upnp-org:service:AVTransport:1",
        ] {
            let msg = format!(
                "M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nMX: 2\r\nST: {}\r\n\r\n",
                st
            );
            let _ = sock.send_to(msg.as_bytes(), mcast).await;
        }

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let mut buf = [0u8; 4096];
        let mut locations = Vec::new();
        loop {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                break;
            }
            match tokio::time::timeout(rem, sock.recv_from(&mut buf)).await {
                Ok(Ok((n, _))) => {
                    let txt = String::from_utf8_lossy(&buf[..n]);
                    if let Some(loc) = extract_ssdp_location(&txt) {
                        if !locations.contains(&loc) {
                            locations.push(loc);
                        }
                    }
                }
                _ => break,
            }
        }

        for loc in locations {
            if let Ok(resp) = self
                .http
                .get(&loc)
                .timeout(Duration::from_secs(3))
                .send()
                .await
            {
                if let Ok(xml) = resp.text().await {
                    if let Some(dev) = parse_upnp_description(&loc, &xml) {
                        self.devices.lock().await.insert(dev.id.clone(), dev);
                    }
                }
            }
        }
        Ok(())
    }
}

pub async fn casting_list(State(app): State<Shared>) -> Response {
    let devs = app.casting.devices.lock().await;
    let list: Vec<Value> = devs.values().map(|d| d.to_json()).collect();
    Json(list).into_response()
}

/// GET /casting/:devID — single device JSON or 404 "Device not found".
pub async fn casting_device(State(app): State<Shared>, AxPath(dev_id): AxPath<String>) -> Response {
    let devs = app.casting.devices.lock().await;
    match devs.get(&dev_id) {
        Some(d) => Json(d.to_json()).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            [(header::CONTENT_TYPE, "text/plain; charset=utf8")],
            "Device not found",
        )
            .into_response(),
    }
}
