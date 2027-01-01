//! Native Chromecast CastV2 protocol client over TLS (port 8009).
//!
//! Implements:
//! - 4-byte big-endian length-prefixed protobuf CastMessage framing
//! - Self-signed device TLS verification (Chromecast uses device-issued certs)
//! - Namespaces: connection, heartbeat, receiver, media
//! - Commands: GET_STATUS (read-only), LAUNCH Default Media Receiver (CC1AD845),
//!   LOAD, PLAY, PAUSE, SEEK, STOP, SET_VOLUME.

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, Error as TlsError, SignatureScheme};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;

pub const NS_CONNECTION: &str = "urn:x-cast:com.google.cast.tp.connection";
pub const NS_HEARTBEAT: &str = "urn:x-cast:com.google.cast.tp.heartbeat";
pub const NS_RECEIVER: &str = "urn:x-cast:com.google.cast.receiver";
pub const NS_MEDIA: &str = "urn:x-cast:com.google.cast.media";
fn subtitle_track(sub: &str) -> Value {
    json!({
        "trackId": 1,
        "type": "TEXT",
        "trackContentId": sub,
        "trackContentType": "text/vtt",
        "name": "Subtitles",
        "subtype": "SUBTITLES"
    })
}

pub const DEFAULT_MEDIA_RECEIVER_APP_ID: &str = "CC1AD845";
const SENDER_ID: &str = "sender-0";
const RECEIVER_ID: &str = "receiver-0";

static REQ_ID: AtomicU64 = AtomicU64::new(1);
fn next_req_id() -> u64 {
    REQ_ID.fetch_add(1, Ordering::Relaxed)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CastMessage {
    pub protocol_version: u32, // 0 = CASTV2_1_0
    pub source_id: String,
    pub destination_id: String,
    pub namespace: String,
    pub payload_type: u32, // 0 = STRING, 1 = BINARY
    pub payload_utf8: Option<String>,
    pub payload_binary: Option<Vec<u8>>,
}

impl CastMessage {
    pub fn utf8(dest: &str, namespace: &str, payload: &Value) -> Self {
        Self {
            protocol_version: 0,
            source_id: SENDER_ID.to_string(),
            destination_id: dest.to_string(),
            namespace: namespace.to_string(),
            payload_type: 0,
            payload_utf8: Some(payload.to_string()),
            payload_binary: None,
        }
    }

    pub fn encode_protobuf(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(128);
        // field 1: protocol_version (varint, wire type 0)
        encode_varint_field(&mut buf, 1, self.protocol_version as u64);
        // field 2: source_id (string, wire type 2)
        encode_bytes_field(&mut buf, 2, self.source_id.as_bytes());
        // field 3: destination_id (string, wire type 2)
        encode_bytes_field(&mut buf, 3, self.destination_id.as_bytes());
        // field 4: namespace (string, wire type 2)
        encode_bytes_field(&mut buf, 4, self.namespace.as_bytes());
        // field 5: payload_type (varint, wire type 0)
        encode_varint_field(&mut buf, 5, self.payload_type as u64);
        // field 6: payload_utf8 (string, wire type 2)
        if let Some(ref s) = self.payload_utf8 {
            encode_bytes_field(&mut buf, 6, s.as_bytes());
        }
        // field 7: payload_binary (bytes, wire type 2)
        if let Some(ref b) = self.payload_binary {
            encode_bytes_field(&mut buf, 7, b);
        }
        buf
    }

    pub fn encode_framed(&self) -> Vec<u8> {
        let body = self.encode_protobuf();
        let mut out = Vec::with_capacity(4 + body.len());
        out.extend_from_slice(&(body.len() as u32).to_be_bytes());
        out.extend_from_slice(&body);
        out
    }

    pub fn decode_protobuf(data: &[u8]) -> Result<Self, String> {
        let mut pos = 0;
        let mut msg = Self {
            protocol_version: 0,
            source_id: String::new(),
            destination_id: String::new(),
            namespace: String::new(),
            payload_type: 0,
            payload_utf8: None,
            payload_binary: None,
        };
        while pos < data.len() {
            let tag = decode_varint(data, &mut pos)?;
            let field_num = tag >> 3;
            let wire_type = tag & 0x07;
            match wire_type {
                0 => {
                    let v = decode_varint(data, &mut pos)? as u32;
                    match field_num {
                        1 => msg.protocol_version = v,
                        5 => msg.payload_type = v,
                        _ => {}
                    }
                }
                2 => {
                    let len = decode_varint(data, &mut pos)? as usize;
                    if pos + len > data.len() {
                        return Err("truncated protobuf length-delimited field".into());
                    }
                    let slice = &data[pos..pos + len];
                    pos += len;
                    match field_num {
                        2 => msg.source_id = String::from_utf8_lossy(slice).into_owned(),
                        3 => msg.destination_id = String::from_utf8_lossy(slice).into_owned(),
                        4 => msg.namespace = String::from_utf8_lossy(slice).into_owned(),
                        6 => msg.payload_utf8 = Some(String::from_utf8_lossy(slice).into_owned()),
                        7 => msg.payload_binary = Some(slice.to_vec()),
                        _ => {}
                    }
                }
                1 => {
                    if pos + 8 > data.len() {
                        return Err("truncated 64-bit field".into());
                    }
                    pos += 8;
                }
                5 => {
                    if pos + 4 > data.len() {
                        return Err("truncated 32-bit field".into());
                    }
                    pos += 4;
                }
                _ => return Err(format!("unsupported protobuf wire type {}", wire_type)),
            }
        }
        Ok(msg)
    }

    pub fn json_payload(&self) -> Option<Value> {
        self.payload_utf8
            .as_deref()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
    }
}

fn encode_varint(buf: &mut Vec<u8>, mut v: u64) {
    loop {
        let mut byte = (v & 0x7F) as u8;
        v >>= 7;
        if v != 0 {
            byte |= 0x80;
        }
        buf.push(byte);
        if v == 0 {
            break;
        }
    }
}

fn encode_varint_field(buf: &mut Vec<u8>, field_num: u64, v: u64) {
    encode_varint(buf, field_num << 3);
    encode_varint(buf, v);
}

fn encode_bytes_field(buf: &mut Vec<u8>, field_num: u64, bytes: &[u8]) {
    encode_varint(buf, (field_num << 3) | 2);
    encode_varint(buf, bytes.len() as u64);
    buf.extend_from_slice(bytes);
}

fn decode_varint(data: &[u8], pos: &mut usize) -> Result<u64, String> {
    let mut result: u64 = 0;
    let mut shift = 0u32;
    loop {
        if *pos >= data.len() {
            return Err("unexpected EOF in varint".into());
        }
        let b = data[*pos];
        *pos += 1;
        result |= ((b & 0x7F) as u64) << shift;
        if (b & 0x80) == 0 {
            return Ok(result);
        }
        shift += 7;
        if shift >= 64 {
            return Err("varint overflow".into());
        }
    }
}

/// Chromecasts present self-signed device certificates on LAN port 8009.
#[derive(Debug)]
struct NoCertVerify;

impl ServerCertVerifier for NoCertVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::RSA_PKCS1_SHA384,
            SignatureScheme::RSA_PKCS1_SHA512,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::RSA_PSS_SHA384,
            SignatureScheme::RSA_PSS_SHA512,
            SignatureScheme::ED25519,
        ]
    }
}

#[derive(Debug, Clone, Default)]
pub struct CastStatusSnapshot {
    pub volume_pct: Option<u64>,
    pub muted: bool,
    pub transport_id: Option<String>,
    pub session_id: Option<String>,
    pub media_session_id: Option<i64>,
    pub player_state: Option<String>, // "IDLE", "BUFFERING", "PLAYING", "PAUSED"
    pub current_time: Option<f64>,
    pub duration: Option<f64>,
}

pub struct CastV2Conn {
    stream: TlsStream<TcpStream>,
}

impl CastV2Conn {
    pub async fn connect(host: &str, port: u16) -> Result<Self, String> {
        let addr = format!("{}:{}", host, if port == 0 { 8009 } else { port });
        let tcp = tokio::time::timeout(Duration::from_secs(4), TcpStream::connect(&addr))
            .await
            .map_err(|_| "castv2 tcp connect timeout".to_string())?
            .map_err(|e| format!("castv2 tcp connect: {}", e))?;
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let cfg = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| format!("castv2 tls cfg: {}", e))?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertVerify))
            .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(cfg));
        let sni = ServerName::try_from(host.to_string())
            .unwrap_or_else(|_| ServerName::try_from("chromecast.local".to_string()).unwrap());
        let stream = tokio::time::timeout(Duration::from_secs(4), connector.connect(sni, tcp))
            .await
            .map_err(|_| "castv2 tls handshake timeout".to_string())?
            .map_err(|e| format!("castv2 tls handshake: {}", e))?;
        let mut conn = Self { stream };
        conn.send_json(RECEIVER_ID, NS_CONNECTION, &json!({"type": "CONNECT"}))
            .await?;
        Ok(conn)
    }

    pub async fn send_json(&mut self, dest: &str, ns: &str, payload: &Value) -> Result<(), String> {
        let framed = CastMessage::utf8(dest, ns, payload).encode_framed();
        self.stream
            .write_all(&framed)
            .await
            .map_err(|e| format!("castv2 write: {}", e))?;
        self.stream
            .flush()
            .await
            .map_err(|e| format!("castv2 flush: {}", e))?;
        Ok(())
    }

    pub async fn recv_msg(&mut self, timeout: Duration) -> Result<CastMessage, String> {
        let mut len_buf = [0u8; 4];
        tokio::time::timeout(timeout, self.stream.read_exact(&mut len_buf))
            .await
            .map_err(|_| "castv2 read timeout".to_string())?
            .map_err(|e| format!("castv2 read len: {}", e))?;
        let len = u32::from_be_bytes(len_buf) as usize;
        if len > 2 * 1024 * 1024 {
            return Err("castv2 frame too large".into());
        }
        let mut body = vec![0u8; len];
        tokio::time::timeout(timeout, self.stream.read_exact(&mut body))
            .await
            .map_err(|_| "castv2 read body timeout".to_string())?
            .map_err(|e| format!("castv2 read body: {}", e))?;
        let msg = CastMessage::decode_protobuf(&body)?;
        // Auto-answer heartbeat PING
        if msg.namespace == NS_HEARTBEAT {
            if let Some(v) = msg.json_payload() {
                if v.get("type").and_then(|t| t.as_str()) == Some("PING") {
                    let _ = self
                        .send_json(&msg.source_id, NS_HEARTBEAT, &json!({"type": "PONG"}))
                        .await;
                }
            }
        }
        Ok(msg)
    }

    pub async fn get_receiver_status(&mut self) -> Result<CastStatusSnapshot, String> {
        let rid = next_req_id();
        self.send_json(
            RECEIVER_ID,
            NS_RECEIVER,
            &json!({"type": "GET_STATUS", "requestId": rid}),
        )
        .await?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
        while tokio::time::Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            let msg = self.recv_msg(rem).await?;
            if msg.namespace == NS_RECEIVER {
                if let Some(v) = msg.json_payload() {
                    if v.get("type").and_then(|t| t.as_str()) == Some("RECEIVER_STATUS") {
                        return Ok(parse_receiver_status(&v));
                    }
                }
            }
        }
        Err("castv2 RECEIVER_STATUS timeout".into())
    }

    pub async fn get_full_status(&mut self) -> Result<CastStatusSnapshot, String> {
        let mut snap = self.get_receiver_status().await?;
        if let Some(ref tid) = snap.transport_id.clone() {
            let _ = self
                .send_json(tid, NS_CONNECTION, &json!({"type": "CONNECT"}))
                .await;
            let rid = next_req_id();
            if self
                .send_json(
                    tid,
                    NS_MEDIA,
                    &json!({"type": "GET_STATUS", "requestId": rid}),
                )
                .await
                .is_ok()
            {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
                while tokio::time::Instant::now() < deadline {
                    let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                    let Ok(msg) = self.recv_msg(rem).await else {
                        break;
                    };
                    if msg.namespace == NS_MEDIA {
                        if let Some(v) = msg.json_payload() {
                            if v.get("type").and_then(|t| t.as_str()) == Some("MEDIA_STATUS") {
                                merge_media_status(&mut snap, &v);
                                break;
                            }
                        }
                    }
                }
            }
        }
        Ok(snap)
    }

    pub async fn set_volume(&mut self, vol_pct: u64) -> Result<(), String> {
        let level = (vol_pct.min(100) as f64) / 100.0;
        let rid = next_req_id();
        self.send_json(
            RECEIVER_ID,
            NS_RECEIVER,
            &json!({
                "type": "SET_VOLUME",
                "requestId": rid,
                "volume": { "level": level, "muted": false }
            }),
        )
        .await
    }

    /// Launch (or reuse) the Default Media Receiver and LOAD `media_url`.
    /// `start_secs` is the start position in seconds. With `hls`, the receiver is told
    /// the stream is HLS (`hlsSegmentFormat`/`hlsVideoSegmentFormat` TS).
    /// Waits for MEDIA_STATUS or LOAD_FAILED so a refused load is reported as an error.
    pub async fn launch_and_load_at(
        &mut self,
        media_url: &str,
        content_type: &str,
        subtitles_url: Option<&str>,
        start_secs: f64,
        hls: bool,
    ) -> Result<CastStatusSnapshot, String> {
        let rid = next_req_id();
        self.send_json(
            RECEIVER_ID,
            NS_RECEIVER,
            &json!({
                "type": "LAUNCH",
                "requestId": rid,
                "appId": DEFAULT_MEDIA_RECEIVER_APP_ID
            }),
        )
        .await?;
        let mut snap = CastStatusSnapshot::default();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        while tokio::time::Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            let msg = self.recv_msg(rem).await?;
            if msg.namespace == NS_RECEIVER {
                if let Some(v) = msg.json_payload() {
                    if v.get("type").and_then(|t| t.as_str()) == Some("RECEIVER_STATUS") {
                        snap = parse_receiver_status(&v);
                        if snap.transport_id.is_some() {
                            break;
                        }
                    }
                }
            }
        }
        let tid = snap
            .transport_id
            .clone()
            .ok_or_else(|| "castv2 LAUNCH did not return transportId".to_string())?;
        self.send_json(&tid, NS_CONNECTION, &json!({"type": "CONNECT"}))
            .await?;
        let mut media = json!({
            "contentId": media_url,
            "streamType": "BUFFERED",
            "contentType": content_type
        });
        if hls {
            media["hlsSegmentFormat"] = json!("ts");
            media["hlsVideoSegmentFormat"] = json!("mpeg2_ts");
        }
        let mut active = json!([]);
        if let Some(sub) = subtitles_url {
            media["tracks"] = json!([subtitle_track(sub)]);
            active = json!([1]);
        }
        let load_rid = next_req_id();
        self.send_json(
            &tid,
            NS_MEDIA,
            &json!({
                "type": "LOAD",
                "requestId": load_rid,
                "autoplay": true,
                "currentTime": start_secs.max(0.0),
                "activeTrackIds": active,
                "media": media
            }),
        )
        .await?;
        self.wait_media_reply(load_rid, &mut snap).await?;
        Ok(snap)
    }

    /// Wait for the MEDIA_STATUS answering `rid`, or fail on LOAD_FAILED / errors.
    async fn wait_media_reply(
        &mut self,
        _rid: u64,
        snap: &mut CastStatusSnapshot,
    ) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        while tokio::time::Instant::now() < deadline {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            let msg = self.recv_msg(rem).await?;
            if msg.namespace != NS_MEDIA {
                continue;
            }
            let Some(v) = msg.json_payload() else {
                continue;
            };
            let ty = v.get("type").and_then(|t| t.as_str()).unwrap_or("");
            match ty {
                "LOAD_FAILED" | "LOAD_CANCELLED" | "INVALID_REQUEST" | "INVALID_PLAYER_STATE" => {
                    let reason = v
                        .get("detailedErrorCode")
                        .map(|c| c.to_string())
                        .unwrap_or_default();
                    return Err(format!("Chromecast refused the media ({ty} {reason})"));
                }
                "MEDIA_STATUS" => {
                    merge_media_status(snap, &v);
                    let idle_error = v
                        .get("status")
                        .and_then(|s| s.as_array())
                        .and_then(|a| a.first())
                        .map(|st| {
                            st.get("playerState").and_then(|p| p.as_str()) == Some("IDLE")
                                && st.get("idleReason").and_then(|p| p.as_str()) == Some("ERROR")
                        })
                        .unwrap_or(false);
                    if idle_error {
                        return Err("Chromecast could not play the media".into());
                    }
                    return Ok(());
                }
                _ => {}
            }
        }
        Err("castv2 LOAD timeout".into())
    }

    /// Replace the subtitle tracks of the current media (used when subtitles are
    /// chosen after playback started). Reloads at the current position.
    pub async fn set_subtitles(
        &mut self,
        media_url: &str,
        content_type: &str,
        subtitles_url: Option<&str>,
        hls: bool,
        fallback_secs: f64,
    ) -> Result<(), String> {
        let cur = self.get_full_status().await?;
        let pos = cur.current_time.unwrap_or(fallback_secs);
        self.launch_and_load_at(media_url, content_type, subtitles_url, pos, hls)
            .await
            .map(|_| ())
    }

    pub async fn media_cmd(
        &mut self,
        cmd_type: &str,
        seek_time: Option<f64>,
    ) -> Result<(), String> {
        let snap = self.get_full_status().await?;
        let Some(tid) = snap.transport_id else {
            return Ok(());
        };
        if cmd_type == "STOP_APP" {
            if let Some(sid) = snap.session_id {
                let rid = next_req_id();
                self.send_json(
                    RECEIVER_ID,
                    NS_RECEIVER,
                    &json!({"type": "STOP", "requestId": rid, "sessionId": sid}),
                )
                .await?;
            }
            return Ok(());
        }
        let Some(msid) = snap.media_session_id else {
            return Ok(());
        };
        let rid = next_req_id();
        let mut payload = json!({
            "type": cmd_type,
            "requestId": rid,
            "mediaSessionId": msid
        });
        if let Some(t) = seek_time {
            payload["currentTime"] = json!(t);
        }
        self.send_json(&tid, NS_MEDIA, &payload).await
    }
}

pub fn parse_receiver_status(v: &Value) -> CastStatusSnapshot {
    let mut snap = CastStatusSnapshot::default();
    if let Some(vol) = v.pointer("/status/volume") {
        if let Some(lvl) = vol.get("level").and_then(|x| x.as_f64()) {
            snap.volume_pct = Some((lvl * 100.0).round().clamp(0.0, 100.0) as u64);
        }
        snap.muted = vol.get("muted").and_then(|x| x.as_bool()).unwrap_or(false);
    }
    if let Some(apps) = v.pointer("/status/applications").and_then(|a| a.as_array()) {
        if let Some(app) = apps.first() {
            snap.transport_id = app
                .get("transportId")
                .and_then(|x| x.as_str())
                .map(|s| s.to_string());
            snap.session_id = app
                .get("sessionId")
                .and_then(|x| x.as_str())
                .map(|s| s.to_string());
        }
    }
    snap
}

pub fn merge_media_status(snap: &mut CastStatusSnapshot, v: &Value) {
    if let Some(st) = v
        .get("status")
        .and_then(|a| a.as_array())
        .and_then(|a| a.first())
    {
        snap.media_session_id = st.get("mediaSessionId").and_then(|x| x.as_i64());
        snap.player_state = st
            .get("playerState")
            .and_then(|x| x.as_str())
            .map(|s| s.to_string());
        snap.current_time = st.get("currentTime").and_then(|x| x.as_f64());
        snap.duration = st.pointer("/media/duration").and_then(|x| x.as_f64());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cast_message_protobuf_roundtrip() {
        let payload = json!({"type": "GET_STATUS", "requestId": 42});
        let msg = CastMessage::utf8("receiver-0", NS_RECEIVER, &payload);
        let framed = msg.encode_framed();
        let len = u32::from_be_bytes([framed[0], framed[1], framed[2], framed[3]]) as usize;
        assert_eq!(len, framed.len() - 4);
        let decoded = CastMessage::decode_protobuf(&framed[4..]).unwrap();
        assert_eq!(decoded.protocol_version, 0);
        assert_eq!(decoded.source_id, "sender-0");
        assert_eq!(decoded.destination_id, "receiver-0");
        assert_eq!(decoded.namespace, NS_RECEIVER);
        assert_eq!(decoded.payload_type, 0);
        assert_eq!(decoded.json_payload().unwrap(), payload);
    }

    #[test]
    fn parse_receiver_and_media_status_json() {
        let recv = json!({
            "type": "RECEIVER_STATUS",
            "status": {
                "volume": { "level": 0.45, "muted": false },
                "applications": [{ "appId": "CC1AD845", "sessionId": "sess-1", "transportId": "web-1" }]
            }
        });
        let mut snap = parse_receiver_status(&recv);
        assert_eq!(snap.volume_pct, Some(45));
        assert_eq!(snap.transport_id.as_deref(), Some("web-1"));
        assert_eq!(snap.session_id.as_deref(), Some("sess-1"));

        let media = json!({
            "type": "MEDIA_STATUS",
            "status": [{
                "mediaSessionId": 7,
                "playerState": "PLAYING",
                "currentTime": 12.5,
                "media": { "duration": 634.5 }
            }]
        });
        merge_media_status(&mut snap, &media);
        assert_eq!(snap.media_session_id, Some(7));
        assert_eq!(snap.player_state.as_deref(), Some("PLAYING"));
        assert_eq!(snap.current_time, Some(12.5));
        assert_eq!(snap.duration, Some(634.5));
    }
}
