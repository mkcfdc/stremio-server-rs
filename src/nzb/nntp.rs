use super::parser::decode_yenc;
use super::{NntpServerCfg, NzbEntry, NzbFile};
use crate::Shared;
use axum::body::Bytes;
use rustls::{ClientConfig, RootCertStore};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

fn shared_tls_connector() -> TlsConnector {
    static CONNECTOR: OnceLock<TlsConnector> = OnceLock::new();
    CONNECTOR
        .get_or_init(|| {
            let mut roots = RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            #[allow(deprecated)]
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let cfg = ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .expect("default TLS protocol versions")
                .with_root_certificates(roots)
                .with_no_client_auth();
            TlsConnector::from(Arc::new(cfg))
        })
        .clone()
}

trait AsyncRw: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncRw for T {}

pub(super) async fn nntp_fetch_body(
    srv: &NntpServerCfg,
    message_id: &str,
) -> Result<Vec<u8>, String> {
    let addr = format!("{}:{}", srv.host, srv.port);
    let tcp = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(&addr))
        .await
        .map_err(|_| "nntp connect timeout".to_string())?
        .map_err(|e| format!("nntp connect: {}", e))?;

    let stream: Box<dyn AsyncRw> = if srv.tls {
        let connector = shared_tls_connector();
        let sni = rustls::pki_types::ServerName::try_from(srv.host.clone())
            .map_err(|_| "invalid nntp hostname".to_string())?;
        let tls = tokio::time::timeout(Duration::from_secs(10), connector.connect(sni, tcp))
            .await
            .map_err(|_| "nntp tls timeout".to_string())?
            .map_err(|e| format!("nntp tls: {}", e))?;
        Box::new(tls)
    } else {
        Box::new(tcp)
    };

    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader
        .read_line(&mut line)
        .await
        .map_err(|e| format!("nntp greeting: {}", e))?;
    if !line.starts_with("200") && !line.starts_with("201") {
        return Err("nntp bad greeting".into());
    }

    if !srv.user.is_empty() {
        let cmd = format!("AUTHINFO USER {}\r\n", srv.user);
        reader
            .get_mut()
            .write_all(cmd.as_bytes())
            .await
            .map_err(|e| format!("nntp auth user write: {}", e))?;
        line.clear();
        reader
            .read_line(&mut line)
            .await
            .map_err(|e| e.to_string())?;
        if line.starts_with("381") {
            let pcmd = format!("AUTHINFO PASS {}\r\n", srv.pass);
            reader
                .get_mut()
                .write_all(pcmd.as_bytes())
                .await
                .map_err(|e| format!("nntp auth pass write: {}", e))?;
            line.clear();
            reader
                .read_line(&mut line)
                .await
                .map_err(|e| e.to_string())?;
            if !line.starts_with("281") {
                return Err("nntp auth failed".into());
            }
        } else if !line.starts_with("281") {
            return Err("nntp auth user rejected".into());
        }
    }

    let mid = if message_id.starts_with('<') {
        message_id.to_string()
    } else {
        format!("<{}>", message_id)
    };
    let bcmd = format!("BODY {}\r\n", mid);
    reader
        .get_mut()
        .write_all(bcmd.as_bytes())
        .await
        .map_err(|e| format!("nntp body write: {}", e))?;
    line.clear();
    reader
        .read_line(&mut line)
        .await
        .map_err(|e| e.to_string())?;
    if !line.starts_with("222") {
        return Err(format!("nntp article not found ({})", line.trim()));
    }

    let mut raw = Vec::new();
    let mut buf = Vec::new();
    loop {
        buf.clear();
        let n = reader
            .read_until(b'\n', &mut buf)
            .await
            .map_err(|e| format!("nntp body read: {}", e))?;
        if n == 0 {
            break;
        }
        if buf == b".\r\n" || buf == b".\n" {
            break;
        }
        let slice = if buf.starts_with(b"..") {
            &buf[1..]
        } else {
            &buf[..]
        };
        raw.extend_from_slice(slice);
    }
    let _ = reader.get_mut().write_all(b"QUIT\r\n").await;
    Ok(raw)
}

pub(super) async fn fetch_file_bytes(
    app: &Shared,
    entry: &NzbEntry,
    file: &NzbFile,
) -> Result<Vec<u8>, String> {
    if entry.servers.is_empty() {
        return Err("no NNTP servers configured for this NZB".into());
    }
    let mut assembled = Vec::with_capacity(file.estimated_size as usize);
    for seg in &file.segments {
        if let Some(cached) = app.nzb.seg_cache.lock().await.get(&seg.message_id).cloned() {
            assembled.extend_from_slice(&cached);
            continue;
        }
        let mut decoded_opt: Option<Vec<u8>> = None;
        let mut last_err = String::from("no NNTP server succeeded");
        for srv in &entry.servers {
            match nntp_fetch_body(srv, &seg.message_id).await {
                Ok(raw) => {
                    let dec = decode_yenc(&raw).unwrap_or(raw);
                    decoded_opt = Some(dec);
                    break;
                }
                Err(e) => last_err = e,
            }
        }
        let dec = decoded_opt.ok_or(last_err)?;
        {
            let mut cache = app.nzb.seg_cache.lock().await;
            if cache.len() > 256 {
                cache.clear();
            }
            cache.insert(seg.message_id.clone(), Bytes::from(dec.clone()));
        }
        assembled.extend_from_slice(&dec);
    }
    Ok(assembled)
}
