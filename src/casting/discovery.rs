use super::CastDevice;
use std::net::SocketAddr;

fn read_dns_name(pkt: &[u8], mut offset: usize) -> Option<(String, usize)> {
    let mut parts = Vec::new();
    let mut jumped = false;
    let mut end_offset = offset;
    let mut guard = 0;
    while offset < pkt.len() && guard < 64 {
        guard += 1;
        let len = pkt[offset];
        if len == 0 {
            if !jumped {
                end_offset = offset + 1;
            }
            return Some((parts.join("."), end_offset));
        }
        if (len & 0xc0) == 0xc0 {
            if offset + 1 >= pkt.len() {
                return None;
            }
            let ptr = (((len & 0x3f) as usize) << 8) | (pkt[offset + 1] as usize);
            if !jumped {
                end_offset = offset + 2;
                jumped = true;
            }
            offset = ptr;
            continue;
        }
        let l = len as usize;
        if offset + 1 + l > pkt.len() {
            return None;
        }
        parts.push(String::from_utf8_lossy(&pkt[offset + 1..offset + 1 + l]).into_owned());
        offset += 1 + l;
    }
    None
}

pub fn parse_mdns_chromecast(pkt: &[u8], src: SocketAddr) -> Option<CastDevice> {
    if pkt.len() < 12 {
        return None;
    }
    let qd = u16::from_be_bytes([pkt[4], pkt[5]]) as usize;
    let an = u16::from_be_bytes([pkt[6], pkt[7]]) as usize;
    let ns = u16::from_be_bytes([pkt[8], pkt[9]]) as usize;
    let ar = u16::from_be_bytes([pkt[10], pkt[11]]) as usize;
    let mut off = 12;
    for _ in 0..qd {
        let (_, next) = read_dns_name(pkt, off)?;
        off = next + 4;
        if off > pkt.len() {
            return None;
        }
    }
    let mut is_googlecast = false;
    let mut ptr_name: Option<String> = None;
    let mut srv_target: Option<String> = None;
    let mut srv_port: u16 = 8009;
    let mut ip_addr: Option<String> = None;
    let mut friendly_name: Option<String> = None;
    let mut txt_id: Option<String> = None;

    for _ in 0..(an + ns + ar) {
        if off >= pkt.len() {
            break;
        }
        let (name, next) = read_dns_name(pkt, off)?;
        if next + 10 > pkt.len() {
            break;
        }
        let rtype = u16::from_be_bytes([pkt[next], pkt[next + 1]]);
        let rdlen = u16::from_be_bytes([pkt[next + 8], pkt[next + 9]]) as usize;
        let rdata_off = next + 10;
        if rdata_off + rdlen > pkt.len() {
            break;
        }
        if name.contains("_googlecast._tcp") {
            is_googlecast = true;
        }
        match rtype {
            12 => {
                // PTR
                if let Some((target, _)) = read_dns_name(pkt, rdata_off) {
                    if name.contains("_googlecast._tcp") {
                        ptr_name = Some(target);
                    }
                }
            }
            16 => {
                // TXT
                let mut t = rdata_off;
                while t < rdata_off + rdlen {
                    let tl = pkt[t] as usize;
                    t += 1;
                    if t + tl > rdata_off + rdlen {
                        break;
                    }
                    let kv = String::from_utf8_lossy(&pkt[t..t + tl]);
                    if let Some(v) = kv.strip_prefix("fn=") {
                        friendly_name = Some(v.to_string());
                    } else if let Some(v) = kv.strip_prefix("id=") {
                        txt_id = Some(v.to_string());
                    }
                    t += tl;
                }
            }
            33 => {
                // SRV
                if rdlen >= 6 {
                    srv_port = u16::from_be_bytes([pkt[rdata_off + 4], pkt[rdata_off + 5]]);
                    if let Some((target, _)) = read_dns_name(pkt, rdata_off + 6) {
                        srv_target = Some(target);
                    }
                }
            }
            1 => {
                // A
                if rdlen == 4 {
                    ip_addr = Some(format!(
                        "{}.{}.{}.{}",
                        pkt[rdata_off],
                        pkt[rdata_off + 1],
                        pkt[rdata_off + 2],
                        pkt[rdata_off + 3]
                    ));
                }
            }
            _ => {}
        }
        off = rdata_off + rdlen;
    }

    if !is_googlecast {
        return None;
    }
    let host = ip_addr.unwrap_or_else(|| src.ip().to_string());
    let id = srv_target
        .as_deref()
        .map(|t| t.strip_suffix(".local").unwrap_or(t).to_string())
        .or(txt_id)
        .unwrap_or_else(|| format!("chromecast-{}", host.replace('.', "-")));
    let name = friendly_name
        .or_else(|| {
            ptr_name
                .as_deref()
                .map(|p| p.split("._googlecast._tcp").next().unwrap_or(p).to_string())
        })
        .unwrap_or_else(|| id.clone());
    Some(CastDevice {
        facility: "MDNS".into(),
        id,
        name,
        host: host.clone(),
        location: host,
        dev_type: "chromecast".into(),
        icon: "chromecast".into(),
        port: srv_port,
        av_transport_url: None,
        rendering_control_url: None,
    })
}

pub fn extract_ssdp_location(response: &str) -> Option<String> {
    for line in response.lines() {
        let trimmed = line.trim();
        if let Some((k, v)) = trimmed.split_once(':') {
            if k.eq_ignore_ascii_case("location") {
                let loc = v.trim();
                if loc.starts_with("http://") || loc.starts_with("https://") {
                    return Some(loc.to_string());
                }
            }
        }
    }
    None
}

fn xml_tag<'a>(xml: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{}>", tag);
    let close = format!("</{}>", tag);
    let s = xml.find(&open)? + open.len();
    let e = xml[s..].find(&close)?;
    Some(xml[s..s + e].trim())
}

fn resolve_url(base: &str, path: &str) -> String {
    if path.starts_with("http://") || path.starts_with("https://") {
        return path.to_string();
    }
    let origin = if let Some(pos) = base.find("://") {
        let rest = &base[pos + 3..];
        let slash = rest.find('/').unwrap_or(rest.len());
        &base[..pos + 3 + slash]
    } else {
        base
    };
    if path.starts_with('/') {
        format!("{}{}", origin, path)
    } else {
        format!("{}/{}", origin, path)
    }
}

pub fn parse_upnp_description(location: &str, xml: &str) -> Option<CastDevice> {
    let dev_type_raw = xml_tag(xml, "deviceType").unwrap_or("");
    if !dev_type_raw.contains("MediaRenderer") && !xml.contains("AVTransport") {
        return None;
    }
    let udn = xml_tag(xml, "UDN")?;
    let id = udn.strip_prefix("uuid:").unwrap_or(udn).to_string();
    let name = xml_tag(xml, "friendlyName").unwrap_or(&id).to_string();
    let host = location
        .split("://")
        .nth(1)
        .unwrap_or("")
        .split('/')
        .next()
        .unwrap_or("")
        .split(':')
        .next()
        .unwrap_or("")
        .to_string();

    let mut av_transport_url = None;
    let mut rendering_control_url = None;
    for chunk in xml.split("<service>") {
        if chunk.contains("AVTransport") {
            if let Some(ctrl) = xml_tag(chunk, "controlURL") {
                av_transport_url = Some(resolve_url(location, ctrl));
            }
        }
        if chunk.contains("RenderingControl") {
            if let Some(ctrl) = xml_tag(chunk, "controlURL") {
                rendering_control_url = Some(resolve_url(location, ctrl));
            }
        }
    }

    Some(CastDevice {
        facility: "SSDP".into(),
        id,
        name,
        host,
        location: location.to_string(),
        dev_type: "tv".into(),
        icon: "tv".into(),
        port: 0,
        av_transport_url,
        rendering_control_url,
    })
}
