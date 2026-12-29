//! lz-string compressed query payloads used by Stremio clients.
use axum::{
    body::Body,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::Value;

const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+-$";
const MAX_OUTPUT: usize = 4 * 1024 * 1024;

struct Bits {
    values: Vec<u8>,
    index: usize,
    pos: u32,
    val: u8,
}

impl Bits {
    fn read(&mut self, n: u32) -> Option<usize> {
        if n > 24 {
            return None;
        }
        let mut out = 0usize;
        for i in 0..n {
            if (self.val as u32 & self.pos) != 0 {
                out |= 1 << i;
            }
            self.pos >>= 1;
            if self.pos == 0 {
                self.pos = 32;
                self.val = if self.index < self.values.len() {
                    self.values[self.index]
                } else {
                    0
                };
                self.index += 1;
            }
        }
        Some(out)
    }
}

/// Decode lz-string's compressToEncodedURIComponent format (UTF-16 code units).
pub fn decompress(input: &str) -> Option<String> {
    if input.is_empty() || input.len() > MAX_OUTPUT {
        return None;
    }
    let mut values = Vec::with_capacity(input.len());
    for c in input.bytes() {
        let c = if c == b' ' { b'+' } else { c };
        values.push(ALPHABET.iter().position(|&x| x == c)? as u8);
    }
    let mut bits = Bits {
        val: values[0],
        values,
        index: 1,
        pos: 32,
    };
    let first: Vec<u16> = match bits.read(2)? {
        0 => vec![bits.read(8)? as u16],
        1 => vec![bits.read(16)? as u16],
        2 => return Some(String::new()),
        _ => return None,
    };
    let mut dict: Vec<Option<Vec<u16>>> = vec![None, None, None, Some(first.clone())];
    let mut dict_units = first.len();
    let mut w = first.clone();
    let mut out = first;
    let mut enlarge_in: usize = 4;
    let mut num_bits = 3u32;

    loop {
        if bits.index > bits.values.len() {
            return None;
        }
        let mut c = bits.read(num_bits)?;
        match c {
            0 | 1 => {
                let ch = bits.read(if c == 0 { 8 } else { 16 })? as u16;
                dict.push(Some(vec![ch]));
                dict_units += 1;
                c = dict.len() - 1;
                enlarge_in -= 1;
            }
            2 => return String::from_utf16(&out).ok(),
            _ => {}
        }
        if enlarge_in == 0 {
            enlarge_in = 1usize << num_bits;
            num_bits += 1;
        }
        let entry = if let Some(Some(e)) = dict.get(c) {
            e.clone()
        } else if c == dict.len() {
            let mut e = w.clone();
            e.push(*w.first()?);
            e
        } else {
            return None;
        };
        out.extend_from_slice(&entry);
        let mut next = w;
        next.push(*entry.first()?);
        dict_units += next.len();
        dict.push(Some(next));
        if out.len() > MAX_OUTPUT || dict_units > MAX_OUTPUT * 4 {
            return None;
        }
        w = entry;
        enlarge_in -= 1;
        if enlarge_in == 0 {
            enlarge_in = 1usize << num_bits;
            num_bits += 1;
        }
    }
}

pub struct LzPayload {
    pub key: String,
    pub data: Value,
}

pub fn error(msg: &'static str) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        [(header::CONTENT_TYPE, "text/plain")],
        msg,
    )
        .into_response()
}

/// Returns None when the request has no lz parameter.
pub fn parse(q: &str) -> Option<Result<LzPayload, Response>> {
    let (_, raw) = q
        .split('&')
        .map(|p| p.split_once('=').unwrap_or((p, "")))
        .find(|(k, _)| *k == "lz")?;
    if raw.is_empty() {
        return None;
    }
    // Express treats an unescaped '+' in a query as a space. Hash the value
    // exactly as the Node server sees it; the decoder maps spaces back to '+'.
    let encoded = crate::percent_decode(&raw.replace('+', " "));
    let decoded = decompress(&encoded).and_then(|s| serde_json::from_str::<Value>(&s).ok());
    match decoded {
        Some(data) if truthy(&data) => Some(Ok(LzPayload {
            key: sha256(&encoded),
            data,
        })),
        _ => Some(Err(error("Cannot parse JSON data, err 3"))),
    }
}

pub fn truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().map(|x| x != 0.0).unwrap_or(false),
        Value::String(s) => !s.is_empty(),
        _ => true,
    }
}

pub fn sha256(s: &str) -> String {
    ring::digest::digest(&ring::digest::SHA256, s.as_bytes())
        .as_ref()
        .iter()
        .map(|b| format!("{:02x}", b))
        .collect()
}

/// encodeURIComponent
pub fn encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

pub fn redirect(location: &str) -> Response {
    match Response::builder()
        .status(StatusCode::FOUND)
        .header(header::LOCATION, location)
        .body(Body::empty())
    {
        Ok(r) => r,
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": "invalid redirect"})),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_reference_lz_string_vectors() {
        // Generated with the lz-string JavaScript library.
        let vectors: Vec<(String, String)> =
            serde_json::from_str(include_str!("../test-fixtures/lz-vectors.json")).unwrap();
        for (plain, compressed) in vectors {
            assert_eq!(decompress(&compressed).as_deref(), Some(plain.as_str()));
            let q = format!("lz={}", encode(&compressed));
            let p = parse(&q).unwrap().unwrap();
            assert_eq!(p.data, serde_json::from_str::<Value>(&plain).unwrap());
            assert_eq!(p.key, sha256(&compressed));
        }
    }

    #[test]
    fn rejects_malformed_payloads() {
        assert!(parse("url=x").is_none());
        for bad in ["?", "A", "!!!!", "N4Ig", "B"] {
            let _ = decompress(bad);
        }
        assert!(decompress("!!!!").is_none());
        assert!(parse("lz=!!!!").unwrap().is_err());
        assert_eq!(
            sha256("abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}
