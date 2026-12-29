use super::nntp::nntp_fetch_body;
use super::parser::decode_yenc;
use super::*;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

fn encode_yenc_part(name: &str, data: &[u8]) -> Vec<u8> {
    let mut out = format!("=ybegin line=128 size={} name={}\r\n", data.len(), name).into_bytes();
    for &b in data {
        let enc = b.wrapping_add(42);
        if matches!(enc, 0x00 | 0x0A | 0x0D | b'=') {
            out.push(b'=');
            out.push(enc.wrapping_add(64));
        } else {
            out.push(enc);
        }
    }
    out.extend_from_slice(format!("\r\n=yend size={}\r\n", data.len()).as_bytes());
    out
}

#[test]
fn parse_nzb_and_decode_yenc_roundtrip() {
    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<nzb>
  <file subject='Release "sample.txt" yEnc (1/2)'>
    <segments>
      <segment bytes="5" number="2">seg2@local</segment>
      <segment bytes="6" number="1">seg1@local</segment>
    </segments>
  </file>
</nzb>"#;
    let files = parse_nzb_xml(xml);
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].name, "sample.txt");
    assert_eq!(files[0].segments[0].number, 1);
    assert_eq!(files[0].segments[0].message_id, "seg1@local");
    assert_eq!(files[0].segments[1].number, 2);

    let orig = b"Hello\r\n=World\x00! Binary yEnc test 12345";
    let yenc = encode_yenc_part("sample.txt", orig);
    let decoded = decode_yenc(&yenc).unwrap();
    assert_eq!(decoded, orig);
}

#[tokio::test]
async fn nntp_mock_server_streaming() {
    use tokio::net::TcpListener;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let part1 = encode_yenc_part("demo.txt", b"Hello ");
    let part2 = encode_yenc_part("demo.txt", b"Usenet!");
    let p1 = part1.clone();
    let p2 = part2.clone();
    tokio::spawn(async move {
        for _ in 0..2 {
            let (sock, _) = listener.accept().await.unwrap();
            let mut r = BufReader::new(sock);
            r.get_mut()
                .write_all(b"200 Mock NNTP ready\r\n")
                .await
                .unwrap();
            let mut line = String::new();
            loop {
                line.clear();
                if r.read_line(&mut line).await.unwrap_or(0) == 0 {
                    break;
                }
                if line.starts_with("AUTHINFO USER ") {
                    r.get_mut()
                        .write_all(b"381 PASS required\r\n")
                        .await
                        .unwrap();
                } else if line.starts_with("AUTHINFO PASS ") {
                    r.get_mut().write_all(b"281 OK\r\n").await.unwrap();
                } else if line.starts_with("BODY <seg1@mock>") {
                    r.get_mut()
                        .write_all(b"222 0 <seg1@mock> body\r\n")
                        .await
                        .unwrap();
                    r.get_mut().write_all(&p1).await.unwrap();
                    r.get_mut().write_all(b".\r\n").await.unwrap();
                } else if line.starts_with("BODY <seg2@mock>") {
                    r.get_mut()
                        .write_all(b"222 0 <seg2@mock> body\r\n")
                        .await
                        .unwrap();
                    r.get_mut().write_all(&p2).await.unwrap();
                    r.get_mut().write_all(b".\r\n").await.unwrap();
                } else if line.starts_with("QUIT") {
                    r.get_mut().write_all(b"205 Bye\r\n").await.unwrap();
                    break;
                }
            }
        }
    });

    let srv = NntpServerCfg {
        host: "127.0.0.1".into(),
        port,
        user: "testuser".into(),
        pass: "testpass".into(),
        tls: false,
        max_conns: 2,
    };
    let b1 = decode_yenc(&nntp_fetch_body(&srv, "seg1@mock").await.unwrap()).unwrap();
    let b2 = decode_yenc(&nntp_fetch_body(&srv, "seg2@mock").await.unwrap()).unwrap();
    let mut all = b1;
    all.extend_from_slice(&b2);
    assert_eq!(all, b"Hello Usenet!");
}
