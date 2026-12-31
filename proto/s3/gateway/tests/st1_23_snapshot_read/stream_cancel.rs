//! ST1_23 stream cancellation regressions.

use std::{net::SocketAddr, time::Duration};

use anydb_s3_gateway::{SigV4SignReq, sign_sigv4_headers};
use hio::{current_net_core, tcp::TcpStream, time::sleep};
use hio_trait::AsyncReadRent;

use super::Harness;
use crate::common::write_all;

fn signed_get_wire(host: &str, target: &str, creds: (&str, &[u8])) -> Vec<u8> {
  let (auth, amz_date, payload_sha) = sign_sigv4_headers(&SigV4SignReq {
    method: "GET",
    host,
    path: target,
    raw_query: "",
    access_key: creds.0,
    secret: creds.1,
    region: "us-east-1",
    body: b"",
  })
  .expect("sign GET");
  format!(
    "GET {target} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\nAuthorization: {auth}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {payload_sha}\r\n\r\n"
  )
  .into_bytes()
}

async fn disconnect_stream(addr: SocketAddr, wire: &[u8], wait_body_byte: bool) {
  let mut stream = TcpStream::connect(current_net_core(), addr)
    .await
    .expect("connect");
  write_all(&mut stream, wire).await;
  if wait_body_byte {
    let mut raw = Vec::new();
    loop {
      let (res, buf) = stream.read(vec![0u8; 4096]).await;
      let n = res.expect("read");
      assert!(n > 0, "unexpected EOF before first body byte");
      raw.extend_from_slice(&buf[..n]);
      if let Some(hdr_end) = raw.windows(4).position(|w| w == b"\r\n\r\n")
        && raw.len() > hdr_end + 4
      {
        break;
      }
    }
  }
  drop(stream);
  sleep(Duration::from_millis(40)).await;
}

#[hio::test]
async fn st1_23_stream_disconnect_cancels_cleanly() {
  let h = Harness::start("st123disc", b"st123-disc-secret").await;
  let bucket = "st123-disc-bkt";
  let key = "stream-5m.bin";
  let path = format!("/{bucket}/{key}");
  h.make_bucket(bucket).await;

  let big: Vec<u8> = (0..(5 * 1024 * 1024 + 17))
    .map(|i| ((i * 11 + 5) & 0xFF) as u8)
    .collect();
  let put = h.call("PUT", &path, &[], &big).await;
  assert_eq!(put.status, 200, "put 5 MiB failed: {}", put.body_str());

  let wire = signed_get_wire(&h.host, &path, (&h.ak, h.sk.as_slice()));
  disconnect_stream(h.addr, &wire, false).await;
  let after_early = h.call("GET", &path, &[("Range", "bytes=0-31")], b"").await;
  assert_eq!(after_early.status, 206, "read after early disconnect");
  assert_eq!(after_early.body.as_slice(), &big[..32]);

  disconnect_stream(h.addr, &wire, true).await;
  let after_late = h
    .call("GET", &path, &[("Range", "bytes=65536-65600")], b"")
    .await;
  assert_eq!(after_late.status, 206, "read after mid-stream disconnect");
  assert_eq!(after_late.body.as_slice(), &big[65536..=65600]);

  let full = h.call("GET", &path, &[], b"").await;
  assert_eq!(full.status, 200, "full read after disconnect");
  assert_eq!(full.body, big);
  let head = h.call("HEAD", &path, &[], b"").await;
  assert_eq!(head.status, 200);
  let len_str = big.len().to_string();
  assert_eq!(head.header("content-length"), Some(len_str.as_str()));
  h.stop().await;
}
