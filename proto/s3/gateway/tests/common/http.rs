//! Shared SigV4-signed HTTP/1.1 client helpers for S3 gateway integration tests.

use anydb_base::crypto::sha256;
use anydb_s3_gateway::{SigV4SignReq, sign_sigv4_headers};

include!("raw_http.rs");

pub struct SignedHttpReq<'a> {
  pub addr: SocketAddr,
  pub host: &'a str,
  pub method: &'a str,
  pub target: &'a str,
  pub ak: &'a str,
  pub sk: &'a [u8],
  pub extra_headers: &'a [(&'a str, &'a str)],
  pub body: &'a [u8],
}

pub async fn send_req(req: SignedHttpReq<'_>) -> HttpResp {
  let (path, raw_query) = req.target.split_once('?').unwrap_or((req.target, ""));
  let (auth, amz_date, payload_hash) = sign_sigv4_headers(&SigV4SignReq {
    method: req.method,
    host: req.host,
    path,
    raw_query,
    access_key: req.ak,
    secret: req.sk,
    region: "us-east-1",
    body: req.body,
  })
  .expect("sign sigv4");
  assert_eq!(payload_hash, hex_lower(&sha256(req.body)));
  let mut head = format!(
    "{} {} HTTP/1.1\r\nHost: {}\r\nAuthorization: {auth}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {payload_hash}\r\nContent-Length: {}\r\nConnection: close\r\n",
    req.method,
    req.target,
    req.host,
    req.body.len(),
  );
  for (k, v) in req.extra_headers {
    head.push_str(&format!("{k}: {v}\r\n"));
  }
  head.push_str("\r\n");
  let mut wire = head.into_bytes();
  wire.extend_from_slice(req.body);
  send_raw_http(req.addr, &wire, req.method == "HEAD").await
}

pub async fn send_signed(
  (addr, host): (SocketAddr, &str),
  method: &str,
  target: &str,
  creds: (&str, &[u8]),
  extra: &[(&str, &str)],
  body: &[u8],
) -> HttpResp {
  send_req(SignedHttpReq {
    addr,
    host,
    method,
    target,
    ak: creds.0,
    sk: creds.1,
    extra_headers: extra,
    body,
  })
  .await
}

pub fn hex_lower(bytes: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(bytes.len() * 2);
  for &b in bytes {
    out.push(HEX[(b >> 4) as usize] as char);
    out.push(HEX[(b & 0x0f) as usize] as char);
  }
  out
}
