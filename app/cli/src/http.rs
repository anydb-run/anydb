//! Minimal HTTP/1.1 client used for the PD API v2 keyspace and doctor calls.

use core::{str::from_utf8, time::Duration};
use std::io;

use hio::{
  buf::{AsyncReadRent, WriteRentExt},
  tcp::connect_host,
  time::timeout,
};
use itoa::Buffer;

use crate::{
  cfg::DEFAULT_PD,
  error::{Error, Result},
};

/// Bytes requested per read.
const READ_CHUNK: usize = 8 * 1024;
/// Default PD HTTP port.
const DEFAULT_PD_PORT: u16 = 2_379;
/// Deadline for one complete PD HTTP exchange.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Header terminator.
const HEAD_END: &[u8] = b"\r\n\r\n";

/// One HTTP response with a fully buffered body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
  /// Numeric status code.
  pub status: u16,
  /// UTF-8 response body.
  pub body: String,
}

impl Response {
  /// Whether the status is in the 2xx range.
  #[inline]
  pub const fn is_success(&self) -> bool {
    self.status >= 200 && self.status < 300
  }

  /// Converts a non-success response into an error.
  pub fn ensure_success(self, url: &str) -> Result<Self> {
    if self.is_success() {
      Ok(self)
    } else {
      Err(Error::Http {
        url: String::from(url),
        status: self.status,
        body: self.body,
      })
    }
  }
}

/// Sends one request and returns the response.
pub async fn request(base: &str, method: &str, path: &str, body: Option<&str>) -> Result<Response> {
  match timeout(REQUEST_TIMEOUT, exchange(base, method, path, body)).await {
    Ok(result) => result,
    Err(_) => Err(Error::HttpTimeout),
  }
}

/// Runs one request without the deadline wrapper.
async fn exchange(base: &str, method: &str, path: &str, body: Option<&str>) -> Result<Response> {
  let (host, port) = split_base(base)?;
  let authority = base
    .strip_prefix("http://")
    .unwrap_or(base)
    .split('/')
    .next()
    .unwrap_or(base);
  let payload = body.unwrap_or("");
  let mut head = String::with_capacity(128 + path.len());
  head.push_str(method);
  head.push(' ');
  head.push_str(path);
  head.push_str(" HTTP/1.1\r\nHost: ");
  head.push_str(authority);
  head.push_str("\r\nAccept: application/json\r\n");
  if body.is_some() {
    head.push_str("Content-Type: application/json\r\n");
  }
  head.push_str("Content-Length: ");
  head.push_str(&u64_text(payload.len() as u64));
  head.push_str("\r\nConnection: close\r\n\r\n");
  head.push_str(payload);

  let mut stream = connect_host(&host, port).await.map_err(io::Error::from)?;
  let (written, _) = stream.write_all(head.into_bytes()).await;
  written.map_err(io::Error::from)?;

  let mut acc = Vec::with_capacity(READ_CHUNK);
  let mut buf = vec![0_u8; READ_CHUNK];
  loop {
    let (read, rented) = stream.read(buf).await;
    buf = rented;
    let cnt = read.map_err(io::Error::from)?;
    if cnt == 0 {
      break;
    }
    acc.extend_from_slice(&buf[..cnt]);
  }
  decode(&acc, base)
}

/// Sends a GET request.
pub async fn get(base: &str, path: &str) -> Result<Response> {
  request(base, "GET", path, None).await
}

/// Sends a POST request with a JSON body.
pub async fn post(base: &str, path: &str, body: &str) -> Result<Response> {
  request(base, "POST", path, Some(body)).await
}

/// Normalizes a PD address into an HTTP base URL.
pub fn normalize_base(value: &str) -> Result<String> {
  let text = value.trim();
  if text.is_empty() {
    return Ok(format!("http://{DEFAULT_PD}"));
  }
  if text.starts_with("https://") {
    return Err(Error::Invalid(String::from(
      "PD API v2 is served over plain HTTP",
    )));
  }
  let rest = text.strip_prefix("http://").unwrap_or(text);
  let authority = rest.split('/').next().unwrap_or(rest);
  if authority.is_empty() {
    return Err(Error::Invalid(String::from("empty PD address")));
  }
  Ok(format!("http://{authority}"))
}

fn split_base(base: &str) -> Result<(String, u16)> {
  let rest = base
    .strip_prefix("http://")
    .ok_or_else(|| Error::Invalid(String::from("PD address must start with http://")))?;
  let authority = rest.split('/').next().unwrap_or(rest);
  match authority.rsplit_once(':') {
    Some((host, port)) if !host.is_empty() => {
      let port = port
        .parse::<u16>()
        .map_err(|_| Error::Invalid(format!("invalid PD port `{port}`")))?;
      Ok((String::from(host), port))
    }
    Some(_) => Err(Error::Invalid(String::from("empty PD host"))),
    None => Ok((String::from(authority), DEFAULT_PD_PORT)),
  }
}

fn decode(raw: &[u8], url: &str) -> Result<Response> {
  let split = raw
    .windows(HEAD_END.len())
    .position(|window| window == HEAD_END)
    .ok_or_else(|| Error::Invalid(String::from("HTTP response has no header terminator")))?;
  let head = from_utf8(&raw[..split])
    .map_err(|_| Error::Invalid(String::from("HTTP header is not UTF-8")))?;
  let mut line_iter = head.split("\r\n");
  let status_line = line_iter
    .next()
    .ok_or_else(|| Error::Invalid(String::from("empty HTTP response")))?;
  let status = status_line
    .split(' ')
    .nth(1)
    .ok_or_else(|| Error::Invalid(String::from("HTTP status is missing")))?
    .parse::<u16>()
    .map_err(|_| Error::Invalid(String::from("HTTP status is invalid")))?;
  let mut chunked = false;
  for line in line_iter {
    if let Some((name, value)) = line.split_once(':')
      && name.trim().eq_ignore_ascii_case("transfer-encoding")
      && value.to_ascii_lowercase().contains("chunked")
    {
      chunked = true;
    }
  }
  let body = &raw[split + HEAD_END.len()..];
  let body = if chunked {
    decode_chunked(body)?
  } else {
    body.to_vec()
  };
  let text = String::from_utf8(body).map_err(|_| Error::Http {
    url: String::from(url),
    status,
    body: String::from("<non-UTF-8 body>"),
  })?;
  Ok(Response { status, body: text })
}

fn decode_chunked(mut raw: &[u8]) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  loop {
    let split = raw
      .windows(2)
      .position(|window| window == b"\r\n")
      .ok_or_else(|| Error::Invalid(String::from("truncated chunk header")))?;
    let size_text = from_utf8(&raw[..split])
      .map_err(|_| Error::Invalid(String::from("chunk size is not UTF-8")))?;
    let size_hex = size_text.split(';').next().unwrap_or(size_text).trim();
    let size = usize::from_str_radix(size_hex, 16)
      .map_err(|_| Error::Invalid(String::from("invalid chunk size")))?;
    raw = &raw[split + 2..];
    if size == 0 {
      return Ok(out);
    }
    let end = size
      .checked_add(2)
      .ok_or_else(|| Error::Invalid(String::from("chunk size overflow")))?;
    if raw.len() < end {
      return Err(Error::Invalid(String::from("truncated chunk body")));
    }
    out.extend_from_slice(&raw[..size]);
    raw = &raw[end..];
  }
}

fn u64_text(value: u64) -> String {
  let mut buf = Buffer::new();
  String::from(buf.format(value))
}

#[cfg(test)]
mod test {
  use super::{decode_chunked, normalize_base};

  #[test]
  fn normalizes_pd_address() {
    assert_eq!(
      normalize_base("http://127.0.0.1:2379/").unwrap(),
      "http://127.0.0.1:2379"
    );
    assert_eq!(
      normalize_base("127.0.0.1:2379").unwrap(),
      "http://127.0.0.1:2379"
    );
    assert!(normalize_base("https://127.0.0.1:2379").is_err());
  }

  #[test]
  fn decodes_chunked_body() {
    let raw = b"4\r\nWiki\r\n5\r\npedia\r\n0\r\n\r\n";
    assert_eq!(decode_chunked(raw).unwrap(), b"Wikipedia");
  }
}
