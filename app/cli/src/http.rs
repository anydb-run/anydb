//! Minimal HTTP/1.1 client used for the PD API v2 keyspace and doctor calls.

use core::{str::from_utf8, time::Duration};
use std::io;

use hio::{
  buf::{AsyncReadRent, WriteRentExt},
  tcp::connect_host,
  time::timeout,
};
use hio_req::{find_colon, find_lf};
use itoa::Buffer;

use crate::{
  cfg::DEFAULT_PD,
  error::{Error, Result},
};

/// Bytes requested per read.
const READ_CHUNK: usize = 8 * 1024;
/// Largest response body the client buffers.
const MAX_RESPONSE_BYTE: usize = 8 * 1024 * 1024;
/// Default PD HTTP port.
const DEFAULT_PD_PORT: u16 = 2_379;
/// Deadline for one complete PD HTTP exchange.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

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

/// Sends a GET request.
pub async fn get(base: &str, path: &str) -> Result<Response> {
  request(base, "GET", path, None).await
}

/// Sends a POST request with a JSON body.
pub async fn post(base: &str, path: &str, body: &str) -> Result<Response> {
  request(base, "POST", path, Some(body)).await
}

/// Runs one request without the deadline wrapper.
async fn exchange(base: &str, method: &str, path: &str, body: Option<&str>) -> Result<Response> {
  let (host, port) = split_base(base)?;
  let authority = authority_of(base);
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
  let mut len_buf = Buffer::new();
  head.push_str(len_buf.format(payload.len() as u64));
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
    if acc.len() > MAX_RESPONSE_BYTE {
      return Err(Error::HttpProtocol(format!(
        "response exceeds the {MAX_RESPONSE_BYTE}-byte limit"
      )));
    }
  }
  decode(&acc, base)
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
  if authority
    .bytes()
    .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
  {
    return Err(Error::Invalid(String::from(
      "PD address must not contain control or whitespace bytes",
    )));
  }
  Ok(format!("http://{authority}"))
}

/// Authority component of a normalized PD base URL.
fn authority_of(base: &str) -> &str {
  base
    .strip_prefix("http://")
    .unwrap_or(base)
    .split('/')
    .next()
    .unwrap_or(base)
}

fn split_base(base: &str) -> Result<(String, u16)> {
  let rest = base
    .strip_prefix("http://")
    .ok_or_else(|| Error::Invalid(String::from("PD address must start with http://")))?;
  let authority = rest.split('/').next().unwrap_or(rest);
  if authority.is_empty() {
    return Err(Error::Invalid(String::from("empty PD host")));
  }
  if authority
    .bytes()
    .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
  {
    return Err(Error::Invalid(String::from(
      "PD address must not contain control or whitespace bytes",
    )));
  }
  if let Some(stripped) = authority.strip_prefix('[') {
    let (host, tail) = stripped
      .split_once(']')
      .ok_or_else(|| Error::Invalid(String::from("unterminated IPv6 PD host")))?;
    if host.is_empty() {
      return Err(Error::Invalid(String::from("empty PD host")));
    }
    let port = match tail {
      "" => DEFAULT_PD_PORT,
      tail => {
        let value = tail
          .strip_prefix(':')
          .ok_or_else(|| Error::Invalid(String::from("invalid PD authority")))?;
        value
          .parse::<u16>()
          .map_err(|_| Error::Invalid(format!("invalid PD port `{value}`")))?
      }
    };
    return Ok((String::from(host), port));
  }
  if authority.matches(':').count() > 1 {
    return Err(Error::Invalid(String::from(
      "an IPv6 PD host must be bracketed",
    )));
  }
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
  let split = head_end(raw)
    .ok_or_else(|| Error::HttpProtocol(String::from("HTTP response has no header terminator")))?;
  let head = from_utf8(&raw[..split])
    .map_err(|_| Error::HttpProtocol(String::from("HTTP header is not UTF-8")))?;
  let mut line_iter = head.split("\r\n");
  let status_line = line_iter
    .next()
    .ok_or_else(|| Error::HttpProtocol(String::from("empty HTTP response")))?;
  let status = status_line
    .split(' ')
    .nth(1)
    .ok_or_else(|| Error::HttpProtocol(String::from("HTTP status is missing")))?
    .parse::<u16>()
    .map_err(|_| Error::HttpProtocol(String::from("HTTP status is invalid")))?;
  let mut chunked = false;
  let mut content_length: Option<usize> = None;
  for line in line_iter {
    let Some(colon) = find_colon(line.as_bytes()) else {
      continue;
    };
    let name = line[..colon].trim();
    let value = line[colon + 1..].trim();
    if name.eq_ignore_ascii_case("transfer-encoding") {
      chunked = contains_ignore_ascii_case(value, "chunked");
    } else if name.eq_ignore_ascii_case("content-length") {
      let len = value
        .parse::<usize>()
        .map_err(|_| Error::HttpProtocol(String::from("invalid Content-Length header")))?;
      content_length = Some(len);
    }
  }
  let body = &raw[split..];
  let body = if chunked {
    decode_chunked(body)?
  } else if let Some(len) = content_length {
    if body.len() < len {
      return Err(Error::HttpProtocol(format!(
        "truncated body: expected {len} bytes, got {}",
        body.len()
      )));
    }
    body[..len].to_vec()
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

/// Locates the end of the HTTP head using the shared `find_lf` scanner.
fn head_end(raw: &[u8]) -> Option<usize> {
  let mut start = 0_usize;
  while let Some(offset) = find_lf(&raw[start..]) {
    let lf = start + offset;
    if lf == start || (lf == start + 1 && raw[start] == b'\r') {
      return Some(lf + 1);
    }
    start = lf + 1;
  }
  None
}

/// Case-insensitive ASCII substring probe without allocating a folded copy.
fn contains_ignore_ascii_case(raw: &str, needle: &str) -> bool {
  let raw = raw.as_bytes();
  let needle = needle.as_bytes();
  raw
    .windows(needle.len())
    .any(|window| window.eq_ignore_ascii_case(needle))
}

/// Decodes one chunked transfer body.
pub fn decode_chunked(mut raw: &[u8]) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  loop {
    let split =
      find_lf(raw).ok_or_else(|| Error::HttpProtocol(String::from("truncated chunk header")))?;
    let line_end = if split > 0 && raw[split - 1] == b'\r' {
      split - 1
    } else {
      split
    };
    let size_text = from_utf8(&raw[..line_end])
      .map_err(|_| Error::HttpProtocol(String::from("chunk size is not UTF-8")))?;
    let size_hex = size_text.split(';').next().unwrap_or(size_text).trim();
    let size = usize::from_str_radix(size_hex, 16)
      .map_err(|_| Error::HttpProtocol(String::from("invalid chunk size")))?;
    raw = &raw[split + 1..];
    if size == 0 {
      return Ok(out);
    }
    let end = size
      .checked_add(2)
      .ok_or_else(|| Error::HttpProtocol(String::from("chunk size overflow")))?;
    if raw.len() < end {
      return Err(Error::HttpProtocol(String::from("truncated chunk body")));
    }
    if &raw[size..end] != b"\r\n" {
      return Err(Error::HttpProtocol(String::from(
        "chunk body is not CRLF terminated",
      )));
    }
    out.extend_from_slice(&raw[..size]);
    raw = &raw[end..];
  }
}
