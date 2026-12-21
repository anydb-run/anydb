//! Minimal PD HTTP API v2 GET client and microservice endpoint discovery.

use std::{str, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_grpc::GrpcError;
use hio::{
  buf::{LocalBufMut, WriteRentExt},
  tcp::connect_host,
  time::timeout_at,
};
use hio_req::{H1Conn, ReqError};

use crate::error::{KvError, KvResult};

/// Largest discovery body retained from one HTTP response.
const MAX_DISCOVERY_BODY: usize = 64 * 1024;

/// Issues one plain HTTP GET bounded by `budget` and returns the response body.
pub(super) async fn get_text(base_url: &str, path: &str, budget: TimeoutBudget) -> KvResult<String> {
  if !base_url.starts_with("http://") {
    return Err(KvError::RegionError("pd url must start with http://"));
  }
  let (auth, _) = hio_req::parse_url(base_url)
    .map_err(|_| KvError::RegionError("pd url must be a plain http://host:port URL"))?;
  let fut = exchange_get(auth.host(), auth.port(), path);
  match budget.effective_deadline() {
    Some(deadline) => timeout_at(deadline, fut)
      .await
      .map_err(|_| KvError::Timeout(budget.expired_kind_or_default(Instant::now(), anydb_base::TimeoutKind::Statement)))?,
    None => fut.await,
  }
}

/// Sends one GET, validates a 2xx status and reads a bounded body.
async fn exchange_get(host: &str, port: u16, path: &str) -> KvResult<String> {
  let io = connect_host(host, port)
    .await
    .map_err(|error| KvError::Grpc(GrpcError::Io(error)))?;
  let mut conn = H1Conn::new(io);
  let head = format!(
    "GET {path} HTTP/1.1\r\nhost: {host}\r\naccept: application/json\r\nconnection: close\r\n\r\n"
  );
  let mut req = LocalBufMut::with_cap(head.len());
  req.put_slice(head.as_bytes());
  conn
    .io()
    .write_all(req.freeze())
    .await
    .0
    .map_err(|error| KvError::Grpc(GrpcError::Io(error)))?;
  let resp = conn.read_final_head(false).await.map_err(req_error)?;
  let status = resp.status();
  if !(200..300).contains(&status) {
    return Err(KvError::RegionError("pd microservice discovery request failed"));
  }
  let mut body = Vec::new();
  loop {
    match conn.read_body_chunk().await {
      Ok(Some(chunk)) => {
        let remain = MAX_DISCOVERY_BODY.saturating_sub(body.len());
        if chunk.len() > remain {
          body.extend_from_slice(&chunk[..remain]);
          return Ok(String::from_utf8_lossy(&body).into_owned());
        }
        body.extend_from_slice(chunk);
      }
      Ok(None) => return Ok(String::from_utf8_lossy(&body).into_owned()),
      Err(ReqError::UnexpectedEof) => return Ok(String::from_utf8_lossy(&body).into_owned()),
      Err(error) => return Err(req_error(error)),
    }
  }
}

/// Maps one HTTP framing failure into the client error vocabulary.
fn req_error(error: ReqError) -> KvError {
  match error {
    ReqError::Timeout => KvError::Timeout(anydb_base::TimeoutKind::Statement),
    ReqError::Io(inner) => KvError::Grpc(GrpcError::Io(hio::IoError::from(inner))),
    _ => KvError::RegionError("pd microservice discovery request failed"),
  }
}

/// Parses the JSON array returned by `/pd/api/v2/ms/members/{service}`.
///
/// Only the `service-addr` string field is needed, so a tiny parser keeps this
/// dependency-free while tolerating arbitrary field order and whitespace.
pub(super) fn parse_member_addr_li(body: &str) -> Vec<String> {
  let mut out = Vec::new();
  let bytes = body.as_bytes();
  let needle = b"\"service-addr\"";
  let mut pos = 0_usize;
  while let Some(rel) = find_bytes(&bytes[pos..], needle) {
    pos += rel + needle.len();
    let Some(colon) = bytes[pos..].iter().position(|&b| b == b':') else {
      break;
    };
    pos += colon + 1;
    while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
      pos += 1;
    }
    let (value, next) = match parse_json_string(bytes, pos) {
      Some(parsed) => parsed,
      None => break,
    };
    pos = next;
    if !value.is_empty() {
      out.push(value);
    }
  }
  out
}

/// Parses a JSON string literal at `pos`, returning the decoded value and the
/// position just after its closing quote.
pub(super) fn parse_json_string(bytes: &[u8], pos: usize) -> Option<(String, usize)> {
  if bytes.get(pos) != Some(&b'"') {
    return None;
  }
  let mut out = Vec::new();
  let mut idx = pos + 1;
  while idx < bytes.len() {
    match bytes[idx] {
      b'"' => return Some((String::from_utf8_lossy(&out).into_owned(), idx + 1)),
      b'\\' => {
        idx += 1;
        let escaped = *bytes.get(idx)?;
        match escaped {
          b'"' => out.push(b'"'),
          b'\\' => out.push(b'\\'),
          b'/' => out.push(b'/'),
          b'n' => out.push(b'\n'),
          b'r' => out.push(b'\r'),
          b't' => out.push(b'\t'),
          b'u' => {
            let hex = bytes.get(idx + 1..idx + 5)?;
            let text = str::from_utf8(hex).ok()?;
            let code = u32::from_str_radix(text, 16).ok()?;
            let ch = char::from_u32(code)?;
            let mut buf = [0u8; 4];
            out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
            idx += 4;
          }
          other => out.push(other),
        }
      }
      byte => out.push(byte),
    }
    idx += 1;
  }
  None
}

/// Finds the first occurrence of `needle` in `haystack`.
fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
  if needle.is_empty() || haystack.len() < needle.len() {
    return None;
  }
  haystack.windows(needle.len()).position(|window| window == needle)
}


/// Parses a JSON array of plain string values.
pub(super) fn parse_json_string_li(body: &str) -> Vec<String> {
  let bytes = body.as_bytes();
  let mut out = Vec::new();
  let mut pos = 0_usize;
  while let Some(rel) = bytes[pos..].iter().position(|&b| b == b'"') {
    let start = pos + rel;
    let Some((value, next)) = parse_json_string(bytes, start) else {
      break;
    };
    pos = next;
    if !value.is_empty() {
      out.push(value);
    }
  }
  out
}

/// Decodes one JSON string response such as `/pd/api/v2/ms/primary/{service}`.
pub(super) fn parse_primary_addr(body: &str) -> Option<String> {
  let trimmed = body.trim();
  let start = trimmed.find('"')?;
  let (value, _) = parse_json_string(trimmed.as_bytes(), start)?;
  (!value.is_empty()).then_some(value)
}

/// Normalizes a discovered service URL to `host:port` accepted by the gRPC connector.
pub(super) fn normalize_service_addr(addr: &str) -> Option<String> {
  let trimmed = addr.trim().trim_end_matches('/');
  if trimmed.is_empty() {
    return None;
  }
  let rest = match trimmed.split_once("://") {
    Some(("http", rest)) | Some(("grpc", rest)) => rest,
    Some((..)) => return None,
    None => trimmed,
  };
  (!rest.is_empty()).then(|| rest.to_owned())
}
