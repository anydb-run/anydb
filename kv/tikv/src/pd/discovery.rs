//! PD HTTP API v2 GET client and microservice endpoint discovery.

pub(super) use crate::http::get_text;

use std::str;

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
