use byte_hex::{hex_digit, hex_pair_upper};

use crate::{Error, Result};

/// Decodes `%XX` sequences into UTF-8 text, leaving `+` literal as required by AWS SigV4 URIs.
pub fn percent_decode(raw: &str) -> Result<String> {
  if !raw.as_bytes().contains(&b'%') {
    return Ok(raw.to_owned());
  }
  let bytes = raw.as_bytes();
  let mut out = Vec::with_capacity(bytes.len());
  let mut idx = 0_usize;
  while idx < bytes.len() {
    if bytes[idx] == b'%' {
      let Some(&hi) = bytes.get(idx + 1) else {
        return Err(Error::InvalidUri("truncated percent escape"));
      };
      let Some(&lo) = bytes.get(idx + 2) else {
        return Err(Error::InvalidUri("truncated percent escape"));
      };
      let hi_val = hex_digit(hi).ok_or(Error::InvalidUri("invalid hex in percent escape"))?;
      let lo_val = hex_digit(lo).ok_or(Error::InvalidUri("invalid hex in percent escape"))?;
      out.push((hi_val << 4) | lo_val);
      idx += 3;
    } else {
      out.push(bytes[idx]);
      idx += 1;
    }
  }
  String::from_utf8(out).map_err(|_| Error::InvalidUri("non-UTF-8 percent-decoded path"))
}

/// Encodes `raw` following AWS SigV4 URI rules (`A-Z a-z 0-9 - _ . ~`).
#[must_use]
pub fn uri_encode(raw: &str, encode_slash: bool) -> String {
  let mut out = String::with_capacity(raw.len());
  for &b in raw.as_bytes() {
    let keep = b.is_ascii_alphanumeric()
      || matches!(b, b'-' | b'_' | b'.' | b'~')
      || (!encode_slash && b == b'/');
    if keep {
      out.push(b as char);
    } else {
      let [hi, lo] = hex_pair_upper(b);
      out.push('%');
      out.push(char::from(hi));
      out.push(char::from(lo));
    }
  }
  out
}

/// Appends `raw` with trimmed edges and collapsed runs of ASCII space/tab into `out`.
pub(crate) fn push_collapsed_ows(out: &mut String, raw: &str) {
  let trimmed = raw.trim();
  let mut prev_space = false;
  for ch in trimmed.chars() {
    if ch == ' ' || ch == '\t' {
      if !prev_space {
        out.push(' ');
        prev_space = true;
      }
    } else {
      out.push(ch);
      prev_space = false;
    }
  }
}

/// Collapses runs of ASCII space and tab into a single space after trimming edges.
#[must_use]
pub fn collapse_ows(raw: &str) -> String {
  let trimmed = raw.trim();
  let mut out = String::with_capacity(trimmed.len());
  push_collapsed_ows(&mut out, trimmed);
  out
}

/// Normalizes a request path into an AWS SigV4 `CanonicalURI` segment by segment.
///
/// Preserves consecutive slashes and literal `%2F` within individual path segments
/// while normalizing unreserved characters and uppercase `%XX` hex digits.
pub fn canonical_uri(raw_path: &str) -> Result<String> {
  if raw_path.is_empty() || raw_path == "/" {
    return Ok(String::from("/"));
  }
  let normalized = raw_path.strip_prefix('/').unwrap_or(raw_path);
  let mut out = String::with_capacity(normalized.len() + 1);
  for seg in normalized.split('/') {
    out.push('/');
    let decoded = percent_decode(seg)?;
    out.push_str(&uri_encode(&decoded, true));
  }
  Ok(out)
}

/// Builds the sorted AWS SigV4 `CanonicalQueryString` from raw wire `(key, value)` pairs.
pub fn canonical_query_string(
  raw_pairs: &[(String, String)],
  exclude_signature: bool,
) -> Result<String> {
  let mut encoded = Vec::with_capacity(raw_pairs.len());
  for (k_raw, v_raw) in raw_pairs {
    let k_dec = percent_decode(k_raw)?;
    if exclude_signature && k_dec == "X-Amz-Signature" {
      continue;
    }
    let v_dec = percent_decode(v_raw)?;
    encoded.push((uri_encode(&k_dec, true), uri_encode(&v_dec, true)));
  }
  encoded.sort();
  let mut out = String::new();
  for (idx, (k, v)) in encoded.iter().enumerate() {
    if idx > 0 {
      out.push('&');
    }
    out.push_str(k);
    out.push('=');
    out.push_str(v);
  }
  Ok(out)
}

/// Splits a raw query string (without leading `?`) into raw `(key, value)` pairs.
#[must_use]
pub fn split_raw_query(raw_query: &str) -> Vec<(String, String)> {
  if raw_query.is_empty() {
    return Vec::new();
  }
  let mut pairs = Vec::new();
  for pair in raw_query.split('&') {
    if pair.is_empty() {
      continue;
    }
    let (k_raw, v_raw) = pair.split_once('=').unwrap_or((pair, ""));
    pairs.push((k_raw.to_owned(), v_raw.to_owned()));
  }
  pairs
}
