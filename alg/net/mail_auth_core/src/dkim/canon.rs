//! Zero-regex RFC 6376 header/body splitting and canonicalization.

use ihash::{HashMap, HashMapExt};
use sha2::{Digest, Sha256};

use crate::dkim::DkimCanon;
#[cfg(feature = "verify")]
use crate::error::{Error, Result};

/// Raw header pair preserving original name casing and raw value bytes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RawHeader<'a> {
  pub(crate) name: &'a [u8],
  /// Original header line without trailing CRLF/LF.
  pub(crate) line: &'a [u8],
}

/// Split a raw RFC 5322 message into header lines and body slice.
pub(crate) fn split_msg(raw: &[u8]) -> (Vec<RawHeader<'_>>, &[u8]) {
  let mut header_end = raw.len();
  let mut body_start = raw.len();
  let mut pos = 0;

  while pos < raw.len() {
    let line_end = raw[pos..]
      .iter()
      .position(|&b| b == b'\n')
      .map_or(raw.len(), |off| pos + off);
    let next_pos = (line_end + 1).min(raw.len());
    let line = trim_cr(&raw[pos..line_end]);
    if line.is_empty() {
      header_end = pos;
      body_start = next_pos;
      break;
    }
    pos = next_pos;
  }

  let header_block = &raw[..header_end];
  let body = &raw[body_start..];
  let header_li = parse_header_block(header_block);
  (header_li, body)
}

fn parse_header_block(block: &[u8]) -> Vec<RawHeader<'_>> {
  let mut out = Vec::new();
  let mut pos = 0;
  let mut cur_start: Option<usize> = None;
  let mut cur_end = 0usize;

  while pos < block.len() {
    let line_end = block[pos..]
      .iter()
      .position(|&b| b == b'\n')
      .map_or(block.len(), |off| pos + off);
    let next_pos = (line_end + 1).min(block.len());
    let raw_line = trim_cr(&block[pos..line_end]);

    if raw_line.first().is_some_and(|&b| b == b' ' || b == b'\t') {
      if cur_start.is_some() {
        cur_end = line_end;
      }
    } else {
      if let Some(start) = cur_start {
        push_header(&mut out, trim_cr(&block[start..cur_end]));
      }
      cur_start = Some(pos);
      cur_end = line_end;
    }
    pos = next_pos;
  }

  if let Some(start) = cur_start {
    push_header(&mut out, trim_cr(&block[start..cur_end]));
  }

  out
}

fn push_header<'a>(out: &mut Vec<RawHeader<'a>>, line: &'a [u8]) {
  if let Some(colon) = line.iter().position(|&b| b == b':') {
    let name = &line[..colon];
    out.push(RawHeader { name, line });
  }
}

#[inline]
fn trim_cr(line: &[u8]) -> &[u8] {
  line.strip_suffix(b"\r").unwrap_or(line)
}

/// Normalize header field name to lowercase ASCII without allocating extra copies
/// beyond the returned key string.
fn lower_ascii_name(name: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(name.len());
  for &b in name {
    out.push(b.to_ascii_lowercase());
  }
  // Trim trailing WSP around name defensively
  while out.last().is_some_and(|&b| b == b' ' || b == b'\t') {
    out.pop();
  }
  out
}

/// Groups message header lines by lowercased ASCII field name, optionally excluding `ARC-Seal`.
pub(crate) fn build_header_buckets<'a>(
  header_li: &[RawHeader<'a>],
  exclude_arc_seal: bool,
) -> HashMap<Vec<u8>, Vec<&'a [u8]>> {
  let mut bucket_map: HashMap<Vec<u8>, Vec<&'a [u8]>> = HashMap::new();
  let mut stack = [0_u8; 64];
  for hdr in header_li {
    if exclude_arc_seal && hdr.name.eq_ignore_ascii_case(b"arc-seal") {
      continue;
    }
    let mut trimmed = hdr.name;
    while trimmed.last().is_some_and(|&b| b == b' ' || b == b'\t') {
      trimmed = &trimmed[..trimmed.len() - 1];
    }
    if trimmed.len() <= stack.len() {
      for (dst, &src) in stack[..trimmed.len()].iter_mut().zip(trimmed) {
        *dst = src.to_ascii_lowercase();
      }
      let key = &stack[..trimmed.len()];
      if let Some(bucket) = bucket_map.get_mut(key) {
        bucket.push(hdr.line);
      } else {
        bucket_map.insert(key.to_vec(), vec![hdr.line]);
      }
    } else {
      let key = lower_ascii_name(trimmed);
      if let Some(bucket) = bucket_map.get_mut(key.as_slice()) {
        bucket.push(hdr.line);
      } else {
        bucket_map.insert(key, vec![hdr.line]);
      }
    }
  }
  bucket_map
}

/// Streaming body hasher supporting both RFC 6376 `relaxed` and `simple` body
/// canonicalization and optional `l=` body-length limit.
#[cfg(feature = "send")]
pub(crate) fn hash_body(body: &[u8], canon: DkimCanon, limit: Option<usize>) -> [u8; 32] {
  let slice = match limit {
    Some(l) => &body[..l.min(body.len())],
    None => body,
  };
  let mut hasher = Sha256::new();
  match canon {
    DkimCanon::Simple => hash_body_simple(slice, &mut hasher),
    DkimCanon::Relaxed => hash_body_relaxed(slice, &mut hasher),
  }
  hasher.finalize().into()
}

/// Verified body hasher enforcing `l <= body.len()` and optional anti-truncation rejection.
#[cfg(feature = "verify")]
pub(crate) fn hash_body_checked(
  body: &[u8],
  canon: DkimCanon,
  limit: Option<usize>,
  reject_truncation: bool,
) -> Result<[u8; 32]> {
  let slice = match limit {
    Some(l) => {
      if l > body.len() || (reject_truncation && l < body.len()) {
        return Err(Error::BodyLimitInvalid);
      }
      &body[..l]
    }
    None => body,
  };
  let mut hasher = Sha256::new();
  match canon {
    DkimCanon::Simple => hash_body_simple(slice, &mut hasher),
    DkimCanon::Relaxed => hash_body_relaxed(slice, &mut hasher),
  }
  Ok(hasher.finalize().into())
}

fn hash_body_simple(body: &[u8], hasher: &mut Sha256) {
  let mut empty_line_count = 0usize;
  let mut pos = 0usize;
  let mut wrote_any = false;

  while pos < body.len() {
    let line_end = body[pos..]
      .iter()
      .position(|&b| b == b'\n')
      .map_or(body.len(), |off| pos + off);
    let has_lf = line_end < body.len();
    let next_pos = if has_lf { line_end + 1 } else { body.len() };
    let line = trim_cr(&body[pos..line_end]);

    if line.is_empty() {
      empty_line_count += 1;
    } else {
      for _ in 0..empty_line_count {
        hasher.update(b"\r\n");
      }
      empty_line_count = 0;
      hasher.update(line);
      hasher.update(b"\r\n");
      wrote_any = true;
    }
    pos = next_pos;
  }

  // RFC 6376 §3.4.3: empty body canonicalizes to a single CRLF.
  if !wrote_any {
    hasher.update(b"\r\n");
  }
}

fn hash_body_relaxed(body: &[u8], hasher: &mut Sha256) {
  let mut empty_line_count = 0usize;
  let mut pos = 0usize;
  let mut line_buf = Vec::new();

  while pos < body.len() {
    let line_end = body[pos..]
      .iter()
      .position(|&b| b == b'\n')
      .map_or(body.len(), |off| pos + off);
    let has_lf = line_end < body.len();
    let next_pos = if has_lf { line_end + 1 } else { body.len() };
    let line = trim_cr(&body[pos..line_end]);

    line_buf.clear();
    let mut in_wsp = false;
    for &b in line {
      if b == b' ' || b == b'\t' {
        in_wsp = true;
      } else {
        if in_wsp {
          line_buf.push(b' ');
          in_wsp = false;
        }
        line_buf.push(b);
      }
    }
    // Trailing WSP is discarded (RFC 6376 §3.4.4).

    if line_buf.is_empty() {
      empty_line_count += 1;
    } else {
      for _ in 0..empty_line_count {
        hasher.update(b"\r\n");
      }
      empty_line_count = 0;
      hasher.update(&line_buf);
      hasher.update(b"\r\n");
    }
    pos = next_pos;
  }
  // Empty body in relaxed mode hashes zero bytes (RFC 6376 §3.4.4).
}

/// Canonicalize a single header line (without trailing CRLF).
pub(crate) fn canon_header(line: &[u8], canon: DkimCanon, out: &mut Vec<u8>) {
  match canon {
    DkimCanon::Simple => {
      // Preserve CRLF folding inside line, normalize bare LF to CRLF.
      let mut prev_cr = false;
      for &b in line {
        if b == b'\n' && !prev_cr {
          out.push(b'\r');
        }
        out.push(b);
        prev_cr = b == b'\r';
      }
    }
    DkimCanon::Relaxed => {
      let Some(colon) = line.iter().position(|&b| b == b':') else {
        return;
      };
      // Header name lowercased with trailing WSP removed.
      let mut name_end = colon;
      while name_end > 0 && (line[name_end - 1] == b' ' || line[name_end - 1] == b'\t') {
        name_end -= 1;
      }
      for &b in &line[..name_end] {
        out.push(b.to_ascii_lowercase());
      }
      out.push(b':');

      // Header value: unfold CRLF/LF, collapse WSP runs to single SP, trim both ends.
      let val = &line[colon + 1..];
      let mut started = false;
      let mut pending_wsp = false;
      for &b in val {
        if b == b'\r' || b == b'\n' {
          continue;
        }
        if b == b' ' || b == b'\t' {
          if started {
            pending_wsp = true;
          }
        } else {
          if pending_wsp {
            out.push(b' ');
            pending_wsp = false;
          }
          out.push(b);
          started = true;
        }
      }
    }
  }
}

/// Update `hasher` with canonicalized header line. Append CRLF when `with_crlf` is true.
pub(crate) fn feed_header(
  hasher: &mut Sha256,
  line: &[u8],
  canon: DkimCanon,
  buf: &mut Vec<u8>,
  with_crlf: bool,
) {
  buf.clear();
  canon_header(line, canon, buf);
  hasher.update(&*buf);
  if with_crlf {
    hasher.update(b"\r\n");
  }
}

/// Folds header tags prior to `b=` so every physical line stays within `max_line_len`,
/// terminating cleanly with `;\r\n\tb=` so the hashed `b=` prefix is invariant under
/// both `simple` and `relaxed` canonicalization when signature bytes are appended.
#[cfg(feature = "send")]
pub(crate) fn fold_before_b(prefix_without_b: &str, max_line_len: usize) -> String {
  let mut out = String::with_capacity(prefix_without_b.len() + 32);
  let mut cur_line_len = 0usize;

  for (idx, part) in prefix_without_b.split(';').enumerate() {
    let trimmed = part.trim();
    if trimmed.is_empty() {
      continue;
    }
    if idx == 0 {
      out.push_str(trimmed);
      cur_line_len = trimmed.len();
      continue;
    }

    if cur_line_len + 2 + trimmed.len() < max_line_len {
      out.push_str("; ");
      out.push_str(trimmed);
      cur_line_len += 2 + trimmed.len();
      continue;
    }

    out.push_str(";\r\n\t");
    if trimmed.len() < max_line_len {
      out.push_str(trimmed);
      cur_line_len = 1 + trimmed.len();
    } else {
      let mut rem = trimmed;
      let mut first = true;
      while !rem.is_empty() {
        let budget = max_line_len.saturating_sub(1).max(16);
        let mut take = rem.floor_char_boundary(budget);
        if take == 0 {
          take = rem.chars().next().map_or(0, char::len_utf8);
        }
        if !first {
          out.push_str("\r\n\t");
        }
        out.push_str(&rem[..take]);
        cur_line_len = 1 + take;
        rem = &rem[take..];
        first = false;
      }
    }
  }
  out.push_str(";\r\n\tb=");
  out
}

/// Appends base64 signature bytes after `b=`, wrapping continuation lines at `max_line_len`.
#[cfg(feature = "send")]
pub(crate) fn append_folded_b64(out: &mut String, sig_bytes: &[u8], max_line_len: usize) {
  let first_budget = max_line_len.saturating_sub(3).max(16);
  let cont_budget = max_line_len.saturating_sub(1).max(16);
  byte_b64::append_folded(sig_bytes, out, first_budget, cont_budget, "\r\n\t");
}

/// Removes the value inside the `b=` tag while preserving everything else verbatim
/// for canonicalized signature hashing (RFC 6376 §3.7).
#[cfg(feature = "verify")]
pub(crate) fn strip_b_tag_value(raw_line: &str) -> Result<String> {
  let colon = raw_line.find(':').ok_or(Error::InvalidDkimTag)?;
  let after_colon = colon + 1;
  let bytes = raw_line.as_bytes();
  let mut pos = after_colon;

  while pos < bytes.len() {
    let seg_end = bytes[pos..]
      .iter()
      .position(|&b| b == b';')
      .map_or(bytes.len(), |off| pos + off);
    let seg = &raw_line[pos..seg_end];
    if let Some(eq_off) = seg.find('=') {
      let name = trim_fws(&seg[..eq_off]);
      if name.eq_ignore_ascii_case("b") {
        let val_start = pos + eq_off + 1;
        let mut out = String::with_capacity(raw_line.len());
        out.push_str(&raw_line[..val_start]);
        out.push_str(&raw_line[seg_end..]);
        return Ok(out);
      }
    }
    if seg_end >= bytes.len() {
      break;
    }
    pos = seg_end + 1;
  }
  Err(Error::InvalidDkimTag)
}

#[cfg(feature = "verify")]
pub(crate) fn decode_b64_fws(input: &str) -> Result<Vec<u8>> {
  byte_b64::decode_fws(input.as_bytes()).map_err(|_| Error::InvalidBase64)
}

#[cfg(feature = "verify")]
pub(crate) fn trim_fws(s: &str) -> &str {
  s.trim_matches(|c: char| matches!(c, ' ' | '\t' | '\r' | '\n'))
}

#[cfg(feature = "verify")]
pub(crate) fn strip_fws(s: &str) -> String {
  s.chars()
    .filter(|c| !matches!(c, ' ' | '\t' | '\r' | '\n'))
    .collect()
}

/// Iterates `;`-delimited `name=val` tags without allocating a `HashSet<String>` or tag strings.
#[cfg(feature = "verify")]
use std::result;

#[cfg(feature = "verify")]
pub(crate) fn for_each_unique_tag<'a, E, F>(
  raw: &'a str,
  trim_ws: fn(&'a str) -> &'a str,
  malformed: fn() -> E,
  duplicate: fn() -> E,
  mut on_tag: F,
) -> result::Result<(), E>
where
  F: FnMut(&'a str, &'a str) -> result::Result<(), E>,
{
  let mut seen_stack: [&'a str; 24] = [""; 24];
  let mut seen_len = 0_usize;
  let mut seen_overflow: Vec<&'a str> = Vec::new();

  for part in raw.split(';') {
    let part = trim_ws(part);
    if part.is_empty() {
      continue;
    }
    let (raw_name, raw_val) = part.split_once('=').ok_or_else(malformed)?;
    let name = trim_ws(raw_name);
    let val = trim_ws(raw_val);
    if name.is_empty() {
      return Err(malformed());
    }
    let dup = seen_stack[..seen_len]
      .iter()
      .any(|s| s.eq_ignore_ascii_case(name))
      || seen_overflow.iter().any(|s| s.eq_ignore_ascii_case(name));
    if dup {
      return Err(duplicate());
    }
    if seen_len < seen_stack.len() {
      seen_stack[seen_len] = name;
      seen_len += 1;
    } else {
      seen_overflow.push(name);
    }
    on_tag(name, val)?;
  }
  Ok(())
}
