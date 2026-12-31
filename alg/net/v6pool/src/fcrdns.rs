use alloc::{string::String, vec::Vec};

use byte_hex::{decode_hex_array, hex_pair};

use crate::error::{Error, Result};

const FCRDNS_PREFIX: &[u8] = b"v6-";
const FCRDNS_MID: &[u8] = b".v6.";
const IID_HEX_LEN: usize = 16;
const LABEL_MAX_LEN: usize = 63;
const FQDN_MAX_LEN: usize = 253;

/// Encodes an IID and host label into `v6-<16-hex>.<host_label>.v6.<root_base>`.
///
/// Labels are normalized to lowercase ASCII. A single trailing dot on
/// `root_base` is accepted and stripped from the output.
pub fn encode_fcrdns(iid: u64, host_label: &str, root_base: &str) -> Result<String> {
  let label = host_label.as_bytes();
  if !is_valid_label(label) {
    return Err(Error::InvalidFcrdns);
  }
  let root = normalize_root(root_base.as_bytes()).ok_or(Error::InvalidFcrdns)?;

  let total_len =
    FCRDNS_PREFIX.len() + IID_HEX_LEN + 1 + label.len() + FCRDNS_MID.len() + root.len();
  if total_len > FQDN_MAX_LEN {
    return Err(Error::InvalidFcrdns);
  }

  let mut hex_buf = [0u8; IID_HEX_LEN];
  write_hex_u64(iid, &mut hex_buf);

  let mut out = Vec::with_capacity(total_len);
  out.extend_from_slice(FCRDNS_PREFIX);
  out.extend_from_slice(&hex_buf);
  out.push(b'.');
  out.extend(label.iter().map(u8::to_ascii_lowercase));
  out.extend_from_slice(FCRDNS_MID);
  out.extend(root.iter().map(u8::to_ascii_lowercase));

  // Every pushed byte has been validated as lowercase ASCII.
  String::from_utf8(out).map_err(|_| Error::InvalidFcrdns)
}

/// Decodes `v6-<16-hex>.<host_label>.v6.<root_base>` (case-insensitive, optional trailing dot).
///
/// Returns `(host_label_lower, iid)` on match.
#[must_use]
pub fn decode_fcrdns(fqdn: &str, root_base: &str) -> Option<(String, u64)> {
  let root = normalize_root(root_base.as_bytes())?;
  let raw = fqdn.as_bytes();
  let body = raw.strip_suffix(b".").unwrap_or(raw);
  if body.len() > FQDN_MAX_LEN {
    return None;
  }

  let suffix_len = FCRDNS_MID.len() + root.len();
  if body.len() <= suffix_len {
    return None;
  }
  let (head, tail) = body.split_at(body.len() - suffix_len);
  let (mid, root_part) = tail.split_at(FCRDNS_MID.len());
  if !mid.eq_ignore_ascii_case(FCRDNS_MID) || !root_part.eq_ignore_ascii_case(root) {
    return None;
  }

  let min_head = FCRDNS_PREFIX.len() + IID_HEX_LEN + 2;
  if head.len() < min_head {
    return None;
  }
  let (prefix, rest) = head.split_at(FCRDNS_PREFIX.len());
  if !prefix.eq_ignore_ascii_case(FCRDNS_PREFIX) {
    return None;
  }
  let (hex_part, rest) = rest.split_at(IID_HEX_LEN);
  let iid = decode_hex_u64(hex_part)?;
  let (&dot, label) = rest.split_first()?;
  if dot != b'.' || !is_valid_label(label) {
    return None;
  }

  let mut lower = Vec::with_capacity(label.len());
  lower.extend(label.iter().map(u8::to_ascii_lowercase));
  String::from_utf8(lower).ok().map(|name| (name, iid))
}

#[inline]
fn is_valid_label(raw: &[u8]) -> bool {
  if raw.is_empty() || raw.len() > LABEL_MAX_LEN {
    return false;
  }
  let Some(&first) = raw.first() else {
    return false;
  };
  let Some(&last) = raw.last() else {
    return false;
  };
  if first == b'-' || last == b'-' {
    return false;
  }
  raw
    .iter()
    .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
}

#[inline]
fn normalize_root(raw: &[u8]) -> Option<&[u8]> {
  let trimmed = raw.strip_suffix(b".").unwrap_or(raw);
  if trimmed.is_empty() || trimmed.len() > FQDN_MAX_LEN {
    return None;
  }
  if trimmed.split(|&byte| byte == b'.').all(is_valid_label) {
    Some(trimmed)
  } else {
    None
  }
}

#[inline]
fn write_hex_u64(val: u64, out: &mut [u8; IID_HEX_LEN]) {
  for (byte, pair) in val.to_be_bytes().iter().zip(out.as_chunks_mut::<2>().0) {
    *pair = hex_pair(*byte);
  }
}

#[inline]
fn decode_hex_u64(raw: &[u8]) -> Option<u64> {
  decode_hex_array::<8>(raw).map(u64::from_be_bytes)
}
