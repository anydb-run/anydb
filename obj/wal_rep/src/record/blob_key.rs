//! Disjoint replica metadata (`m/{key}`) and compact version-bound payload blob (`d/{ver}/{key}`) keys.

use core::str::from_utf8;

use anydb_spi_obj::{ObjErr, ObjKey, ObjResult};
use anydb_spi_type::Epoch;
use byte_b64::B64_ORD;

use super::WriteVer;

const META_PREFIX: &str = "m/";
/// Key prefix for external versioned payload blobs `d/{packed_ver}/{key}`.
pub const BLOB_PREFIX: &str = "d/";
const B64_INVALID: u8 = 0xFF;

const B64_ORD_DEC: [u8; 256] = {
  let mut table = [B64_INVALID; 256];
  let mut idx = 0_usize;
  while idx < B64_ORD.len() {
    table[B64_ORD[idx] as usize] = idx as u8;
    idx += 1;
  }
  table
};

/// Builds the replica metadata key `m/{key}`.
pub(crate) fn meta_key(key: &ObjKey) -> ObjResult<ObjKey> {
  let raw = format!("{META_PREFIX}{}", key.as_str());
  ObjKey::parse(&raw)
}

/// Builds the replica metadata prefix `m/{prefix}`.
pub(crate) fn meta_prefix(prefix: &str) -> String {
  format!("{META_PREFIX}{prefix}")
}

/// Strips the `m/` namespace prefix from a replica metadata key.
pub(crate) fn strip_meta_key(raw: &str) -> Option<&str> {
  raw.strip_prefix(META_PREFIX)
}

// Prefix-free order-preserving big-endian varint encoding (`0..=u64::MAX` -> 1..=9 bytes).
#[inline]
fn push_ord_u64(v: u64, dst: &mut [u8; 36], pos: &mut usize) {
  if v <= 240 {
    dst[*pos] = v as u8;
    *pos += 1;
  } else if v <= 2288 {
    let d = v - 241;
    dst[*pos] = 241 + (d >> 8) as u8;
    dst[*pos + 1] = (d & 0xFF) as u8;
    *pos += 2;
  } else if v <= 67_824 {
    let d = v - 2289;
    dst[*pos] = 249;
    dst[*pos + 1] = (d >> 8) as u8;
    dst[*pos + 2] = (d & 0xFF) as u8;
    *pos += 3;
  } else {
    let len = (64_usize.saturating_sub(v.leading_zeros() as usize)).div_ceil(8);
    dst[*pos] = 247 + len as u8;
    let be = v.to_be_bytes();
    dst[*pos + 1..*pos + 1 + len].copy_from_slice(&be[8 - len..]);
    *pos += 1 + len;
  }
}

fn encode_compact_ver(ver: WriteVer) -> ([u8; 48], usize) {
  let mut raw = [0_u8; 36];
  let mut pos = 0_usize;
  push_ord_u64(ver.epoch.0, &mut raw, &mut pos);
  push_ord_u64(ver.seq, &mut raw, &mut pos);
  push_ord_u64(ver.writer_id, &mut raw, &mut pos);
  push_ord_u64(ver.attempt_seq, &mut raw, &mut pos);

  let mut out = [0_u8; 48];
  let mut oi = 0_usize;
  let mut ri = 0_usize;
  while ri + 3 <= pos {
    let b0 = raw[ri];
    let b1 = raw[ri + 1];
    let b2 = raw[ri + 2];
    out[oi] = B64_ORD[usize::from(b0 >> 2)];
    out[oi + 1] = B64_ORD[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))];
    out[oi + 2] = B64_ORD[usize::from(((b1 & 0x0F) << 2) | (b2 >> 6))];
    out[oi + 3] = B64_ORD[usize::from(b2 & 0x3F)];
    ri += 3;
    oi += 4;
  }
  let rem = pos - ri;
  if rem == 1 {
    let b0 = raw[ri];
    out[oi] = B64_ORD[usize::from(b0 >> 2)];
    out[oi + 1] = B64_ORD[usize::from((b0 & 0x03) << 4)];
    oi += 2;
  } else if rem == 2 {
    let b0 = raw[ri];
    let b1 = raw[ri + 1];
    out[oi] = B64_ORD[usize::from(b0 >> 2)];
    out[oi + 1] = B64_ORD[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))];
    out[oi + 2] = B64_ORD[usize::from((b1 & 0x0F) << 2)];
    oi += 3;
  }
  (out, oi)
}

#[inline]
fn pull_ord_u64(src: &mut &[u8]) -> Option<u64> {
  let (&tag, rest) = src.split_first()?;
  if tag <= 240 {
    *src = rest;
    return Some(u64::from(tag));
  }
  if tag <= 248 {
    let (&b1, tail) = rest.split_first()?;
    *src = tail;
    return Some((((u64::from(tag - 241)) << 8) | u64::from(b1)) + 241);
  }
  if tag == 249 {
    let (&[b1, b2], tail) = rest.split_first_chunk::<2>()?;
    *src = tail;
    return Some(((u64::from(b1) << 8) | u64::from(b2)) + 2289);
  }
  let len = usize::from(tag - 247);
  if !(3..=8).contains(&len) {
    return None;
  }
  let (payload, tail) = rest.split_at_checked(len)?;
  if len > 3 && payload.first() == Some(&0) {
    return None;
  }
  let mut v = 0_u64;
  for &b in payload {
    v = (v << 8) | u64::from(b);
  }
  if v <= 67_824 {
    return None;
  }
  *src = tail;
  Some(v)
}

fn decode_compact_ver(tok: &[u8]) -> Option<WriteVer> {
  if tok.is_empty() || tok.len() > 48 {
    return None;
  }
  let rem = tok.len() % 4;
  if rem == 1 {
    return None;
  }
  let mut raw = [0_u8; 36];
  let mut out_pos = 0_usize;
  let (chunks, tail) = tok.as_chunks::<4>();
  for &[a, b, c, d] in chunks {
    let v0 = B64_ORD_DEC[usize::from(a)];
    let v1 = B64_ORD_DEC[usize::from(b)];
    let v2 = B64_ORD_DEC[usize::from(c)];
    let v3 = B64_ORD_DEC[usize::from(d)];
    if (v0 | v1 | v2 | v3) == B64_INVALID {
      return None;
    }
    raw[out_pos] = (v0 << 2) | (v1 >> 4);
    raw[out_pos + 1] = (v1 << 4) | (v2 >> 2);
    raw[out_pos + 2] = (v2 << 6) | v3;
    out_pos += 3;
  }
  match *tail {
    [] => {}
    [a, b] => {
      let v0 = B64_ORD_DEC[usize::from(a)];
      let v1 = B64_ORD_DEC[usize::from(b)];
      if (v0 | v1) == B64_INVALID || (v1 & 0x0F) != 0 {
        return None;
      }
      raw[out_pos] = (v0 << 2) | (v1 >> 4);
      out_pos += 1;
    }
    [a, b, c] => {
      let v0 = B64_ORD_DEC[usize::from(a)];
      let v1 = B64_ORD_DEC[usize::from(b)];
      let v2 = B64_ORD_DEC[usize::from(c)];
      if (v0 | v1 | v2) == B64_INVALID || (v2 & 0x03) != 0 {
        return None;
      }
      raw[out_pos] = (v0 << 2) | (v1 >> 4);
      raw[out_pos + 1] = (v1 << 4) | (v2 >> 2);
      out_pos += 2;
    }
    _ => return None,
  }
  let mut cur = &raw[..out_pos];
  let epoch = Epoch(pull_ord_u64(&mut cur)?);
  let seq = pull_ord_u64(&mut cur)?;
  let writer_id = pull_ord_u64(&mut cur)?;
  let attempt_seq = pull_ord_u64(&mut cur)?;
  if !cur.is_empty() {
    return None;
  }
  Some(WriteVer {
    epoch,
    seq,
    writer_id,
    attempt_seq,
  })
}

/// Parses a version-bound payload blob key `d/{packed_ver}/{key}` into `(ver, logical_key)`.
///
/// Rejects malformed or non-canonical tokens, non-zero base64 trailing bits,
/// trailing bytes after the four version varints, and empty logical keys.
pub fn parse_blob_key(raw: &str) -> Option<(WriteVer, &str)> {
  let rest = raw.strip_prefix(BLOB_PREFIX)?;
  let (tok, key) = rest.split_once('/')?;
  if key.is_empty() {
    return None;
  }
  let ver = decode_compact_ver(tok.as_bytes())?;
  Some((ver, key))
}

/// Builds the immutable compact version-bound payload blob key `d/{packed_ver}/{logical_key}`.
pub fn blob_key_str(logical_key: &str, ver: WriteVer) -> ObjResult<ObjKey> {
  let (tok, tok_len) = encode_compact_ver(ver);
  let tok_str = from_utf8(&tok[..tok_len])
    .map_err(|_| ObjErr::Protocol("wal version token is not valid utf-8".into()))?;
  if tok_str.is_empty() {
    return Err(ObjErr::Protocol("wal version token is empty".into()));
  }
  let mut raw = String::with_capacity(3 + tok_len + logical_key.len());
  raw.push_str(BLOB_PREFIX);
  raw.push_str(tok_str);
  raw.push('/');
  raw.push_str(logical_key);
  ObjKey::parse(&raw)
}

/// Builds the immutable compact version-bound payload blob key `d/{packed_ver}/{key}`.
pub fn blob_key(key: &ObjKey, ver: WriteVer) -> ObjResult<ObjKey> {
  blob_key_str(key.as_str(), ver)
}
