//! Disjoint replica metadata (`m/{key}`) and compact version-bound payload blob (`d/{ver}/{key}`) keys.

use core::str::from_utf8;

use anydb_spi_obj::{ObjErr, ObjKey, ObjResult};
use anydb_spi_type::Epoch;
use byte_b64::{decode_ord_slice, encode_ord_slice, pull_ord_u64, push_ord_u64};

use super::WriteVer;

const META_PREFIX: &str = "m/";
/// Key prefix for external versioned payload blobs `d/{packed_ver}/{key}`.
pub const BLOB_PREFIX: &str = "d/";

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

fn encode_compact_ver(ver: WriteVer) -> ObjResult<([u8; 48], usize)> {
  let mut raw = [0_u8; 36];
  let mut pos = 0_usize;
  for v in [ver.epoch.0, ver.seq, ver.writer_id, ver.attempt_seq] {
    let n = push_ord_u64(v, &mut raw[pos..])
      .ok_or_else(|| ObjErr::Protocol("wal version varint buffer overflow".into()))?;
    pos += n;
  }
  let mut out = [0_u8; 48];
  let out_len = encode_ord_slice(&raw[..pos], &mut out)
    .ok_or_else(|| ObjErr::Protocol("wal version base64 buffer overflow".into()))?;
  Ok((out, out_len))
}

fn decode_compact_ver(tok: &[u8]) -> Option<WriteVer> {
  if tok.is_empty() || tok.len() > 48 {
    return None;
  }
  let mut raw = [0_u8; 36];
  let Ok(out_pos) = decode_ord_slice(tok, &mut raw) else {
    return None;
  };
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
  let (tok, tok_len) = encode_compact_ver(ver)?;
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
