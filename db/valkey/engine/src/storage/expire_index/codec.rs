//! Segmented expiry index key and value codecs scoped to one physical database.
//!
//! Layout inside one physical database (`v{org}{gen}{space}{db}`):
//! - Key: `[db_head, b'X', bucket_be8, expire_at_ms_be8, k_suffix]`
//!   where `k_suffix = &meta_key[VALKEY_META_PREFIX_LEN..]` (`hash8 || raw_key`).
//! - Value:
//!   - Empty (`b""`) for string keys (`TAG_STRING`).
//!   - `[tag, instance_le16]` (17 bytes) for instance-backed collections.
//!
//! Tag `b'X'` (`0x58`) stays strictly disjoint from metadata (`b'M'..b'N'`) and
//! version (`b'V'..b'W'`) intervals while remaining inside the physical DB,
//! generation, and org ranges so whole-DB or generation reclaim deletes index
//! entries automatically.

use core::result::Result as CoreResult;

use anydb_ddl::{
  VALKEY_DB_HEAD_LEN, VALKEY_META_PREFIX_LEN, VALKEY_META_TAG, ValkeyDbHead, parse_valkey_db_head,
};
use thiserror::Error;

use crate::storage::{
  TAG_HASH, TAG_LIST, TAG_SET, TAG_STRING, TAG_ZSET,
  inline_pack::{ENC_INLINE, ENC_OUTLINE},
  instance::INSTANCE_ID_LEN,
  pathhash::TAG_PATHHASH,
  stream::TAG_STREAM,
};

/// Domain tag for the physical-database expiry index (`b'X'`).
pub(super) const VALKEY_EXPIRE_INDEX_TAG: u8 = b'X';

/// Exclusive end tag immediately following [`VALKEY_EXPIRE_INDEX_TAG`] (`b'Y'`).
pub(super) const VALKEY_EXPIRE_INDEX_END_TAG: u8 = b'Y';

/// Segment width in milliseconds for bucketed expiry ordering (1 second).
pub const EXPIRE_BUCKET_MS: u64 = 1_000;

/// Encoded width of `[db_head, b'X']`.
pub(super) const EXPIRE_INDEX_PREFIX_LEN: usize = VALKEY_DB_HEAD_LEN + 1;

/// Encoded width of `[db_head, b'X', bucket_be8, expire_at_ms_be8]`.
pub(super) const EXPIRE_INDEX_ENTRY_HEAD_LEN: usize = EXPIRE_INDEX_PREFIX_LEN + 16;

/// Minimum width of a metadata key suffix (`fnv1a64` 8-byte prefix).
const MIN_META_SUFFIX_LEN: usize = 8;

/// Encoded width of a collection target payload (`tag` + 16-byte LE instance id).
const COLLECTION_VAL_LEN: usize = 1 + INSTANCE_ID_LEN;

/// Errors returned by expiry index encoding, decoding, and bounded reclaim.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ExpireReclaimErr {
  /// Underlying KV operation or stored payload validation failed.
  #[error("ERR expiry index storage error")]
  Storage,
  /// Caller supplied a resume cursor outside the target database index prefix.
  #[error("ERR invalid expiry reclaim cursor")]
  InvalidCursor,
}

/// Target identity stored in an expiry index entry value for safe re-validation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexTarget {
  /// String key (`TAG_STRING`), encoded as an empty value.
  String,
  /// Inline small collection (`HASH`/`LIST`/`SET`/`ZSET` with `ENC_INLINE`), encoded as `[tag]`.
  Inline { tag: u8 },
  /// Instance-backed collection (`HASH`/`LIST`/`SET`/`ZSET`/`PATHHASH`/`STREAM`).
  Collection { tag: u8, instance: u128 },
}

#[inline]
const fn supports_inline_tag(tag: u8) -> bool {
  matches!(tag, TAG_HASH | TAG_LIST | TAG_SET | TAG_ZSET)
}

impl IndexTarget {
  /// Builds an [`IndexTarget`] from a validated main-key type tag and body.
  pub fn from_raw(tag: u8, body: &[u8]) -> CoreResult<Self, ExpireReclaimErr> {
    if tag == TAG_STRING {
      return Ok(Self::String);
    }
    if !is_collection_tag(tag) {
      return Err(ExpireReclaimErr::Storage);
    }
    if supports_inline_tag(tag) {
      let (&enc, rest) = body.split_first().ok_or(ExpireReclaimErr::Storage)?;
      if enc == ENC_INLINE {
        return Ok(Self::Inline { tag });
      }
      if enc != ENC_OUTLINE {
        return Err(ExpireReclaimErr::Storage);
      }
      let bytes = rest
        .get(..INSTANCE_ID_LEN)
        .ok_or(ExpireReclaimErr::Storage)?;
      let arr: [u8; INSTANCE_ID_LEN] = bytes.try_into().map_err(|_| ExpireReclaimErr::Storage)?;
      return Ok(Self::Collection {
        tag,
        instance: u128::from_le_bytes(arr),
      });
    }
    let bytes = body
      .get(..INSTANCE_ID_LEN)
      .ok_or(ExpireReclaimErr::Storage)?;
    let arr: [u8; INSTANCE_ID_LEN] = bytes.try_into().map_err(|_| ExpireReclaimErr::Storage)?;
    Ok(Self::Collection {
      tag,
      instance: u128::from_le_bytes(arr),
    })
  }

  /// Encodes this target identity into the index entry value bytes.
  pub fn encode(self) -> Vec<u8> {
    match self {
      Self::String => Vec::new(),
      Self::Inline { tag } => vec![tag],
      Self::Collection { tag, instance } => {
        let mut out = Vec::with_capacity(COLLECTION_VAL_LEN);
        out.push(tag);
        out.extend_from_slice(&instance.to_le_bytes());
        out
      }
    }
  }
}

/// Borrowed components decoded from one expiry index key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct DecodedIndexKey<'a> {
  /// Segment identifier `expire_at_ms / EXPIRE_BUCKET_MS`.
  pub bucket: u64,
  /// Absolute Unix deadline in milliseconds (`1..=i64::MAX`).
  pub expire_at_ms: u64,
  /// Metadata key suffix following `[db_head, b'M']` (`hash8 || raw_key`).
  pub k_suffix: &'a [u8],
}

/// Whether `tag` identifies an instance-backed collection type.
#[inline]
pub(super) const fn is_collection_tag(tag: u8) -> bool {
  matches!(
    tag,
    TAG_HASH | TAG_LIST | TAG_SET | TAG_ZSET | TAG_PATHHASH | TAG_STREAM
  )
}

/// Whether `expire_at_ms` is a valid positive deadline within `[1, i64::MAX]`.
#[inline]
pub const fn is_valid_deadline(expire_at_ms: u64) -> bool {
  expire_at_ms != 0 && expire_at_ms <= i64::MAX as u64
}

/// Segment bucket number for an absolute millisecond deadline.
#[inline]
pub const fn expire_bucket(expire_at_ms: u64) -> u64 {
  expire_at_ms / EXPIRE_BUCKET_MS
}

/// Builds the fixed `[db_head, b'X']` prefix covering one physical DB expiry index.
#[inline]
pub const fn expire_index_prefix(head: ValkeyDbHead) -> [u8; EXPIRE_INDEX_PREFIX_LEN] {
  let encoded = head.encode();
  let mut out = [0_u8; EXPIRE_INDEX_PREFIX_LEN];
  let mut idx = 0;
  while idx < VALKEY_DB_HEAD_LEN {
    out[idx] = encoded[idx];
    idx += 1;
  }
  out[VALKEY_DB_HEAD_LEN] = VALKEY_EXPIRE_INDEX_TAG;
  out
}

/// Builds the fixed `[db_head, b'Y']` exclusive end of one physical DB expiry index.
#[inline]
pub const fn expire_index_end(head: ValkeyDbHead) -> [u8; EXPIRE_INDEX_PREFIX_LEN] {
  let mut out = expire_index_prefix(head);
  out[VALKEY_DB_HEAD_LEN] = VALKEY_EXPIRE_INDEX_END_TAG;
  out
}

/// Builds the exact exclusive upper bound covering every deadline `<= now_ms`.
pub fn expire_scan_end(head: ValkeyDbHead, now_ms: u64) -> Vec<u8> {
  if now_ms >= i64::MAX as u64 {
    return expire_index_end(head).to_vec();
  }
  let next_ts = now_ms + 1;
  let next_bucket = expire_bucket(next_ts);
  let mut out = Vec::with_capacity(EXPIRE_INDEX_ENTRY_HEAD_LEN);
  out.extend_from_slice(&expire_index_prefix(head));
  out.extend_from_slice(&next_bucket.to_be_bytes());
  out.extend_from_slice(&next_ts.to_be_bytes());
  out
}

/// Builds the half-open `[start, end)` key interval covering one time bucket.
pub fn expire_bucket_bounds(head: ValkeyDbHead, bucket: u64) -> (Vec<u8>, Vec<u8>) {
  let prefix = expire_index_prefix(head);
  let mut start = Vec::with_capacity(EXPIRE_INDEX_PREFIX_LEN + 8);
  start.extend_from_slice(&prefix);
  start.extend_from_slice(&bucket.to_be_bytes());
  let end = match bucket.checked_add(1) {
    Some(next) => {
      let mut out = Vec::with_capacity(EXPIRE_INDEX_PREFIX_LEN + 8);
      out.extend_from_slice(&prefix);
      out.extend_from_slice(&next.to_be_bytes());
      out
    }
    None => expire_index_end(head).to_vec(),
  };
  (start, end)
}

type MetaKeyParts<'a> = (ValkeyDbHead, &'a [u8]);

/// Extracts the owning [`ValkeyDbHead`] and `k_suffix` from a metadata key.
pub(super) fn parse_meta_key(meta_key: &[u8]) -> CoreResult<MetaKeyParts<'_>, ExpireReclaimErr> {
  let (head, rest) = parse_valkey_db_head(meta_key).ok_or(ExpireReclaimErr::Storage)?;
  let (&tag, k_suffix) = rest.split_first().ok_or(ExpireReclaimErr::Storage)?;
  if tag != VALKEY_META_TAG || k_suffix.len() < MIN_META_SUFFIX_LEN {
    return Err(ExpireReclaimErr::Storage);
  }
  Ok((head, k_suffix))
}

/// Reconstructs the exact entity metadata key from its physical DB head and suffix.
pub fn meta_key_from_suffix(head: ValkeyDbHead, k_suffix: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(VALKEY_META_PREFIX_LEN + k_suffix.len());
  out.extend_from_slice(&head.encode());
  out.push(VALKEY_META_TAG);
  out.extend_from_slice(k_suffix);
  out
}

/// Encodes one expiry index key deriving the DB prefix directly from `meta_key`.
///
/// Deriving `ValkeyDbHead` from `meta_key` instead of the caller's active `Batch`
/// keeps cross-database RDB snapshot replay strictly inside each entry's own DB.
pub fn encode_index_key(
  meta_key: &[u8],
  expire_at_ms: u64,
) -> CoreResult<Vec<u8>, ExpireReclaimErr> {
  if !is_valid_deadline(expire_at_ms) {
    return Err(ExpireReclaimErr::Storage);
  }
  let (head, k_suffix) = parse_meta_key(meta_key)?;
  let bucket = expire_bucket(expire_at_ms);
  let mut out = Vec::with_capacity(EXPIRE_INDEX_ENTRY_HEAD_LEN + k_suffix.len());
  out.extend_from_slice(&expire_index_prefix(head));
  out.extend_from_slice(&bucket.to_be_bytes());
  out.extend_from_slice(&expire_at_ms.to_be_bytes());
  out.extend_from_slice(k_suffix);
  Ok(out)
}

/// Decodes and validates one expiry index key relative to its physical DB prefix.
pub(super) fn decode_index_key<'a>(
  prefix: &[u8],
  index_key: &'a [u8],
) -> CoreResult<DecodedIndexKey<'a>, ExpireReclaimErr> {
  let rest = index_key
    .strip_prefix(prefix)
    .ok_or(ExpireReclaimErr::Storage)?;
  let (head, k_suffix) = rest
    .split_first_chunk::<16>()
    .ok_or(ExpireReclaimErr::Storage)?;
  let bucket_bytes: [u8; 8] = head[..8]
    .try_into()
    .map_err(|_| ExpireReclaimErr::Storage)?;
  let ts_bytes: [u8; 8] = head[8..]
    .try_into()
    .map_err(|_| ExpireReclaimErr::Storage)?;
  let bucket = u64::from_be_bytes(bucket_bytes);
  let expire_at_ms = u64::from_be_bytes(ts_bytes);
  if !is_valid_deadline(expire_at_ms)
    || bucket != expire_bucket(expire_at_ms)
    || k_suffix.len() < MIN_META_SUFFIX_LEN
  {
    return Err(ExpireReclaimErr::Storage);
  }
  Ok(DecodedIndexKey {
    bucket,
    expire_at_ms,
    k_suffix,
  })
}

/// Decodes and validates an expiry index entry value into an [`IndexTarget`].
pub fn decode_index_value(raw: &[u8]) -> CoreResult<IndexTarget, ExpireReclaimErr> {
  if raw.is_empty() {
    return Ok(IndexTarget::String);
  }
  if raw.len() == 1 {
    let tag = raw[0];
    if !supports_inline_tag(tag) {
      return Err(ExpireReclaimErr::Storage);
    }
    return Ok(IndexTarget::Inline { tag });
  }
  if raw.len() != COLLECTION_VAL_LEN {
    return Err(ExpireReclaimErr::Storage);
  }
  let (&tag, inst_raw) = raw.split_first().ok_or(ExpireReclaimErr::Storage)?;
  if !is_collection_tag(tag) {
    return Err(ExpireReclaimErr::Storage);
  }
  let arr: [u8; INSTANCE_ID_LEN] = inst_raw.try_into().map_err(|_| ExpireReclaimErr::Storage)?;
  Ok(IndexTarget::Collection {
    tag,
    instance: u128::from_le_bytes(arr),
  })
}

/// Advances a paginated KV scan cursor strictly past `last_key` via `last_key || 0x00`.
#[inline]
pub fn next_scan_cursor(last_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(last_key.len() + 1);
  out.extend_from_slice(last_key);
  out.push(0);
  out
}
