//! Authoritative R03 physical KV key layout and zero-copy CDC decoder for `anydb_spi_rel`.
//!
//! Layout:
//! - Colocated table prefix: `b's' || u8(shard_len) || shard || u64_be(table_id)`
//! - Non-colocated table prefix: `b't' || u64_be(table_id)`
//! - Row key: `<table_prefix> || b'r' || handle`
//! - Unique index key: `<table_prefix> || b'i' || u64_be(index_id) || b'u' || key_bytes`
//! - Fixed-8B `IntPk` non-unique index key: `<table_prefix> || b'i' || u64_be(index_id) || b'k' || key_bytes || handle(8B)`
//! - Variable-handle non-unique index key: `<table_prefix> || b'i' || u64_be(index_id) || b'n' || key_bytes || 0x00 || handle || u32_be(handle_len)`
//! - FTS posting key: `<table_prefix> || b'f' || u64_be(index_id) || ordkey_bytes(token) || handle`

use anydb_spi_type::{IndexId, KeyBuf, TableId};
use ordkey::{encode_bytes, prefix_end};

use crate::error::{RelErr, RelResult};

/// Domain prefix for tables declaring `shard_by` colocation.
pub const COLOCATED_TAG: u8 = b's';
/// Domain prefix for non-colocated tables.
pub const TABLE_TAG: u8 = b't';
/// Separator byte between table prefix and primary row handle.
pub const ROW_TAG: u8 = b'r';
/// Separator byte between table prefix and secondary/unique index payload.
pub const INDEX_TAG: u8 = b'i';
/// Separator byte between table prefix and full-text inverted posting.
pub const FTS_TAG: u8 = b'f';

/// Auxiliary colocated quota counter record tag (managed outside relational CDC).
const QUOTA_TAG: u8 = b'q';
/// Auxiliary colocated object-reclaim record tag (managed outside relational CDC).
const RECLAIM_TAG: u8 = b'g';

/// Tag marking a unique secondary index entry.
const IDX_UNIQUE_TAG: u8 = b'u';
/// Tag marking a non-unique secondary index entry with variable-length handle trailer.
const IDX_NON_UNIQUE_TAG: u8 = b'n';
/// Tag marking a non-unique secondary index entry with fixed 8-byte `IntPk` handle.
const IDX_NON_UNIQUE_FIXED8_TAG: u8 = b'k';

/// Half-open key range `(start_inclusive, end_exclusive)`.
pub type KeyRangePair = (Vec<u8>, Vec<u8>);

/// Computes the half-open KV key range `[start, end)` covering all colocated R03 tables.
#[inline]
#[must_use]
pub fn rel_colocated_domain_range() -> KeyRangePair {
  (vec![COLOCATED_TAG], vec![COLOCATED_TAG + 1])
}

/// Computes the half-open KV key range `[start, end)` for one physical `(table, shard)`.
#[inline]
pub fn rel_table_range(colocated: bool, shard: &[u8], table: TableId) -> RelResult<KeyRangePair> {
  let start = table_prefix(colocated, shard, table)?;
  let end = prefix_upper(&start)?;
  Ok((start, end))
}

/// Computes the exclusive upper bound for a half-open prefix scan via `ordkey::prefix_end`.
#[inline]
pub fn prefix_upper(prefix: &[u8]) -> RelResult<Vec<u8>> {
  prefix_end(prefix)
    .ok_or_else(|| RelErr::Internal(Box::from("key prefix has no finite upper bound")))
}

/// Extracts the colocation shard prefix (`b's' || u8(shard_len) || shard`) in constant time.
#[inline]
#[must_use]
pub fn shard_prefix_of(key: &[u8]) -> Option<&[u8]> {
  if *key.first()? != COLOCATED_TAG {
    return None;
  }
  let shard_len = usize::from(*key.get(1)?);
  key.get(..2 + shard_len)
}

/// Appends the shared leading prefix for all rows and indexes of `(table, shard)`.
pub fn table_prefix(colocated: bool, shard: &[u8], table: TableId) -> RelResult<Vec<u8>> {
  let mut out = Vec::with_capacity(11 + shard.len());
  if colocated {
    let shard_len = u8::try_from(shard.len())
      .map_err(|_| RelErr::TypeMismatch(Box::from("shard key length exceeds 255 bytes")))?;
    out.push(COLOCATED_TAG);
    out.push(shard_len);
    out.extend_from_slice(shard);
  } else {
    out.push(TABLE_TAG);
  }
  out.extend_from_slice(&table.get().to_be_bytes());
  Ok(out)
}

/// Builds the prefix matching every primary row of `(table, shard)`.
pub fn row_prefix(colocated: bool, shard: &[u8], table: TableId) -> RelResult<Vec<u8>> {
  let mut buf = table_prefix(colocated, shard, table)?;
  buf.push(ROW_TAG);
  Ok(buf)
}

/// Builds the physical primary row key `(<table_prefix> || b'r' || handle)`.
pub fn row_key(colocated: bool, shard: &[u8], table: TableId, handle: &[u8]) -> RelResult<KeyBuf> {
  let mut buf = row_prefix(colocated, shard, table)?;
  buf.extend_from_slice(handle);
  Ok(KeyBuf::from(buf))
}

/// Builds the prefix matching every entry of one index inside `(table, shard)`.
pub fn index_prefix(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
) -> RelResult<Vec<u8>> {
  let mut buf = table_prefix(colocated, shard, table)?;
  buf.push(INDEX_TAG);
  buf.extend_from_slice(&index.get().to_be_bytes());
  Ok(buf)
}

/// Builds a unique secondary index key colocated under the same shard prefix.
pub fn unique_index_key(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
  key_bytes: &[u8],
) -> RelResult<KeyBuf> {
  let mut buf = index_prefix(colocated, shard, table, index)?;
  buf.push(IDX_UNIQUE_TAG);
  buf.extend_from_slice(key_bytes);
  Ok(KeyBuf::from(buf))
}

/// Builds a non-unique secondary index key.
///
/// Tables with `HandleLayout::IntPk` and 8-byte handles omit the `0x00` separator
/// and 4-byte length trailer, relying on prefix-free encoded key columns.
pub fn non_unique_index_key(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
  fixed8: bool,
  payload: (&[u8], &[u8]),
) -> RelResult<KeyBuf> {
  let (key_bytes, handle) = payload;
  let mut buf = index_prefix(colocated, shard, table, index)?;
  if fixed8 && handle.len() == 8 {
    buf.push(IDX_NON_UNIQUE_FIXED8_TAG);
    buf.extend_from_slice(key_bytes);
    buf.extend_from_slice(handle);
    return Ok(KeyBuf::from(buf));
  }
  let handle_len = u32::try_from(handle.len())
    .map_err(|_| RelErr::TypeMismatch(Box::from("row handle length overflows u32")))?;
  buf.push(IDX_NON_UNIQUE_TAG);
  buf.extend_from_slice(key_bytes);
  buf.push(0);
  buf.extend_from_slice(handle);
  buf.extend_from_slice(&handle_len.to_be_bytes());
  Ok(KeyBuf::from(buf))
}

/// Builds the scan prefix for all non-unique entries matching `key_bytes`.
pub fn non_unique_key_prefix(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
  fixed8: bool,
  key_bytes: &[u8],
) -> RelResult<Vec<u8>> {
  let mut buf = index_prefix(colocated, shard, table, index)?;
  if fixed8 {
    buf.push(IDX_NON_UNIQUE_FIXED8_TAG);
    buf.extend_from_slice(key_bytes);
  } else {
    buf.push(IDX_NON_UNIQUE_TAG);
    buf.extend_from_slice(key_bytes);
    buf.push(0);
  }
  Ok(buf)
}

/// Builds the physical half-open `[start, end)` bounds for a unique or non-unique index range scan.
pub fn index_range_bounds(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
  flags: (bool, bool),
  bounds: (&[u8], &[u8]),
) -> RelResult<KeyRangePair> {
  let (unique, fixed8) = flags;
  let tag = if unique {
    IDX_UNIQUE_TAG
  } else if fixed8 {
    IDX_NON_UNIQUE_FIXED8_TAG
  } else {
    IDX_NON_UNIQUE_TAG
  };
  let mut base = index_prefix(colocated, shard, table, index)?;
  base.push(tag);
  let mut start = base.clone();
  start.extend_from_slice(bounds.0);
  let end = if bounds.1.is_empty() {
    prefix_upper(&base)?
  } else {
    let mut upper = base;
    upper.extend_from_slice(bounds.1);
    upper
  };
  Ok((start, end))
}

/// Builds the prefix matching all FTS postings of one token within `(table, shard, index)`.
pub fn fts_token_prefix(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
  token: &str,
) -> RelResult<Vec<u8>> {
  let mut buf = table_prefix(colocated, shard, table)?;
  buf.push(FTS_TAG);
  buf.extend_from_slice(&index.get().to_be_bytes());
  encode_bytes(token.as_bytes(), &mut buf);
  Ok(buf)
}

/// Builds one FTS posting key for `(table, shard, index, token, handle)`.
pub fn fts_key(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
  token: &str,
  handle: &[u8],
) -> RelResult<KeyBuf> {
  let mut buf = fts_token_prefix(colocated, shard, table, index, token)?;
  buf.extend_from_slice(handle);
  Ok(KeyBuf::from(buf))
}

/// Decoded logical identity of a KV key produced by R03 physical layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodedKey<'a> {
  /// Primary row key `<table_prefix> || b'r' || handle`.
  Row {
    table: TableId,
    shard: &'a [u8],
    handle: &'a [u8],
  },
  /// Secondary index key `<table_prefix> || b'i' || index_id || ...`.
  Index {
    table: TableId,
    shard: &'a [u8],
    index: IndexId,
    key: &'a [u8],
    handle: &'a [u8],
  },
  /// Full-text inverted posting key `<table_prefix> || b'f' || index_id || payload`.
  Fts {
    table: TableId,
    shard: &'a [u8],
    index: IndexId,
    payload: &'a [u8],
  },
}

impl<'a> DecodedKey<'a> {
  /// Returns the table identifier encoded in this key.
  #[inline]
  #[must_use]
  pub const fn table(&self) -> TableId {
    match *self {
      Self::Row { table, .. } | Self::Index { table, .. } | Self::Fts { table, .. } => table,
    }
  }

  /// Returns the colocated shard slice (empty for non-colocated keys).
  #[inline]
  #[must_use]
  pub const fn shard(&self) -> &'a [u8] {
    match *self {
      Self::Row { shard, .. } | Self::Index { shard, .. } | Self::Fts { shard, .. } => shard,
    }
  }

  /// Returns `true` when this key addresses a primary table row.
  #[inline]
  #[must_use]
  pub const fn is_row(&self) -> bool {
    matches!(self, Self::Row { .. })
  }
}

/// Decodes a KV key produced by this module for zero-copy CDC translation.
///
/// Returns `Ok(None)` when `key` belongs to a foreign keyspace domain or
/// auxiliary record type (such as colocated `b'q'` quota counters), and returns
/// `Err(RelErr::Internal)` when `key` starts with a unified `b's'` or `b't'`
/// relational prefix yet has a truncated or invalid payload.
pub fn decode_kv_key(key: &[u8]) -> RelResult<Option<DecodedKey<'_>>> {
  let Some(&tag) = key.first() else {
    return Ok(None);
  };
  let (shard, rest) = if tag == COLOCATED_TAG {
    let &shard_len_raw = key
      .get(1)
      .ok_or_else(|| RelErr::Internal(Box::from("colocated R03 key missing shard length")))?;
    let shard_len = usize::from(shard_len_raw);
    let shard_end = 2usize
      .checked_add(shard_len)
      .ok_or_else(|| RelErr::Internal(Box::from("colocated R03 key shard length overflow")))?;
    let shard = key
      .get(2..shard_end)
      .ok_or_else(|| RelErr::Internal(Box::from("colocated R03 key shard bytes truncated")))?;
    let rest = key
      .get(shard_end..)
      .ok_or_else(|| RelErr::Internal(Box::from("colocated R03 key missing table suffix")))?;
    (shard, rest)
  } else if tag == TABLE_TAG {
    let rest = key
      .get(1..)
      .filter(|r| !r.is_empty())
      .ok_or_else(|| RelErr::Internal(Box::from("non-colocated R03 key truncated")))?;
    (&[][..], rest)
  } else {
    return Ok(None);
  };
  let table_raw: [u8; 8] = rest
    .get(..8)
    .and_then(|slice| slice.try_into().ok())
    .ok_or_else(|| RelErr::Internal(Box::from("R03 key missing 8-byte table id")))?;
  let table = TableId::new(u64::from_be_bytes(table_raw));
  let after_table = rest
    .get(8..)
    .ok_or_else(|| RelErr::Internal(Box::from("R03 key truncated after table id")))?;
  let &kind = after_table
    .first()
    .ok_or_else(|| RelErr::Internal(Box::from("R03 key missing record kind byte")))?;
  let body = after_table
    .get(1..)
    .ok_or_else(|| RelErr::Internal(Box::from("R03 key truncated after kind byte")))?;
  match kind {
    ROW_TAG => Ok(Some(DecodedKey::Row {
      table,
      shard,
      handle: body,
    })),
    INDEX_TAG => {
      let idx_raw: [u8; 8] = body
        .get(..8)
        .and_then(|slice| slice.try_into().ok())
        .ok_or_else(|| RelErr::Internal(Box::from("R03 index key missing 8-byte index id")))?;
      let index = IndexId::new(u64::from_be_bytes(idx_raw));
      let &idx_tag = body
        .get(8)
        .ok_or_else(|| RelErr::Internal(Box::from("R03 index key missing uniqueness tag")))?;
      let payload = body
        .get(9..)
        .ok_or_else(|| RelErr::Internal(Box::from("R03 index key payload truncated")))?;
      if idx_tag == IDX_UNIQUE_TAG {
        Ok(Some(DecodedKey::Index {
          table,
          shard,
          index,
          key: payload,
          handle: &[],
        }))
      } else if idx_tag == IDX_NON_UNIQUE_FIXED8_TAG {
        let (idx_key, handle) = split_fixed8_tail(payload)?;
        Ok(Some(DecodedKey::Index {
          table,
          shard,
          index,
          key: idx_key,
          handle,
        }))
      } else if idx_tag == IDX_NON_UNIQUE_TAG {
        let (idx_key, handle) = split_non_unique_tail(payload)?;
        Ok(Some(DecodedKey::Index {
          table,
          shard,
          index,
          key: idx_key,
          handle,
        }))
      } else {
        Err(RelErr::Internal(Box::from(
          "R03 index key has unknown uniqueness tag",
        )))
      }
    }
    FTS_TAG => {
      let idx_raw: [u8; 8] = body
        .get(..8)
        .and_then(|slice| slice.try_into().ok())
        .ok_or_else(|| RelErr::Internal(Box::from("R03 FTS key missing 8-byte index id")))?;
      let index = IndexId::new(u64::from_be_bytes(idx_raw));
      let payload = body
        .get(8..)
        .ok_or_else(|| RelErr::Internal(Box::from("R03 FTS key payload truncated")))?;
      Ok(Some(DecodedKey::Fts {
        table,
        shard,
        index,
        payload,
      }))
    }
    QUOTA_TAG | RECLAIM_TAG => Ok(None),
    _ => Err(RelErr::Internal(Box::from(
      "R03 key has unknown record kind",
    ))),
  }
}

type NonUniqueTail<'a> = (&'a [u8], &'a [u8]);

fn split_fixed8_tail(payload: &[u8]) -> RelResult<NonUniqueTail<'_>> {
  let split = payload.len().checked_sub(8).ok_or_else(|| {
    RelErr::Internal(Box::from(
      "non-unique fixed8 index key missing 8-byte handle",
    ))
  })?;
  Ok((&payload[..split], &payload[split..]))
}

fn split_non_unique_tail(payload: &[u8]) -> RelResult<NonUniqueTail<'_>> {
  let len = payload.len();
  if len < 5 {
    return Err(RelErr::Internal(Box::from(
      "non-unique index key missing handle trailer",
    )));
  }
  let raw_len: [u8; 4] = payload[len - 4..]
    .try_into()
    .map_err(|_| RelErr::Internal(Box::from("non-unique index key handle length truncated")))?;
  let h_len = usize::try_from(u32::from_be_bytes(raw_len))
    .map_err(|_| RelErr::Internal(Box::from("non-unique index key handle length overflow")))?;
  let sep = len
    .checked_sub(5)
    .and_then(|n| n.checked_sub(h_len))
    .ok_or_else(|| {
      RelErr::Internal(Box::from(
        "non-unique index key handle length out of bounds",
      ))
    })?;
  if payload.get(sep) != Some(&0) {
    return Err(RelErr::Internal(Box::from(
      "non-unique index key missing zero separator",
    )));
  }
  Ok((&payload[..sep], &payload[sep + 1..len - 4]))
}
