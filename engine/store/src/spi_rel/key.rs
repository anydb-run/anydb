//! R02-aligned physical key encoding and decoding for the `anydb_spi_rel` KV bridge.
//!
//! Layout:
//! - Colocated table prefix: `b's' || u8(shard_len) || shard || u64_be(table_id)`
//! - Non-colocated table prefix: `b't' || u64_be(table_id)`
//! - Row key: `<table_prefix> || b'r' || handle`
//! - Unique index key: `<table_prefix> || b'i' || u64_be(index_id) || b'u' || key_bytes`
//! - Index posting key: `<table_prefix> || b'i' || u64_be(index_id) || ...`
//! - FTS posting key: `<table_prefix> || b'f' || u64_be(index_id) || ordkey_bytes(token) || handle`

use anydb_spi_rel::{RelErr, RelResult};
use anydb_spi_type::{Datum, IndexId, KeyBuf, OwnedDatum, TableId};
use ordkey::{
  encode_bytes, encode_f32_arr, encode_f64_arr, encode_i8_arr, encode_i16_arr, encode_i32_arr,
  encode_i64_arr, encode_i128_arr, encode_u8_arr, encode_u16_arr, encode_u32_arr, encode_u64_arr,
  encode_u128_arr, prefix_end,
};

/// Domain tag for colocated tables declaring `shard_by`.
pub(crate) const COLOCATED_TAG: u8 = b's';
/// Domain tag for non-colocated tables.
const TABLE_TAG: u8 = b't';

/// Separator byte before the primary row handle.
const ROW_TAG: u8 = b'r';
/// Separator byte before an index identifier.
const INDEX_TAG: u8 = b'i';
/// Separator byte before a full-text inverted posting.
const FTS_TAG: u8 = b'f';
/// Auxiliary colocated quota counter record tag (managed outside relational CDC).
const QUOTA_TAG: u8 = b'q';

/// Tag marking a unique secondary index entry.
const IDX_UNIQUE_TAG: u8 = b'u';
/// Tag marking a non-unique secondary index entry.
const IDX_NON_UNIQUE_TAG: u8 = b'n';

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

/// Computes the exclusive upper bound for a half-open prefix scan.
#[inline]
pub(crate) fn prefix_upper(prefix: &[u8]) -> RelResult<Vec<u8>> {
  prefix_end(prefix)
    .ok_or_else(|| RelErr::Internal(Box::from("key prefix has no finite upper bound")))
}

/// Appends the shared leading prefix for all rows and indexes of `(table, shard)`.
pub(crate) fn table_prefix(colocated: bool, shard: &[u8], table: TableId) -> RelResult<Vec<u8>> {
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
pub(crate) fn row_prefix(colocated: bool, shard: &[u8], table: TableId) -> RelResult<Vec<u8>> {
  let mut buf = table_prefix(colocated, shard, table)?;
  buf.push(ROW_TAG);
  Ok(buf)
}

/// Builds the physical primary row key `(<table_prefix> || b'r' || handle)`.
pub(crate) fn row_key(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  handle: &[u8],
) -> RelResult<KeyBuf> {
  let mut buf = row_prefix(colocated, shard, table)?;
  buf.extend_from_slice(handle);
  Ok(KeyBuf::from(buf))
}

/// Builds the prefix matching every entry of one index inside `(table, shard)`.
pub(crate) fn index_prefix(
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
pub(crate) fn unique_index_key(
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

/// Builds a non-unique secondary index key carrying a length-delimited handle tail.
pub(crate) fn non_unique_index_key(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
  key_bytes: &[u8],
  handle: &[u8],
) -> RelResult<KeyBuf> {
  let mut buf = index_prefix(colocated, shard, table, index)?;
  buf.push(IDX_NON_UNIQUE_TAG);
  buf.extend_from_slice(key_bytes);
  buf.push(0);
  let handle_len = u32::try_from(handle.len())
    .map_err(|_| RelErr::TypeMismatch(Box::from("row handle length overflows u32")))?;
  buf.extend_from_slice(handle);
  buf.extend_from_slice(&handle_len.to_be_bytes());
  Ok(KeyBuf::from(buf))
}

/// Builds the scan prefix for all non-unique entries matching `key_bytes`.
pub(crate) fn non_unique_key_prefix(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
  key_bytes: &[u8],
) -> RelResult<Vec<u8>> {
  let mut buf = index_prefix(colocated, shard, table, index)?;
  buf.push(IDX_NON_UNIQUE_TAG);
  buf.extend_from_slice(key_bytes);
  buf.push(0);
  Ok(buf)
}

/// Builds the prefix matching all FTS postings of one token within `(table, shard, index)`.
pub(crate) fn fts_token_prefix(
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
pub(crate) fn fts_key(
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

/// Encodes borrowed index key datums in order-preserving byte order using `ordkey`.
///
/// # Errors
///
/// Returns [`RelErr::TypeMismatch`] when a vector datum's dimension exceeds `u32::MAX`.
pub fn try_encode_spi_key_col(col_li: &[Datum<'_>], out: &mut Vec<u8>) -> RelResult<()> {
  for datum in col_li {
    encode_datum_ord(*datum, out)?;
  }
  Ok(())
}

/// Encodes borrowed index key datums in order-preserving byte order using `ordkey`.
///
/// Pre-validated callers that cannot propagate errors may use this wrapper; fallible
/// paths should call [`try_encode_spi_key_col`].
pub fn encode_spi_key_col(col_li: &[Datum<'_>], out: &mut Vec<u8>) {
  if let Err(err) = try_encode_spi_key_col(col_li, out) {
    panic!("encode_spi_key_col failed: {err}");
  }
}

/// Encodes owned index key datums in order-preserving byte order using `ordkey`.
pub(crate) fn encode_owned_key_col(col_li: &[OwnedDatum], out: &mut Vec<u8>) -> RelResult<()> {
  for datum in col_li {
    encode_datum_ord(datum.as_datum(), out)?;
  }
  Ok(())
}

const KEY_TAG_NULL: u8 = 0;
const KEY_TAG_BOOL: u8 = 1;
const KEY_TAG_INT1: u8 = 2;
const KEY_TAG_UINT1: u8 = 3;
const KEY_TAG_INT2: u8 = 4;
const KEY_TAG_UINT2: u8 = 5;
const KEY_TAG_INT4: u8 = 6;
const KEY_TAG_UINT4: u8 = 7;
const KEY_TAG_INT8: u8 = 8;
const KEY_TAG_UINT8: u8 = 9;
const KEY_TAG_INT128: u8 = 10;
const KEY_TAG_UINT128: u8 = 11;
const KEY_TAG_FLOAT4: u8 = 12;
const KEY_TAG_FLOAT8: u8 = 13;
const KEY_TAG_TEXT: u8 = 14;
const KEY_TAG_BYTEA: u8 = 15;
const KEY_TAG_UUID: u8 = 16;
const KEY_TAG_TIMESTAMP: u8 = 17;
const KEY_TAG_DATE: u8 = 18;
const KEY_TAG_TIME: u8 = 19;
const KEY_TAG_TIMETZ: u8 = 20;
const KEY_TAG_INTERVAL: u8 = 21;
const KEY_TAG_OID: u8 = 22;
const KEY_TAG_JSONB: u8 = 23;
const KEY_TAG_INET: u8 = 24;
const KEY_TAG_NUMERIC: u8 = 25;
const KEY_TAG_ARRAY: u8 = 26;
const KEY_TAG_VECTOR: u8 = 27;

fn encode_datum_ord(datum: Datum<'_>, out: &mut Vec<u8>) -> RelResult<()> {
  match datum {
    Datum::Null => out.push(KEY_TAG_NULL),
    Datum::Bool(v) => {
      out.push(KEY_TAG_BOOL);
      out.push(u8::from(v));
    }
    Datum::Int1(v) => {
      out.push(KEY_TAG_INT1);
      out.extend_from_slice(&encode_i8_arr(v));
    }
    Datum::Uint1(v) => {
      out.push(KEY_TAG_UINT1);
      out.extend_from_slice(&encode_u8_arr(v));
    }
    Datum::Int2(v) => {
      out.push(KEY_TAG_INT2);
      out.extend_from_slice(&encode_i16_arr(v));
    }
    Datum::Uint2(v) => {
      out.push(KEY_TAG_UINT2);
      out.extend_from_slice(&encode_u16_arr(v));
    }
    Datum::Int4(v) => {
      out.push(KEY_TAG_INT4);
      out.extend_from_slice(&encode_i32_arr(v));
    }
    Datum::Uint4(v) => {
      out.push(KEY_TAG_UINT4);
      out.extend_from_slice(&encode_u32_arr(v));
    }
    Datum::Int8(v) => {
      out.push(KEY_TAG_INT8);
      out.extend_from_slice(&encode_i64_arr(v));
    }
    Datum::Uint8(v) => {
      out.push(KEY_TAG_UINT8);
      out.extend_from_slice(&encode_u64_arr(v));
    }
    Datum::Int128(v) => {
      out.push(KEY_TAG_INT128);
      out.extend_from_slice(&encode_i128_arr(v.get()));
    }
    Datum::Uint128(v) => {
      out.push(KEY_TAG_UINT128);
      out.extend_from_slice(&encode_u128_arr(v.get()));
    }
    Datum::Float4(v) => {
      out.push(KEY_TAG_FLOAT4);
      out.extend_from_slice(&encode_f32_arr(v));
    }
    Datum::Float8(v) => {
      out.push(KEY_TAG_FLOAT8);
      out.extend_from_slice(&encode_f64_arr(v));
    }
    Datum::Text(v) => {
      out.push(KEY_TAG_TEXT);
      encode_bytes(v.as_bytes(), out);
    }
    Datum::Bytea(v) => {
      out.push(KEY_TAG_BYTEA);
      encode_bytes(v, out);
    }
    Datum::Uuid(v) => {
      out.push(KEY_TAG_UUID);
      out.extend_from_slice(&v.0);
    }
    Datum::Timestamp(v) => {
      out.push(KEY_TAG_TIMESTAMP);
      out.extend_from_slice(&encode_i64_arr(v));
    }
    Datum::Date(v) => {
      out.push(KEY_TAG_DATE);
      out.extend_from_slice(&encode_i32_arr(v));
    }
    Datum::Time(v) => {
      out.push(KEY_TAG_TIME);
      out.extend_from_slice(&encode_i64_arr(v));
    }
    Datum::TimeTz(v, off) => {
      out.push(KEY_TAG_TIMETZ);
      out.extend_from_slice(&encode_i64_arr(v));
      out.extend_from_slice(&encode_i32_arr(off));
    }
    Datum::Interval(v) => {
      out.push(KEY_TAG_INTERVAL);
      out.extend_from_slice(&encode_i32_arr(v.month));
      out.extend_from_slice(&encode_i32_arr(v.day));
      out.extend_from_slice(&encode_i64_arr(v.micro));
    }
    Datum::Oid(v) => {
      out.push(KEY_TAG_OID);
      out.extend_from_slice(&encode_u32_arr(v));
    }
    Datum::Jsonb(v) => {
      out.push(KEY_TAG_JSONB);
      encode_bytes(v.as_bytes(), out);
    }
    Datum::Inet(v) => {
      out.push(KEY_TAG_INET);
      match v {
        anydb_spi_type::InetAddr::V4 { addr, prefix } => {
          out.push(4);
          out.push(prefix);
          out.extend_from_slice(&addr);
        }
        anydb_spi_type::InetAddr::V6 { addr, prefix } => {
          out.push(6);
          out.push(prefix);
          out.extend_from_slice(&addr);
        }
      }
    }
    Datum::Numeric(v) => {
      out.push(KEY_TAG_NUMERIC);
      encode_bytes(v.as_bytes(), out);
    }
    Datum::Array(v) => {
      out.push(KEY_TAG_ARRAY);
      encode_bytes(v.as_bytes(), out);
    }
    Datum::Vector(v) => {
      let dim = u32::try_from(v.len())
        .map_err(|_| RelErr::TypeMismatch(Box::from("vector dimension exceeds u32::MAX")))?;
      out.push(KEY_TAG_VECTOR);
      out.extend_from_slice(&encode_u32_arr(dim));
      for &elem in v {
        out.extend_from_slice(&encode_f32_arr(elem));
      }
    }
  }
  Ok(())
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
/// auxiliary record type (such as autoid watermarks, legacy `engine/catalog`
/// `b't'..b"_r"` rows, or colocated `b'q'` quota counters), and returns
/// `Err(RelErr::Internal)` when `key` starts with an R03 prefix (`b's'` or non-catalog
/// `b't'`) yet has a truncated or invalid payload.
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
    if rest.get(8) == Some(&b'_') {
      return Ok(None);
    }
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
        Err(RelErr::Internal(Box::from("R03 index key has unknown uniqueness tag")))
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
    QUOTA_TAG => Ok(None),
    _ => Err(RelErr::Internal(Box::from("R03 key has unknown record kind"))),
  }
}

type NonUniqueTail<'a> = (&'a [u8], &'a [u8]);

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
    .ok_or_else(|| RelErr::Internal(Box::from("non-unique index key handle length out of bounds")))?;
  if payload.get(sep) != Some(&0) {
    return Err(RelErr::Internal(Box::from(
      "non-unique index key missing zero separator",
    )));
  }
  Ok((&payload[..sep], &payload[sep + 1..len - 4]))
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn rv6_07_fts_token_prefix_escapes_nul_and_isolates_handles() -> RelResult<()> {
    let table = TableId::new(42);
    let index = IndexId::new(7);
    let shard = 9_u64.to_be_bytes();

    let key_a = fts_key(true, &shard, table, index, "ab", b"c\0d")?;
    let key_b = fts_key(true, &shard, table, index, "ab\0c", b"d")?;
    assert_ne!(
      key_a.as_slice(),
      key_b.as_slice(),
      "escaped FTS tokens must not collide across token/handle NUL boundaries"
    );

    let prefix_a = fts_token_prefix(true, &shard, table, index, "ab")?;
    let upper_a = prefix_upper(&prefix_a)?;
    assert!(
      key_a.as_slice() >= prefix_a.as_slice() && key_a.as_slice() < upper_a.as_slice(),
      "key_a must fall inside prefix_a scan bounds"
    );
    assert!(
      !(key_b.as_slice() >= prefix_a.as_slice() && key_b.as_slice() < upper_a.as_slice()),
      "prefix_a must not leak key_b"
    );

    let prefix_b = fts_token_prefix(true, &shard, table, index, "ab\0c")?;
    let upper_b = prefix_upper(&prefix_b)?;
    assert!(
      key_b.as_slice() >= prefix_b.as_slice() && key_b.as_slice() < upper_b.as_slice(),
      "key_b must fall inside prefix_b scan bounds"
    );
    assert!(
      !(key_a.as_slice() >= prefix_b.as_slice() && key_a.as_slice() < upper_b.as_slice()),
      "prefix_b must not match key_a"
    );

    let nul1 = fts_token_prefix(false, &[], table, index, "\0")?;
    let nul2 = fts_token_prefix(false, &[], table, index, "\0\0")?;
    let nul1_upper = prefix_upper(&nul1)?;
    assert_ne!(nul1, nul2);
    assert!(nul1 < nul1_upper);
    assert!(nul2 >= nul1_upper);

    let max_utf8 = fts_key(false, &[], table, index, "\u{10ffff}", &[0xff, 0x00, 0xff])?;
    let max_prefix = fts_token_prefix(false, &[], table, index, "\u{10ffff}")?;
    let max_upper = prefix_upper(&max_prefix)?;
    assert!(max_utf8.as_slice() >= max_prefix.as_slice());
    assert!(max_utf8.as_slice() < max_upper.as_slice());
    Ok(())
  }

  #[test]
  fn rv6_07_decode_kv_key_rejects_malformed_and_classifies_domains() -> RelResult<()> {
    let table = TableId::new(11);
    let index = IndexId::new(3);
    let shard = 1_u64.to_be_bytes();

    // Malformed non-unique index key missing separator byte.
    let mut bad_idx = index_prefix(true, &shard, table, index)?;
    bad_idx.push(IDX_NON_UNIQUE_TAG);
    bad_idx.extend_from_slice(b"key_without_sep");
    bad_idx.extend_from_slice(&4_u32.to_be_bytes());
    assert!(matches!(
      decode_kv_key(&bad_idx),
      Err(RelErr::Internal(msg)) if msg.contains("separator")
    ));

    // Malformed non-unique index key with oversized handle length.
    let mut overflow_idx = index_prefix(false, &[], table, index)?;
    overflow_idx.push(IDX_NON_UNIQUE_TAG);
    overflow_idx.extend_from_slice(b"k\0");
    overflow_idx.extend_from_slice(&99_u32.to_be_bytes());
    assert!(matches!(
      decode_kv_key(&overflow_idx),
      Err(RelErr::Internal(msg)) if msg.contains("out of bounds")
    ));

    // Truncated colocated key must fail closed rather than returning None.
    assert!(matches!(
      decode_kv_key(b"s\x08\x01\x02"),
      Err(RelErr::Internal(msg)) if msg.contains("truncated")
    ));

    // Autoid / foreign domain and legacy catalog keys return Ok(None).
    assert_eq!(decode_kv_key(b"autoid_key")?, None);
    let mut legacy = Vec::new();
    legacy.push(b't');
    legacy.extend_from_slice(&encode_i64_arr(1));
    legacy.extend_from_slice(b"_r\x01");
    assert_eq!(decode_kv_key(&legacy)?, None);

    // Auxiliary colocated quota counter (`b's' || 8 || tenant_id || table_id || b'q'`) returns Ok(None).
    let mut quota_key = Vec::with_capacity(19);
    quota_key.push(b's');
    quota_key.push(8);
    quota_key.extend_from_slice(&1_u64.to_be_bytes());
    quota_key.extend_from_slice(&9_u64.to_be_bytes());
    quota_key.push(b'q');
    assert_eq!(decode_kv_key(&quota_key)?, None);

    // Valid FTS key decodes cleanly.
    let fts = fts_key(true, &shard, table, index, "tok", b"h1")?;
    assert!(matches!(
      decode_kv_key(fts.as_slice())?,
      Some(DecodedKey::Fts { table: t, shard: s, index: i, .. })
        if t == table && s == shard && i == index
    ));
    Ok(())
  }
}
