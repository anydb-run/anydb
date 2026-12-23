//! R02-aligned physical key encoding and decoding for the `anydb_spi_rel` KV bridge.
//!
//! Layout:
//! - Colocated table prefix: `b's' || u8(shard_len) || shard || u64_be(table_id)`
//! - Non-colocated table prefix: `b't' || u64_be(table_id)`
//! - Row key: `<table_prefix> || b'r' || handle`
//! - Unique index key: `<table_prefix> || b'i' || u64_be(index_id) || b'u' || key_bytes`
//! - Index posting key: `<table_prefix> || b'i' || u64_be(index_id) || ...`
//! - FTS posting key: `<table_prefix> || b'f' || u64_be(index_id) || token || 0x00 || handle`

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

/// Tag marking a unique secondary index entry.
const IDX_UNIQUE_TAG: u8 = b'u';
/// Tag marking a non-unique secondary index entry.
const IDX_NON_UNIQUE_TAG: u8 = b'n';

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
  buf.extend_from_slice(token.as_bytes());
  buf.push(0);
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
pub fn encode_spi_key_col(col_li: &[Datum<'_>], out: &mut Vec<u8>) {
  for datum in col_li {
    encode_datum_ord(*datum, out);
  }
}

/// Encodes owned index key datums in order-preserving byte order using `ordkey`.
pub(crate) fn encode_owned_key_col(col_li: &[OwnedDatum], out: &mut Vec<u8>) {
  for datum in col_li {
    encode_datum_ord(datum.as_datum(), out);
  }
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

fn encode_datum_ord(datum: Datum<'_>, out: &mut Vec<u8>) {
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
      out.push(KEY_TAG_VECTOR);
      out.extend_from_slice(&encode_u32_arr(v.len() as u32));
      for &elem in v {
        out.extend_from_slice(&encode_f32_arr(elem));
      }
    }
  }
}

/// Decoded logical identity of a KV key emitted through CDC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DecodedKey<'a> {
  Row {
    table: TableId,
    shard: &'a [u8],
    handle: &'a [u8],
  },
  Index {
    table: TableId,
    index: IndexId,
    key: &'a [u8],
    handle: &'a [u8],
  },
}

/// Decodes a KV key produced by this module for zero-copy CDC translation.
pub(crate) fn decode_kv_key(key: &[u8]) -> Option<DecodedKey<'_>> {
  let &tag = key.first()?;
  let (shard, rest) = if tag == COLOCATED_TAG {
    let shard_len = *key.get(1)? as usize;
    let shard_end = 2usize.checked_add(shard_len)?;
    (key.get(2..shard_end)?, key.get(shard_end..)?)
  } else if tag == TABLE_TAG {
    (&[][..], key.get(1..)?)
  } else {
    return None;
  };
  let table_raw: [u8; 8] = rest.get(..8)?.try_into().ok()?;
  let table = TableId::new(u64::from_be_bytes(table_raw));
  let after_table = rest.get(8..)?;
  let &kind = after_table.first()?;
  let body = after_table.get(1..)?;
  if kind == ROW_TAG {
    Some(DecodedKey::Row {
      table,
      shard,
      handle: body,
    })
  } else if kind == INDEX_TAG {
    let idx_raw: [u8; 8] = body.get(..8)?.try_into().ok()?;
    let index = IndexId::new(u64::from_be_bytes(idx_raw));
    let &idx_tag = body.get(8)?;
    let payload = body.get(9..)?;
    if idx_tag == IDX_UNIQUE_TAG {
      Some(DecodedKey::Index {
        table,
        index,
        key: payload,
        handle: &[],
      })
    } else if idx_tag == IDX_NON_UNIQUE_TAG {
      let (idx_key, handle) = split_non_unique_tail(payload);
      Some(DecodedKey::Index {
        table,
        index,
        key: idx_key,
        handle,
      })
    } else {
      None
    }
  } else {
    None
  }
}

fn split_non_unique_tail(payload: &[u8]) -> (&[u8], &[u8]) {
  let len = payload.len();
  if let Some(raw_len) = payload.get(len.saturating_sub(4)..)
    && let Ok(arr) = raw_len.try_into()
    && len >= 5
  {
    let h_len = u32::from_be_bytes(arr) as usize;
    if let Some(sep) = len.checked_sub(5).and_then(|n| n.checked_sub(h_len))
      && payload.get(sep) == Some(&0)
      && let Some(idx_key) = payload.get(..sep)
      && let Some(handle) = payload.get(sep + 1..len - 4)
    {
      return (idx_key, handle);
    }
  }
  (payload, &[])
}
