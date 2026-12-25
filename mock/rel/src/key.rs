//! R02-aligned physical key layout for colocated, table, index, and FTS keys.

use anydb_spi_rel::{RelErr, RelResult};
use anydb_spi_type::{IndexId, KeyBuf, TableId};

/// Domain prefix for tables declaring `shard_by` colocation.
pub const COLOCATED_TAG: u8 = b's';
/// Domain prefix for non-colocated tables.
pub const TABLE_TAG: u8 = b't';

/// Marker separating table prefix and primary row handle.
const ROW_MARK: [u8; 2] = *b"_r";
/// Marker separating table prefix and secondary/unique index payload.
const INDEX_MARK: [u8; 2] = *b"_i";
/// Marker separating table prefix and full-text inverted posting.
const FTS_MARK: [u8; 2] = *b"_f";

/// Unique index marker byte placed after `index_id`.
const IDX_UNIQUE_TAG: u8 = b'u';
/// Non-unique index marker byte placed after `index_id`.
const IDX_NON_UNIQUE_TAG: u8 = b'n';

/// Computes the exclusive upper bound for a half-open prefix scan.
pub(crate) fn prefix_upper(prefix: &[u8]) -> RelResult<Vec<u8>> {
  let mut out = prefix.to_vec();
  while let Some(last) = out.last_mut() {
    if *last < u8::MAX {
      *last += 1;
      return Ok(out);
    }
    out.pop();
  }
  Err(RelErr::TypeMismatch(Box::from(
    "prefix has no finite upper bound",
  )))
}

/// Extracts the colocation shard prefix (`b's' || len || shard`) in constant time.
pub fn shard_prefix_of(key: &[u8]) -> Option<&[u8]> {
  if *key.first()? != COLOCATED_TAG {
    return None;
  }
  let shard_len = *key.get(1)? as usize;
  key.get(..2 + shard_len)
}

/// Builds the leading prefix shared by all rows and indexes of `(table, shard)`.
pub fn table_prefix(colocated: bool, shard: &[u8], table: TableId) -> RelResult<Vec<u8>> {
  let mut out = Vec::with_capacity(16 + shard.len());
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

/// Builds the physical row key for `(table, shard, handle)`.
pub fn row_key(colocated: bool, shard: &[u8], table: TableId, handle: &[u8]) -> RelResult<KeyBuf> {
  let mut buf = table_prefix(colocated, shard, table)?;
  buf.extend_from_slice(&ROW_MARK);
  buf.extend_from_slice(handle);
  Ok(KeyBuf::from(buf))
}

/// Builds the prefix matching all rows of `(table, shard)`.
pub fn row_prefix(colocated: bool, shard: &[u8], table: TableId) -> RelResult<Vec<u8>> {
  let mut buf = table_prefix(colocated, shard, table)?;
  buf.extend_from_slice(&ROW_MARK);
  Ok(buf)
}

/// Builds the prefix matching all entries of one index within `(table, shard)`.
pub fn index_prefix(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
) -> RelResult<Vec<u8>> {
  let mut buf = table_prefix(colocated, shard, table)?;
  buf.extend_from_slice(&INDEX_MARK);
  buf.extend_from_slice(&index.get().to_be_bytes());
  Ok(buf)
}

/// Builds a unique index key sharing the exact same shard prefix as the main row.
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

/// Builds a non-unique index key carrying an unambiguous length-prefixed handle suffix.
pub fn non_unique_index_key(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
  key_bytes: &[u8],
  handle: &[u8],
) -> RelResult<KeyBuf> {
  let handle_len = u32::try_from(handle.len())
    .map_err(|_| RelErr::TypeMismatch(Box::from("row handle length exceeds u32::MAX")))?;
  let mut buf = index_prefix(colocated, shard, table, index)?;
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
  key_bytes: &[u8],
) -> RelResult<Vec<u8>> {
  let mut buf = index_prefix(colocated, shard, table, index)?;
  buf.push(IDX_NON_UNIQUE_TAG);
  buf.extend_from_slice(key_bytes);
  buf.push(0);
  Ok(buf)
}

/// Half-open `[start, end)` physical scan bounds.
pub type KeyBounds = (Vec<u8>, Vec<u8>);

/// Builds the physical half-open `[start, end)` bounds for a unique or non-unique index range scan.
pub fn index_range_bounds(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
  unique: bool,
  bounds: (&[u8], &[u8]),
) -> RelResult<KeyBounds> {
  let tag = if unique {
    IDX_UNIQUE_TAG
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
    let mut e = base;
    e.extend_from_slice(bounds.1);
    e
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
  buf.extend_from_slice(&FTS_MARK);
  buf.extend_from_slice(&index.get().to_be_bytes());
  buf.extend_from_slice(token.as_bytes());
  buf.push(0);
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

/// Decoded logical identity of a KV key emitted through CDC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodedKey<'a> {
  /// Primary row key.
  Row {
    /// Table identifier.
    table: TableId,
    /// Shard prefix bytes (empty when non-colocated).
    shard: &'a [u8],
    /// Row handle bytes.
    handle: &'a [u8],
  },
  /// Secondary or unique index key.
  Index {
    /// Table identifier.
    table: TableId,
    /// Index identifier.
    index: IndexId,
    /// Encoded index key bytes.
    key: &'a [u8],
    /// Row handle suffix bytes (empty for unique entries where handle is in the value).
    handle: &'a [u8],
  },
}

/// Decodes a KV key produced by this module for zero-copy CDC translation.
pub fn decode_kv_key(key: &[u8]) -> Option<DecodedKey<'_>> {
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
  let table_raw = rest.get(..8)?;
  let table = TableId::new(u64::from_be_bytes(table_raw.try_into().ok()?));
  let after_table = rest.get(8..)?;
  let mark = after_table.get(..2)?;
  let body = after_table.get(2..)?;
  if mark == ROW_MARK {
    Some(DecodedKey::Row {
      table,
      shard,
      handle: body,
    })
  } else if mark == INDEX_MARK {
    let idx_raw = body.get(..8)?;
    let index = IndexId::new(u64::from_be_bytes(idx_raw.try_into().ok()?));
    let idx_tag = *body.get(8)?;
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
