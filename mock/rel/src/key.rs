//! R02-aligned physical key layout for colocated, table, index, FTS, and outbox keys.

use anydb_spi_type::{IndexId, KeyBuf, TableId};

/// Domain prefix for tables declaring `shard_by` colocation.
pub const COLOCATED_TAG: u8 = b's';
/// Domain prefix for non-colocated tables.
pub const TABLE_TAG: u8 = b't';
/// Domain prefix for transactional outbox rows.
pub const OUTBOX_TAG: u8 = b'o';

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
///
/// Returns an empty vector when no finite successor exists (unbounded).
pub fn prefix_end(prefix: &[u8]) -> Vec<u8> {
  let mut out = prefix.to_vec();
  while let Some(last) = out.last_mut() {
    if *last < u8::MAX {
      *last += 1;
      return out;
    }
    out.pop();
  }
  Vec::new()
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
pub fn table_prefix(colocated: bool, shard: &[u8], table: TableId) -> Vec<u8> {
  let mut out = Vec::with_capacity(16 + shard.len());
  if colocated {
    let shard_len = shard.len().min(u8::MAX as usize);
    out.push(COLOCATED_TAG);
    out.push(shard_len as u8);
    out.extend_from_slice(shard.get(..shard_len).unwrap_or(&[]));
  } else {
    out.push(TABLE_TAG);
  }
  out.extend_from_slice(&table.get().to_be_bytes());
  out
}

/// Builds the physical row key for `(table, shard, handle)`.
pub fn row_key(colocated: bool, shard: &[u8], table: TableId, handle: &[u8]) -> KeyBuf {
  let mut buf = table_prefix(colocated, shard, table);
  buf.extend_from_slice(&ROW_MARK);
  buf.extend_from_slice(handle);
  KeyBuf::from(buf)
}

/// Builds the prefix matching all rows of `(table, shard)`.
pub fn row_prefix(colocated: bool, shard: &[u8], table: TableId) -> Vec<u8> {
  let mut buf = table_prefix(colocated, shard, table);
  buf.extend_from_slice(&ROW_MARK);
  buf
}

/// Builds the prefix matching all entries of one index within `(table, shard)`.
pub fn index_prefix(colocated: bool, shard: &[u8], table: TableId, index: IndexId) -> Vec<u8> {
  let mut buf = table_prefix(colocated, shard, table);
  buf.extend_from_slice(&INDEX_MARK);
  buf.extend_from_slice(&index.get().to_be_bytes());
  buf
}

/// Builds a unique index key sharing the exact same shard prefix as the main row.
pub fn unique_index_key(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
  key_bytes: &[u8],
) -> KeyBuf {
  let mut buf = index_prefix(colocated, shard, table, index);
  buf.push(IDX_UNIQUE_TAG);
  buf.extend_from_slice(key_bytes);
  KeyBuf::from(buf)
}

/// Builds a non-unique index key carrying an unambiguous length-prefixed handle suffix.
pub fn non_unique_index_key(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
  key_bytes: &[u8],
  handle: &[u8],
) -> KeyBuf {
  let mut buf = index_prefix(colocated, shard, table, index);
  buf.push(IDX_NON_UNIQUE_TAG);
  buf.extend_from_slice(key_bytes);
  buf.push(0);
  buf.extend_from_slice(&(handle.len() as u32).to_be_bytes());
  buf.extend_from_slice(handle);
  KeyBuf::from(buf)
}

/// Builds the scan prefix for all non-unique entries matching `key_bytes`.
pub fn non_unique_key_prefix(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
  key_bytes: &[u8],
) -> Vec<u8> {
  let mut buf = index_prefix(colocated, shard, table, index);
  buf.push(IDX_NON_UNIQUE_TAG);
  buf.extend_from_slice(key_bytes);
  buf.push(0);
  buf
}

/// Builds the prefix matching all FTS postings of one token within `(table, shard, index)`.
pub fn fts_token_prefix(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
  token: &str,
) -> Vec<u8> {
  let mut buf = table_prefix(colocated, shard, table);
  buf.extend_from_slice(&FTS_MARK);
  buf.extend_from_slice(&index.get().to_be_bytes());
  buf.extend_from_slice(token.as_bytes());
  buf.push(0);
  buf
}

/// Builds one FTS posting key for `(table, shard, index, token, handle)`.
pub fn fts_key(
  colocated: bool,
  shard: &[u8],
  table: TableId,
  index: IndexId,
  token: &str,
  handle: &[u8],
) -> KeyBuf {
  let mut buf = fts_token_prefix(colocated, shard, table, index, token);
  buf.extend_from_slice(handle);
  KeyBuf::from(buf)
}

/// Builds one transactional outbox key.
pub fn outbox_key(id: u64) -> Vec<u8> {
  let mut buf = Vec::with_capacity(9);
  buf.push(OUTBOX_TAG);
  buf.extend_from_slice(&id.to_be_bytes());
  buf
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
  /// Transactional outbox record.
  Outbox {
    /// Outbox sequence identifier.
    id: u64,
  },
}

/// Decodes a KV key produced by this module for zero-copy CDC translation.
pub fn decode_kv_key(key: &[u8]) -> Option<DecodedKey<'_>> {
  let &tag = key.first()?;
  if tag == OUTBOX_TAG {
    let raw = key.get(1..9)?;
    return Some(DecodedKey::Outbox {
      id: u64::from_be_bytes(raw.try_into().ok()?),
    });
  }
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
  if len < 5 {
    return (payload, &[]);
  }
  for pos in (0..len.saturating_sub(4)).rev() {
    if payload.get(pos) == Some(&0)
      && let Some(raw_len) = payload.get(pos + 1..pos + 5)
      && let Ok(arr) = raw_len.try_into()
    {
      let h_len = u32::from_be_bytes(arr) as usize;
      if pos + 5 + h_len == len {
        return (
          payload.get(..pos).unwrap_or(&[]),
          payload.get(pos + 5..).unwrap_or(&[]),
        );
      }
    }
  }
  (payload, &[])
}
