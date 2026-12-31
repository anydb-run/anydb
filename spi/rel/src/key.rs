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

use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_type::{IndexId, KeyBuf, TableId, TenantId};
use ordkey::{encode_bytes, prefix_end};

use crate::{
  error::{RelErr, RelResult},
  meta::TableSchema,
  txn::{RelKey, RelRow},
};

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
/// Auxiliary colocated mail route-cycle fence and reclaim cursor tag.
const MAIL_CYCLE_OR_CURSOR_TAG: u8 = b'c';
/// Auxiliary colocated mail forward-destination opt-out pointer tag.
const MAIL_OPTOUT_TAG: u8 = b'o';
/// Auxiliary colocated mail forward outbox destination pointer tag.
const MAIL_OUTBOX_TAG: u8 = b'x';
/// Auxiliary colocated snapshot-isolation tracking tag (`rel/engine/store`).
const SSI_AUX_TAG: u8 = b's';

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

/// Computes the half-open KV key range covering all fixed 8-byte tenant shard keys.
#[inline]
#[must_use]
pub fn colocated_tenant_domain_range() -> KeyRangePair {
  (vec![COLOCATED_TAG, 8], vec![COLOCATED_TAG, 8 + 1])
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

/// Builds the leading colocation shard prefix (`b's' || u8(shard_len) || shard`).
fn colocated_shard_prefix(shard: &[u8]) -> RelResult<Vec<u8>> {
  let shard_len = u8::try_from(shard.len())
    .map_err(|_| RelErr::TypeMismatch(Box::from("shard key length exceeds 255 bytes")))?;
  let mut out = Vec::with_capacity(2 + shard.len());
  out.push(COLOCATED_TAG);
  out.push(shard_len);
  out.extend_from_slice(shard);
  Ok(out)
}

/// Builds the prefix immediately after every key belonging to `shard`.
///
/// Works for arbitrary shard widths because the shard prefix is advanced as an
/// ordered byte prefix instead of a fixed-width integer.
pub fn next_shard_prefix(shard: &[u8]) -> RelResult<Vec<u8>> {
  prefix_upper(&colocated_shard_prefix(shard)?)
}

/// Builds the leading colocation shard prefix for a fixed 8-byte tenant shard.
#[inline]
#[must_use]
pub fn colocated_tenant_shard_prefix(tenant_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(10);
  out.push(COLOCATED_TAG);
  out.push(8);
  out.extend_from_slice(&tenant_id.to_be_bytes());
  out
}

/// Builds the authoritative table prefix for a colocated `(shard, table)` pair.
#[inline]
pub fn colocated_table_prefix(shard: &[u8], table: TableId) -> RelResult<Vec<u8>> {
  let mut out = colocated_shard_prefix(shard)?;
  out.extend_from_slice(&table.get().to_be_bytes());
  Ok(out)
}

/// Builds the authoritative table prefix for a non-colocated `table`.
#[inline]
#[must_use]
pub fn non_colocated_table_prefix(table: TableId) -> Vec<u8> {
  let mut out = Vec::with_capacity(9);
  out.push(TABLE_TAG);
  out.extend_from_slice(&table.get().to_be_bytes());
  out
}

/// Builds a colocated auxiliary record key `<table_prefix> || tag` under `(shard, table)`.
#[inline]
pub fn colocated_tag_key(shard: &[u8], table: TableId, tag: u8) -> RelResult<Vec<u8>> {
  let mut out = colocated_table_prefix(shard, table)?;
  out.push(tag);
  Ok(out)
}

/// Builds the colocated table prefix for one fixed 8-byte tenant shard.
#[inline]
#[must_use]
pub fn colocated_tenant_table_prefix(tenant_id: u64, table: TableId) -> Vec<u8> {
  let mut out = colocated_tenant_shard_prefix(tenant_id);
  out.extend_from_slice(&table.get().to_be_bytes());
  out
}

/// Builds a colocated auxiliary tag key for one fixed 8-byte tenant shard.
#[inline]
#[must_use]
pub fn colocated_tenant_tag_key(tenant_id: u64, table: TableId, tag: u8) -> Vec<u8> {
  let mut out = colocated_tenant_table_prefix(tenant_id, table);
  out.push(tag);
  out
}

/// Builds the primary row prefix for one fixed 8-byte tenant shard.
#[inline]
#[must_use]
pub fn colocated_tenant_row_prefix(tenant_id: u64, table: TableId) -> Vec<u8> {
  let mut out = colocated_tenant_table_prefix(tenant_id, table);
  out.push(ROW_TAG);
  out
}

/// Builds the primary row prefix for a non-colocated `table`.
#[inline]
#[must_use]
pub fn non_colocated_row_prefix(table: TableId) -> Vec<u8> {
  let mut out = non_colocated_table_prefix(table);
  out.push(ROW_TAG);
  out
}

/// Builds the prefix matching every primary row of a colocated `(table, shard)`.
pub fn colocated_row_prefix(shard: &[u8], table: TableId) -> RelResult<Vec<u8>> {
  row_prefix(true, shard, table)
}

/// Builds a colocated row prefix, truncating shards longer than 255 bytes to
/// the maximum encodable shard length.
#[must_use]
pub fn colocated_row_prefix_clamped(shard: &[u8], table: TableId) -> Vec<u8> {
  let shard_len = shard.len().min(usize::from(u8::MAX));
  let mut out = Vec::with_capacity(2 + shard_len + 9);
  out.push(COLOCATED_TAG);
  out.push(shard_len as u8);
  out.extend_from_slice(&shard[..shard_len]);
  out.extend_from_slice(&table.get().to_be_bytes());
  out.push(ROW_TAG);
  out
}

/// Computes the half-open row range `[table_prefix || b'r', prefix_upper)` for
/// one fixed 8-byte tenant shard.
#[inline]
#[must_use]
pub fn colocated_tenant_row_range(tenant_id: u64, table: TableId) -> KeyRangePair {
  let start = colocated_tenant_row_prefix(tenant_id, table);
  let mut end = start.clone();
  if let Some(last) = end.last_mut() {
    *last = ROW_TAG + 1;
  }
  (start, end)
}

/// Computes the half-open row range for a non-colocated `table`.
#[inline]
#[must_use]
pub fn non_colocated_row_range(table: TableId) -> KeyRangePair {
  let start = non_colocated_row_prefix(table);
  let mut end = start.clone();
  if let Some(last) = end.last_mut() {
    *last = ROW_TAG + 1;
  }
  (start, end)
}

/// Extracts the big-endian tenant identifier from a fixed 8-byte tenant shard key.
#[inline]
#[must_use]
pub fn colocated_tenant_id_of_key(key: &[u8]) -> Option<u64> {
  if key.first().copied() != Some(COLOCATED_TAG) || key.get(1).copied() != Some(8) {
    return None;
  }
  let raw: [u8; 8] = key.get(2..10)?.try_into().ok()?;
  Some(u64::from_be_bytes(raw))
}

/// Decodes `(tenant_id, table_id, tag)` from a fixed 8-byte tenant colocated key.
#[inline]
#[must_use]
pub fn decode_colocated_tenant_key(key: &[u8]) -> Option<(u64, TableId, u8)> {
  let tenant_id = colocated_tenant_id_of_key(key)?;
  let table_raw: [u8; 8] = key.get(10..18)?.try_into().ok()?;
  let table = TableId::new(u64::from_be_bytes(table_raw));
  let tag = key.get(18).copied()?;
  Some((tenant_id, table, tag))
}

/// Advances a tenant scan cursor past `tenant_id`, or returns `None` at `u64::MAX`.
#[inline]
pub fn next_colocated_tenant_cursor(tenant_id: u64) -> Option<Vec<u8>> {
  let next = tenant_id.checked_add(1)?;
  Some(colocated_tenant_shard_prefix(next))
}

/// Discovers every distinct non-zero colocated tenant shard in `O(T)` scans.
///
/// Each scan fetches one entry and jumps the cursor to the next big-endian
/// tenant identifier, so tenants are visited once regardless of their row count.
pub async fn discover_colocated_tenants<B: KvStore>(kv: &B) -> RelResult<Vec<TenantId>> {
  let (start, end) = colocated_tenant_domain_range();
  let mut cursor = start;
  let mut tenant_li = Vec::new();
  loop {
    let range = KeyRange::forward(cursor.clone(), end.clone(), 1);
    let pair_li = kv.scan(&range, None, None).await?;
    let Some(pair) = pair_li.into_iter().next() else {
      break;
    };
    let Some(raw_tenant) = colocated_tenant_id_of_key(&pair.key) else {
      let mut next = pair.key;
      next.push(0);
      if next.as_slice() >= end.as_slice() {
        break;
      }
      cursor = next;
      continue;
    };
    if let Some(tid) = TenantId::new(raw_tenant) {
      tenant_li.push(tid);
    }
    let Some(next_cursor) = next_colocated_tenant_cursor(raw_tenant) else {
      break;
    };
    if next_cursor.as_slice() >= end.as_slice() {
      break;
    }
    cursor = next_cursor;
  }
  Ok(tenant_li)
}

/// Borrowed `(shard, handle)` pair extracted from a matched primary row key.
pub type RowKeyMatch<'a> = (&'a [u8], &'a [u8]);

/// Matches a primary row key for `table`, returning its `(shard, handle)` slices.
///
/// Reuses [`decode_kv_key`] so callers never duplicate physical layout offsets.
#[inline]
#[must_use]
pub fn match_row_key(key: &[u8], table: TableId) -> Option<RowKeyMatch<'_>> {
  // Parse through the allocation-free core so truncated or corrupt keys never allocate.
  let Ok(Some(decoded)) = parse_kv_key(key) else {
    return None;
  };
  match decoded {
    DecodedKey::Row {
      table: key_table,
      shard,
      handle,
    } if key_table == table => Some((shard, handle)),
    _ => None,
  }
}

/// Appends the shared leading prefix for all rows and indexes of `(table, shard)`.
pub fn table_prefix(colocated: bool, shard: &[u8], table: TableId) -> RelResult<Vec<u8>> {
  if colocated {
    colocated_table_prefix(shard, table)
  } else {
    Ok(non_colocated_table_prefix(table))
  }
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

/// Builds the physical primary row key for one static-table `(table, shard, handle)` location.
#[inline]
pub fn static_row_kv_key(table: TableId, shard: &[u8], handle: &[u8]) -> RelResult<Vec<u8>> {
  row_key(!shard.is_empty(), shard, table, handle).map(KeyBuf::into_vec)
}

/// Builds the colocated auxiliary key for the mail route-cycle fence under
/// `(shard, table)` (`<table_prefix> || b'c'`).
///
/// Mirrors the auxiliary layout that [`decode_kv_key`] treats as non-CDC, so
/// callers never hand-assemble the physical prefix.
pub fn mail_cycle_fence_key(shard: &[u8], table: TableId) -> RelResult<Vec<u8>> {
  let mut out = table_prefix(true, shard, table)?;
  out.push(MAIL_CYCLE_OR_CURSOR_TAG);
  Ok(out)
}

/// Builds the physical primary row key for a typed static table row.
pub fn static_row_key<R: RelRow>(schema: &TableSchema, key: &R::Key) -> RelResult<Vec<u8>> {
  let meta = schema.to_table_meta();
  let shard = key.shard_key();
  let handle = key.to_handle();
  row_key(
    meta.is_colocated(),
    shard.as_slice(),
    meta.table_id,
    handle.as_slice(),
  )
  .map(KeyBuf::into_vec)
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
  parse_kv_key(key).map_err(|err| RelErr::Internal(Box::from(err.message())))
}

/// Allocation-free structural decode failure for one malformed R03 physical key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyLayoutErr {
  MissingShardLen,
  ShardLenOverflow,
  ShardBytesTruncated,
  MissingTableSuffix,
  NonColocatedTruncated,
  MissingTableId,
  TruncatedAfterTableId,
  MissingRecordKind,
  TruncatedAfterKind,
  MissingIndexId,
  MissingUniquenessTag,
  IndexPayloadTruncated,
  UnknownUniquenessTag,
  MissingFtsIndexId,
  FtsPayloadTruncated,
  UnknownRecordKind,
  NonUniqueFixed8MissingHandle,
  NonUniqueMissingTrailer,
  NonUniqueHandleLenTruncated,
  NonUniqueHandleLenOverflow,
  NonUniqueHandleOutOfBounds,
  NonUniqueMissingSeparator,
}

impl KeyLayoutErr {
  /// Static diagnostic message used when wrapping the failure in [`RelErr::Internal`].
  const fn message(self) -> &'static str {
    match self {
      Self::MissingShardLen => "colocated R03 key missing shard length",
      Self::ShardLenOverflow => "colocated R03 key shard length overflow",
      Self::ShardBytesTruncated => "colocated R03 key shard bytes truncated",
      Self::MissingTableSuffix => "colocated R03 key missing table suffix",
      Self::NonColocatedTruncated => "non-colocated R03 key truncated",
      Self::MissingTableId => "R03 key missing 8-byte table id",
      Self::TruncatedAfterTableId => "R03 key truncated after table id",
      Self::MissingRecordKind => "R03 key missing record kind byte",
      Self::TruncatedAfterKind => "R03 key truncated after kind byte",
      Self::MissingIndexId => "R03 index key missing 8-byte index id",
      Self::MissingUniquenessTag => "R03 index key missing uniqueness tag",
      Self::IndexPayloadTruncated => "R03 index key payload truncated",
      Self::UnknownUniquenessTag => "R03 index key has unknown uniqueness tag",
      Self::MissingFtsIndexId => "R03 FTS key missing 8-byte index id",
      Self::FtsPayloadTruncated => "R03 FTS key payload truncated",
      Self::UnknownRecordKind => "R03 key has unknown record kind",
      Self::NonUniqueFixed8MissingHandle => "non-unique fixed8 index key missing 8-byte handle",
      Self::NonUniqueMissingTrailer => "non-unique index key missing handle trailer",
      Self::NonUniqueHandleLenTruncated => "non-unique index key handle length truncated",
      Self::NonUniqueHandleLenOverflow => "non-unique index key handle length overflow",
      Self::NonUniqueHandleOutOfBounds => "non-unique index key handle length out of bounds",
      Self::NonUniqueMissingSeparator => "non-unique index key missing zero separator",
    }
  }
}

/// Allocation-free parser shared by [`decode_kv_key`] and [`match_row_key`].
fn parse_kv_key(key: &[u8]) -> Result<Option<DecodedKey<'_>>, KeyLayoutErr> {
  let Some(&tag) = key.first() else {
    return Ok(None);
  };
  let colocated = tag == COLOCATED_TAG;
  let (shard, rest) = if colocated {
    let &shard_len_raw = key.get(1).ok_or(KeyLayoutErr::MissingShardLen)?;
    let shard_len = usize::from(shard_len_raw);
    let shard_end = 2usize
      .checked_add(shard_len)
      .ok_or(KeyLayoutErr::ShardLenOverflow)?;
    let shard = key
      .get(2..shard_end)
      .ok_or(KeyLayoutErr::ShardBytesTruncated)?;
    let rest = key
      .get(shard_end..)
      .ok_or(KeyLayoutErr::MissingTableSuffix)?;
    (shard, rest)
  } else if tag == TABLE_TAG {
    let rest = key
      .get(1..)
      .filter(|r| !r.is_empty())
      .ok_or(KeyLayoutErr::NonColocatedTruncated)?;
    (&[][..], rest)
  } else {
    return Ok(None);
  };
  let table_raw: [u8; 8] = rest
    .get(..8)
    .and_then(|slice| slice.try_into().ok())
    .ok_or(KeyLayoutErr::MissingTableId)?;
  let table = TableId::new(u64::from_be_bytes(table_raw));
  let after_table = rest.get(8..).ok_or(KeyLayoutErr::TruncatedAfterTableId)?;
  let &kind = after_table.first().ok_or(KeyLayoutErr::MissingRecordKind)?;
  let body = after_table
    .get(1..)
    .ok_or(KeyLayoutErr::TruncatedAfterKind)?;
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
        .ok_or(KeyLayoutErr::MissingIndexId)?;
      let index = IndexId::new(u64::from_be_bytes(idx_raw));
      let &idx_tag = body.get(8).ok_or(KeyLayoutErr::MissingUniquenessTag)?;
      let payload = body.get(9..).ok_or(KeyLayoutErr::IndexPayloadTruncated)?;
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
        Err(KeyLayoutErr::UnknownUniquenessTag)
      }
    }
    FTS_TAG => {
      let idx_raw: [u8; 8] = body
        .get(..8)
        .and_then(|slice| slice.try_into().ok())
        .ok_or(KeyLayoutErr::MissingFtsIndexId)?;
      let index = IndexId::new(u64::from_be_bytes(idx_raw));
      let payload = body.get(8..).ok_or(KeyLayoutErr::FtsPayloadTruncated)?;
      Ok(Some(DecodedKey::Fts {
        table,
        shard,
        index,
        payload,
      }))
    }
    QUOTA_TAG | RECLAIM_TAG | SSI_AUX_TAG => Ok(None),
    MAIL_CYCLE_OR_CURSOR_TAG | MAIL_OPTOUT_TAG | MAIL_OUTBOX_TAG if colocated => Ok(None),
    _ => Err(KeyLayoutErr::UnknownRecordKind),
  }
}

type NonUniqueTail<'a> = (&'a [u8], &'a [u8]);

fn split_fixed8_tail(payload: &[u8]) -> Result<NonUniqueTail<'_>, KeyLayoutErr> {
  let split = payload
    .len()
    .checked_sub(8)
    .ok_or(KeyLayoutErr::NonUniqueFixed8MissingHandle)?;
  Ok((&payload[..split], &payload[split..]))
}

fn split_non_unique_tail(payload: &[u8]) -> Result<NonUniqueTail<'_>, KeyLayoutErr> {
  let len = payload.len();
  if len < 5 {
    return Err(KeyLayoutErr::NonUniqueMissingTrailer);
  }
  let raw_len: [u8; 4] = payload[len - 4..]
    .try_into()
    .map_err(|_| KeyLayoutErr::NonUniqueHandleLenTruncated)?;
  let h_len = usize::try_from(u32::from_be_bytes(raw_len))
    .map_err(|_| KeyLayoutErr::NonUniqueHandleLenOverflow)?;
  let sep = len
    .checked_sub(5)
    .and_then(|n| n.checked_sub(h_len))
    .ok_or(KeyLayoutErr::NonUniqueHandleOutOfBounds)?;
  if payload.get(sep) != Some(&0) {
    return Err(KeyLayoutErr::NonUniqueMissingSeparator);
  }
  Ok((&payload[..sep], &payload[sep + 1..len - 4]))
}
