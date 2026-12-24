//! R03 static-table key layout and `KvRelEngine` mounting for usage tables:
//! - `usage_delta` (`6`): `shard_by = tenant_id`, `pk = (tenant_id, subject_kind, subject_id, engine_id, hour_ts)`
//! - `usage_meta_delta` (`23`): `shard_by = tenant_id`, `pk = (tenant_id, resource_id, node_id, boot_epoch, hour_ts)`
//! - `usage_rollup` (`12`): `shard_by = tenant_id`, `pk = (tenant_id, subject_kind, subject_id, engine_id, granularity, period_ts)`
//! - `usage_pub` (`13`): `shard_by = tenant_id`, `pk = (tenant_id, period_ts, engine_id, subject_kind, subject_id)`

use std::borrow::Cow;

use anydb_base::KeyRange;
use anydb_rel_sys::{
  USAGE_DELTA_SCHEMA, USAGE_META_DELTA_SCHEMA, USAGE_PUB_SCHEMA, USAGE_ROLLUP_SCHEMA,
  UsageDeltaRow, UsageDeltaRowKey, UsageMetaDeltaRow, UsageMetaDeltaRowKey, UsagePubRow,
  UsagePubRowKey, UsageRollupRow, UsageRollupRowKey,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, RelKey, RelRow, RowBuilder, SpiRowCodec, TableMeta, TableSchema,
};
use anydb_spi_type::{
  DatabaseId, KeyBuf, OrgId, RowCodec, RowScratch, SchemaId, SchemaVer, TableId,
};
use anydb_store::KvRelEngine;

use crate::{Error, Result};

/// Subject discriminant for per-principal usage rows.
pub const SUBJECT_USER: u8 = anydb_rel_sys::USAGE_SUBJECT_USER;
/// Subject discriminant for per-database / per-resource usage rows.
pub const SUBJECT_DB: u8 = anydb_rel_sys::USAGE_SUBJECT_DB;
/// Subject discriminant for tenant/org-wide usage rows.
pub const SUBJECT_TENANT: u8 = anydb_rel_sys::USAGE_SUBJECT_TENANT;

/// Rollup granularity for lifetime database/space counters (`period_ts = 0`).
pub const GRANULARITY_LIFETIME: u8 = 0;
/// Rollup granularity for monthly summary buckets.
pub const GRANULARITY_MONTH: u8 = 2;

/// Number of calendar months in one year.
const MONTH_PER_YEAR: u32 = 12;
/// Fixed hours in one 24-hour day.
const HOUR_PER_DAY: u64 = 24;
/// Days from 1970-01-01 to 0000-03-01 in Howard Hinnant's civil calendar transform.
const CIVIL_EPOCH_SHIFT: i64 = 719_468;
/// Days in one 400-year Gregorian cycle.
const DAYS_PER_ERA: i64 = 146_097;

/// Converts a static `TableSchema` into a `TableMeta` compatible with `KvRelEngine`.
pub(crate) fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = ColumnMeta::new(col.col_id, Cow::Borrowed(col.name), col.ty);
      meta.not_null = col.not_null;
      meta
    })
    .collect();
  let index_li = schema
    .index_li
    .iter()
    .map(|idx| {
      IndexMeta::new(idx.index_id, idx.name, idx.key_col_li.to_vec()).with_unique(idx.unique)
    })
    .collect();
  TableMeta {
    org_id: OrgId::new(0),
    db_id: DatabaseId::new(0),
    schema_id: SchemaId::new(0),
    table_id: schema.table_id,
    name: schema.name.to_owned(),
    kind: schema.kind,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    colocation_group: None,
    column_li,
    index_li,
    partition: None,
    rls: false,
    force_rls: false,
  }
}

/// Mounts all four R03 usage static tables onto a `KvRelEngine`.
pub(crate) fn mount_usage_rel<S: KvStore + Clone>(store: S) -> KvRelEngine<S> {
  let rel = KvRelEngine::new(store);
  for schema in [
    &USAGE_DELTA_SCHEMA,
    &USAGE_META_DELTA_SCHEMA,
    &USAGE_ROLLUP_SCHEMA,
    &USAGE_PUB_SCHEMA,
  ] {
    rel.register_static_table(schema);
    rel.register_table(schema_to_table_meta(schema));
  }
  rel
}

/// Encodes one R03 row struct into `SROW` bytes.
pub(crate) fn encode_rel_row<R: RelRow>(row: &R) -> Result<KeyBuf> {
  let mut buf = Vec::new();
  let mut builder = RowBuilder::new(&mut buf);
  row.encode(&mut builder).map_err(|_| Error::CorruptValue)?;
  Ok(KeyBuf::from(buf))
}

/// Decodes `SROW` bytes into a typed R03 static-table row struct.
pub(crate) fn decode_rel_row<R: RelRow>(raw: &[u8]) -> Result<R> {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(&[], raw, &[], &mut scratch)
    .map_err(|_| Error::CorruptValue)?;
  R::decode(&decoded).map_err(|_| Error::CorruptValue)
}

fn static_row_key<K: RelKey>(schema: &'static TableSchema, key: &K) -> KeyBuf {
  let shard = key.shard_key();
  let handle = key.to_handle();
  let shard_bytes = shard.as_slice();
  let mut buf = Vec::with_capacity(11 + shard_bytes.len() + handle.as_slice().len());
  if !schema.shard_by.is_empty() {
    let shard_len = shard_bytes.len().min(usize::from(u8::MAX));
    buf.push(b's');
    buf.push(shard_len as u8);
    buf.extend_from_slice(&shard_bytes[..shard_len]);
  } else {
    buf.push(b't');
  }
  buf.extend_from_slice(&schema.table_id.get().to_be_bytes());
  buf.push(b'r');
  buf.extend_from_slice(handle.as_slice());
  KeyBuf::from(buf)
}

/// Builds the R03 `usage_delta` (`6`) KV row key.
#[must_use]
pub fn usage_delta_key(
  tenant_id: u64,
  subject_kind: u8,
  subject_id: u64,
  engine_id: u16,
  hour_ts: u64,
) -> KeyBuf {
  static_row_key(
    &USAGE_DELTA_SCHEMA,
    &UsageDeltaRowKey {
      tenant_id,
      subject_kind,
      subject_id,
      engine_id,
      hour_ts,
    },
  )
}

/// Builds the R03 `usage_meta_delta` (`23`) KV row key.
#[must_use]
pub fn usage_meta_delta_key(
  tenant_id: u64,
  resource_id: u64,
  node_id: u64,
  boot_epoch: u64,
  hour_ts: u64,
) -> KeyBuf {
  static_row_key(
    &USAGE_META_DELTA_SCHEMA,
    &UsageMetaDeltaRowKey {
      tenant_id,
      resource_id,
      node_id,
      boot_epoch,
      hour_ts,
    },
  )
}

/// Builds the R03 `usage_rollup` (`12`) KV row key.
#[must_use]
pub fn usage_rollup_key(
  tenant_id: u64,
  subject_kind: u8,
  subject_id: u64,
  engine_id: u16,
  granularity: u8,
  period_ts: u64,
) -> KeyBuf {
  static_row_key(
    &USAGE_ROLLUP_SCHEMA,
    &UsageRollupRowKey {
      tenant_id,
      subject_kind,
      subject_id,
      engine_id,
      granularity,
      period_ts,
    },
  )
}

/// Builds the R03 `usage_pub` (`13`) KV row key.
#[must_use]
pub fn usage_pub_key(
  tenant_id: u64,
  period_ts: u64,
  engine_id: u16,
  subject_kind: u8,
  subject_id: u64,
) -> KeyBuf {
  static_row_key(
    &USAGE_PUB_SCHEMA,
    &UsagePubRowKey {
      tenant_id,
      period_ts,
      engine_id,
      subject_kind,
      subject_id,
    },
  )
}

/// Parses `(tenant_id, table_id)` from any R02/R03 colocated key (`b's' || u8(8)`).
#[inline]
#[must_use]
pub fn parse_colocated_usage_key(key: &[u8]) -> Option<(u64, TableId, u8)> {
  if key.len() < 19 || key[0] != b's' || key[1] != 8 {
    return None;
  }
  let tenant_id = u64::from_be_bytes(key[2..10].try_into().ok()?);
  let table_id = TableId::new(u64::from_be_bytes(key[10..18].try_into().ok()?));
  Some((tenant_id, table_id, key[18]))
}

pub(crate) type RowKeyParts<'a> = (u64, TableId, &'a [u8]);

/// Extracts `(tenant_id, table_id, handle_bytes)` from a colocated row key (`tag == b'r'`).
#[inline]
pub(crate) fn split_row_key(key: &[u8]) -> Option<RowKeyParts<'_>> {
  let (tenant_id, table_id, tag) = parse_colocated_usage_key(key)?;
  if tag != b'r' {
    return None;
  }
  Some((tenant_id, table_id, &key[19..]))
}

/// Decodes a `UsageDeltaRow` (`6`) from KV row bytes.
pub fn decode_usage_delta_row(raw: &[u8]) -> Result<UsageDeltaRow> {
  decode_rel_row(raw)
}

/// Decodes a `UsageMetaDeltaRow` (`23`) from KV row bytes.
pub fn decode_usage_meta_delta_row(raw: &[u8]) -> Result<UsageMetaDeltaRow> {
  decode_rel_row(raw)
}

/// Decodes a `UsageRollupRow` (`12`) from KV row bytes.
pub fn decode_usage_rollup_row(raw: &[u8]) -> Result<UsageRollupRow> {
  decode_rel_row(raw)
}

/// Decodes a `UsagePubRow` (`13`) from KV row bytes.
pub fn decode_usage_pub_row(raw: &[u8]) -> Result<UsagePubRow> {
  decode_rel_row(raw)
}

/// Encodes a `UsageDeltaRow` (`6`) into KV row bytes.
pub fn encode_usage_delta_row(row: &UsageDeltaRow) -> Result<KeyBuf> {
  encode_rel_row(row)
}

/// Encodes a `UsageMetaDeltaRow` (`23`) into KV row bytes.
pub fn encode_usage_meta_delta_row(row: &UsageMetaDeltaRow) -> Result<KeyBuf> {
  encode_rel_row(row)
}

/// Encodes a `UsageRollupRow` (`12`) into KV row bytes.
pub fn encode_usage_rollup_row(row: &UsageRollupRow) -> Result<KeyBuf> {
  encode_rel_row(row)
}

/// Encodes a `UsagePubRow` (`13`) into KV row bytes.
pub fn encode_usage_pub_row(row: &UsagePubRow) -> Result<KeyBuf> {
  encode_rel_row(row)
}

/// Half-open colocated scan range covering every shard of all usage tables (`b's'..b't'`).
#[inline]
#[must_use]
pub fn all_colocated_range() -> KeyRange {
  KeyRange::new(b"s", b"t")
}

/// Half-open scan range covering all rows of `table` inside `tenant_id`'s shard.
#[inline]
#[must_use]
pub fn tenant_table_range(tenant_id: u64, schema: &'static TableSchema) -> KeyRange {
  let mut start = Vec::with_capacity(19);
  if !schema.shard_by.is_empty() {
    start.push(b's');
    start.push(8);
    start.extend_from_slice(&tenant_id.to_be_bytes());
  } else {
    start.push(b't');
  }
  start.extend_from_slice(&schema.table_id.get().to_be_bytes());
  start.push(b'r');
  let mut end = start.clone();
  if let Some(last) = end.last_mut() {
    *last = b's';
  }
  KeyRange::new(start, end)
}

/// UTC calendar month (`YYYY * 12 + (month - 1)`) owning `hour`.
#[inline]
#[must_use]
pub const fn month_of_hour(hour: u64) -> u32 {
  let days = (hour / HOUR_PER_DAY) as i64 + CIVIL_EPOCH_SHIFT;
  let era = days.div_euclid(DAYS_PER_ERA);
  let day_of_era = days.rem_euclid(DAYS_PER_ERA);
  let year_of_era =
    (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
  let year_base = year_of_era + era * 400;
  let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
  let month_prime = (5 * day_of_year + 2) / 153;
  let month = month_prime + if month_prime < 10 { 3 } else { -9 };
  let year = year_base + if month <= 2 { 1 } else { 0 };
  if year <= 0 {
    return 0;
  }
  let year_u32 = year as u32;
  let month_u32 = month as u32;
  year_u32.saturating_mul(MONTH_PER_YEAR) + month_u32.saturating_sub(1)
}

/// Next calendar month identifier (`YYYY * 12 + (month - 1)`).
#[inline]
#[must_use]
pub const fn next_month(month_id: u32) -> u32 {
  month_id.saturating_add(1)
}

/// Previous calendar month identifier (`YYYY * 12 + (month - 1)`).
#[inline]
#[must_use]
pub const fn prev_month(month_id: u32) -> u32 {
  month_id.saturating_sub(1)
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
  let shifted_year = year - if month <= 2 { 1 } else { 0 };
  let era = shifted_year.div_euclid(400);
  let year_of_era = shifted_year.rem_euclid(400);
  let month_index = month + if month > 2 { -3 } else { 9 };
  let day_of_year = (153 * month_index + 2) / 5 + day - 1;
  let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
  era * DAYS_PER_ERA + day_of_era - CIVIL_EPOCH_SHIFT
}

/// First UTC hour (`>= 0`) inside `month_id`.
#[inline]
#[must_use]
pub fn month_start_hour(month_id: u32) -> u64 {
  let year = i64::from(month_id / MONTH_PER_YEAR);
  let month = i64::from(month_id % MONTH_PER_YEAR) + 1;
  let days = days_from_civil(year, month, 1);
  if days <= 0 {
    0
  } else {
    (days as u64).saturating_mul(HOUR_PER_DAY)
  }
}

/// Exclusive end UTC hour of `month_id`.
#[inline]
#[must_use]
pub fn month_end_hour(month_id: u32) -> u64 {
  month_start_hour(next_month(month_id))
}
