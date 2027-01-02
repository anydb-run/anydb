//! R03 static-table key layout and `KvRelEngine` mounting for usage tables:
//! - `usage_delta` (`6`): `shard_by = tenant_id`, `pk = (tenant_id, subject_kind, subject_id, engine_id, writer_epoch, hour_ts)`
//! - `usage_meta_delta` (`23`): `shard_by = tenant_id`, `pk = (tenant_id, resource_id, node_id, boot_epoch, hour_ts)`
//! - `usage_rollup` (`12`): `shard_by = tenant_id`, `pk = (tenant_id, subject_kind, subject_id, engine_id, granularity, period_ts)`
//! - `usage_pub` (`13`): `shard_by = tenant_id`, `pk = (tenant_id, period_ts, engine_id, subject_kind, subject_id)`

use anydb_base::KeyRange;
use anydb_rel_sys::{
  TenantRow, TenantRowKey, UsageDeltaRow, UsageDeltaRowKey, UsageMetaDeltaRow,
  UsageMetaDeltaRowKey, UsagePubRow, UsagePubRowKey, UsageRollupRow, UsageRollupRowKey,
};
use anydb_spi_rel::{
  RelKey, RelRow, RowBuilder, RowKeyAad, SpiRowCodec, TableSchema, colocated_tenant_row_prefix,
  colocated_tenant_row_range, decode_colocated_tenant_key, non_colocated_row_range,
  rel_colocated_domain_range, static_row_aad_key,
};
use anydb_spi_type::{KeyBuf, KeyspaceId, RowScratch, TableId};
use jiff::{Timestamp, civil::date, tz::TimeZone};

use crate::{Error, Result};

/// Subject discriminant for per-principal usage rows.
pub const SUBJECT_USER: u8 = anydb_rel_sys::USAGE_SUBJECT_USER;
/// Subject discriminant for per-database / per-resource usage rows.
pub const SUBJECT_DB: u8 = anydb_rel_sys::USAGE_SUBJECT_DB;
/// Subject discriminant for tenant/org-wide usage rows.
pub const SUBJECT_TENANT: u8 = anydb_rel_sys::USAGE_SUBJECT_TENANT;

/// Closed discriminant for usage subjects across delta, rollup, and publication rows.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UsageSubjectKind {
  /// Per-principal / user subject.
  User = SUBJECT_USER,
  /// Per-database / resource subject.
  Db = SUBJECT_DB,
  /// Tenant / organization subject.
  Tenant = SUBJECT_TENANT,
}

impl UsageSubjectKind {
  /// Converts a persisted `u8` subject discriminant into [`UsageSubjectKind`].
  #[must_use]
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      SUBJECT_USER => Some(Self::User),
      SUBJECT_DB => Some(Self::Db),
      SUBJECT_TENANT => Some(Self::Tenant),
      _ => None,
    }
  }
}

/// Rollup granularity for lifetime database/space counters (`period_ts = 0`).
pub const GRANULARITY_LIFETIME: u8 = 0;
/// Rollup granularity for monthly summary buckets.
pub const GRANULARITY_MONTH: u8 = 2;
/// Secondary granularity slot storing monthly write counters alongside [`GRANULARITY_MONTH`].
pub const GRANULARITY_MONTH_WRITE: u8 = 3;
/// Secondary granularity slot storing metadata bytes & table count alongside lifetime rollups.
pub const GRANULARITY_META_EXTRA: u8 = 4;

/// Closed discriminant for `usage_rollup.granularity` values.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UsageRollupGranularity {
  /// Lifetime database, user, or organization space counters (`period_ts = 0`).
  Lifetime = GRANULARITY_LIFETIME,
  /// Monthly read/traffic and byte-hour counters.
  Month = GRANULARITY_MONTH,
  /// Monthly write-row and settlement-watermark counters.
  MonthWrite = GRANULARITY_MONTH_WRITE,
  /// Lifetime metadata bytes, table count, and incarnation counters (`period_ts = 0`).
  MetaExtra = GRANULARITY_META_EXTRA,
  /// Bottommost compaction reconciliation watermark (`period_ts = 0`).
  ReconcileWatermark = 5,
}

impl UsageRollupGranularity {
  /// Converts a persisted `u8` granularity discriminant into [`UsageRollupGranularity`].
  #[must_use]
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      GRANULARITY_LIFETIME => Some(Self::Lifetime),
      GRANULARITY_MONTH => Some(Self::Month),
      GRANULARITY_MONTH_WRITE => Some(Self::MonthWrite),
      GRANULARITY_META_EXTRA => Some(Self::MetaExtra),
      5 => Some(Self::ReconcileWatermark),
      _ => None,
    }
  }

  /// Returns the persisted `u8` discriminant for this granularity.
  #[must_use]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }
}

/// Number of calendar months in one year.
const MONTH_PER_YEAR: u32 = 12;
/// Fixed hours in one 24-hour day.
const HOUR_PER_DAY: u64 = 24;
/// Fixed seconds in one hour.
const SEC_PER_HOUR: i64 = 3_600;
/// Years in one Gregorian calendar cycle.
const GREGORIAN_CYCLE_YEAR: i64 = 400;
/// Hours in one 400-year Gregorian calendar cycle (`146_097 * 24`).
const GREGORIAN_CYCLE_HOUR: u64 = 146_097 * HOUR_PER_DAY;
/// Months in one 400-year Gregorian calendar cycle.
const GREGORIAN_CYCLE_MONTH: u32 = 400 * MONTH_PER_YEAR;
/// Anchor year inside `jiff::civil::Date` bounds for 400-year folding.
const CYCLE_ANCHOR_YEAR: i64 = 2_000;

/// Encodes one R03 row struct into `SROW` bytes bound to its physical location AAD.
pub(crate) fn encode_rel_row<R: RelRow>(row: &R) -> Result<KeyBuf> {
  let key = row.key();
  let shard = key.shard_key();
  let handle = key.to_handle();
  let kv_key = static_row_aad_key(R::TABLE, shard.as_slice(), handle.as_slice())
    .map_err(|_| Error::CorruptValue)?;
  let mut buf = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  let mut builder = RowBuilder::new_with_aad(&mut buf, aad);
  row.encode(&mut builder).map_err(|_| Error::CorruptValue)?;
  Ok(KeyBuf::from(buf))
}

/// Decodes `SROW` bytes bound to physical key `kv_key` into a typed R03 static-table row struct.
pub(crate) fn decode_rel_row<R: RelRow>(kv_key: &[u8], raw: &[u8]) -> Result<R> {
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], &mut scratch, aad)
    .map_err(|_| Error::CorruptValue)?;
  R::decode(&decoded).map_err(|_| Error::CorruptValue)
}

fn static_tenant_row_key<K: RelKey>(table: TableId, tenant_id: u64, key: &K) -> KeyBuf {
  let handle = key.to_handle();
  let mut buf = colocated_tenant_row_prefix(tenant_id, table);
  buf.extend_from_slice(handle.as_slice());
  KeyBuf::from(buf)
}

/// Builds the R03 `tenant` (`1`) KV row key for one tenant identifier.
pub(crate) fn tenant_row_key(tenant_id: u64) -> KeyBuf {
  static_tenant_row_key(TenantRow::TABLE, tenant_id, &TenantRowKey { tenant_id })
}

/// Decodes a `TenantRow` from KV row bytes bound to `kv_key`.
pub(crate) fn decode_tenant_row(kv_key: &[u8], raw: &[u8]) -> Result<TenantRow> {
  decode_rel_row(kv_key, raw)
}

/// Encodes a `TenantRow` into KV row bytes.
pub(crate) fn encode_tenant_row(row: &TenantRow) -> Result<KeyBuf> {
  encode_rel_row(row)
}

/// Returns unique non-zero ancestors of `org_id` in `raw_path` order.
pub(crate) fn normalize_ancestor_targets(org_id: u64, raw_path: &[u64]) -> Vec<u64> {
  let mut out = Vec::new();
  for &tenant_id in raw_path {
    if tenant_id == 0 || tenant_id == org_id || out.contains(&tenant_id) {
      continue;
    }
    out.push(tenant_id);
  }
  out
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
  usage_writer_key(tenant_id, subject_kind, subject_id, engine_id, hour_ts, 0)
}

pub(crate) fn usage_writer_key(
  tenant_id: u64,
  subject_kind: u8,
  subject_id: u64,
  engine_id: u16,
  hour_ts: u64,
  writer_epoch: u64,
) -> KeyBuf {
  static_tenant_row_key(
    UsageDeltaRow::TABLE,
    tenant_id,
    &UsageDeltaRowKey {
      writer_epoch,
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
  static_tenant_row_key(
    UsageMetaDeltaRow::TABLE,
    tenant_id,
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
  static_tenant_row_key(
    UsageRollupRow::TABLE,
    tenant_id,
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
  static_tenant_row_key(
    UsagePubRow::TABLE,
    tenant_id,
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
  decode_colocated_tenant_key(key)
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

/// Decodes a `UsageDeltaRow` (`6`) from KV row bytes bound to `kv_key`.
pub fn decode_usage_delta_row(kv_key: &[u8], raw: &[u8]) -> Result<UsageDeltaRow> {
  let row: UsageDeltaRow = decode_rel_row(kv_key, raw)?;
  UsageSubjectKind::from_u8(row.subject_kind).ok_or(Error::CorruptValue)?;
  Ok(row)
}

/// Decodes a `UsageMetaDeltaRow` (`23`) from KV row bytes bound to `kv_key`.
pub fn decode_usage_meta_delta_row(kv_key: &[u8], raw: &[u8]) -> Result<UsageMetaDeltaRow> {
  decode_rel_row(kv_key, raw)
}

/// Decodes a `UsageRollupRow` (`12`) from KV row bytes bound to `kv_key`.
pub fn decode_usage_rollup_row(kv_key: &[u8], raw: &[u8]) -> Result<UsageRollupRow> {
  let row: UsageRollupRow = decode_rel_row(kv_key, raw)?;
  UsageSubjectKind::from_u8(row.subject_kind).ok_or(Error::CorruptValue)?;
  UsageRollupGranularity::from_u8(row.granularity).ok_or(Error::CorruptValue)?;
  Ok(row)
}

/// Decodes a `UsagePubRow` (`13`) from KV row bytes bound to `kv_key`.
pub fn decode_usage_pub_row(kv_key: &[u8], raw: &[u8]) -> Result<UsagePubRow> {
  let row: UsagePubRow = decode_rel_row(kv_key, raw)?;
  UsageSubjectKind::from_u8(row.subject_kind).ok_or(Error::CorruptValue)?;
  Ok(row)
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

/// Half-open colocated scan range (`b's'..b't'`) spanning the entire colocated
/// domain across all tenants and all colocated tables (including non-usage tables).
#[inline]
#[must_use]
pub fn all_colocated_range() -> KeyRange {
  let (start, end) = rel_colocated_domain_range();
  KeyRange::new(start, end)
}

/// Half-open scan range covering all rows of `table` inside `tenant_id`'s shard.
#[inline]
#[must_use]
pub fn tenant_table_range(tenant_id: u64, schema: &'static TableSchema) -> KeyRange {
  let (start, end) = if schema.shard_by.is_empty() {
    non_colocated_row_range(schema.table_id)
  } else {
    colocated_tenant_row_range(tenant_id, schema.table_id)
  };
  KeyRange::new(start, end)
}

fn month_of_in_range_hour(hour: u64) -> Option<u32> {
  let secs = i64::try_from(hour).ok()?.checked_mul(SEC_PER_HOUR)?;
  let ts = Timestamp::from_second(secs).ok()?;
  let d = ts.to_zoned_datetime(TimeZone::UTC).date();
  let year = u32::try_from(d.year()).ok()?;
  let month = u32::try_from(d.month()).ok()?;
  Some(year.saturating_mul(MONTH_PER_YEAR) + month.saturating_sub(1))
}

fn utc_month_start_hour(year: i16, month: i8) -> Option<i64> {
  let dt = date(year, month, 1).at(0, 0, 0, 0);
  let zoned = TimeZone::UTC
    .to_ambiguous_zoned_datetime(dt)
    .unambiguous()
    .ok()?;
  Some(zoned.timestamp().as_second().div_euclid(SEC_PER_HOUR))
}

/// UTC calendar month (`YYYY * 12 + (month - 1)`) owning `hour`.
#[inline]
#[must_use]
pub fn month_of_hour(hour: u64) -> u32 {
  if let Some(month_id) = month_of_in_range_hour(hour) {
    return month_id;
  }
  let cycles = hour / GREGORIAN_CYCLE_HOUR;
  let rem = hour % GREGORIAN_CYCLE_HOUR;
  let base = month_of_in_range_hour(rem).unwrap_or(0);
  u32::try_from(cycles)
    .unwrap_or(u32::MAX)
    .saturating_mul(GREGORIAN_CYCLE_MONTH)
    .saturating_add(base)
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

/// First UTC hour (`>= 0`) inside `month_id`.
#[inline]
#[must_use]
pub fn month_start_hour(month_id: u32) -> u64 {
  let year = i64::from(month_id / MONTH_PER_YEAR);
  let month = i8::try_from((month_id % MONTH_PER_YEAR) + 1).unwrap_or(1);
  if year < 1970 {
    return 0;
  }
  if let Ok(year_i16) = i16::try_from(year)
    && year_i16 <= 9_999
  {
    let hour = utc_month_start_hour(year_i16, month).unwrap_or(0);
    return u64::try_from(hour.max(0)).unwrap_or(0);
  }
  let shift = (year - CYCLE_ANCHOR_YEAR).div_euclid(GREGORIAN_CYCLE_YEAR);
  let folded = CYCLE_ANCHOR_YEAR + (year - CYCLE_ANCHOR_YEAR).rem_euclid(GREGORIAN_CYCLE_YEAR);
  let base = i16::try_from(folded)
    .ok()
    .and_then(|y| utc_month_start_hour(y, month))
    .unwrap_or(0);
  let base_u64 = u64::try_from(base.max(0)).unwrap_or(0);
  u64::try_from(shift.max(0))
    .unwrap_or(0)
    .saturating_mul(GREGORIAN_CYCLE_HOUR)
    .saturating_add(base_u64)
}

/// Exclusive end UTC hour of `month_id`.
#[inline]
#[must_use]
pub fn month_end_hour(month_id: u32) -> u64 {
  month_start_hour(next_month(month_id))
}
