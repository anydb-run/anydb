//! Time-first key layout of the usage ledger and summary tables.
//!
//! - `SYS_USAGE_RAW_HOURLY`: `hour || org || db || user || node || epoch`.
//! - `SYS_USAGE_META_LEDGER`: `hour || org || db || node || epoch`.
//! - `SYS_USAGE_DB_SUMMARY`: `org || db`.
//! - `SYS_USAGE_USER_SUMMARY`: `org || user || month`.
//! - `SYS_USAGE_ORG_SUMMARY`: `org || month`.
//!
//! Every identifier is big-endian so range scans remain ordered. Placing
//! `hour` first lets folding sweep `[0, sealed_hour)` without touching hot
//! rows and lets both ledgers fold in time order.

use anydb_base::{KeyBound, KeyRange};
use anydb_catalog::{ZONE_USAGE_BEGIN, ZONE_USAGE_END, table_id_of};
use anydb_tuple::{ID_LEN, KeyBuf, PREFIX_LEN, RECORD_PREFIX_SEP, push_record_prefix};

/// Raw per-hour read/write/storage counters for one database and user.
pub const SYS_USAGE_RAW_HOURLY: i64 = 198;
/// Folded database level materialized summary.
pub const SYS_USAGE_DB_SUMMARY: i64 = 201;
/// Independent low-frequency metadata ledger.
pub const SYS_USAGE_META_LEDGER: i64 = 202;
/// Materialized per-user space and monthly traffic summary.
pub const SYS_USAGE_USER_SUMMARY: i64 = 203;
/// Materialized per-organization space and monthly traffic summary.
pub const SYS_USAGE_ORG_SUMMARY: i64 = 204;
/// Exclusive end of every reserved usage system table id.
pub const SYS_USAGE_TABLE_END: i64 = SYS_USAGE_ORG_SUMMARY + 1;

const _: () =
  assert!(SYS_USAGE_RAW_HOURLY >= ZONE_USAGE_BEGIN && SYS_USAGE_RAW_HOURLY < ZONE_USAGE_END);
const _: () =
  assert!(SYS_USAGE_DB_SUMMARY >= ZONE_USAGE_BEGIN && SYS_USAGE_DB_SUMMARY < ZONE_USAGE_END);
const _: () =
  assert!(SYS_USAGE_META_LEDGER >= ZONE_USAGE_BEGIN && SYS_USAGE_META_LEDGER < ZONE_USAGE_END);
const _: () =
  assert!(SYS_USAGE_USER_SUMMARY >= ZONE_USAGE_BEGIN && SYS_USAGE_USER_SUMMARY < ZONE_USAGE_END);
const _: () =
  assert!(SYS_USAGE_ORG_SUMMARY >= ZONE_USAGE_BEGIN && SYS_USAGE_ORG_SUMMARY < ZONE_USAGE_END);
const _: () = assert!(SYS_USAGE_TABLE_END <= ZONE_USAGE_END);

/// Raw hourly key tail: hour, org, db, user, node and boot epoch.
const RAW_TAIL_LEN: usize = 6 * ID_LEN;
/// Metadata ledger key tail: hour, org, db, node and boot epoch.
const META_TAIL_LEN: usize = 5 * ID_LEN;
/// Database summary key tail: org and db.
const DB_SUMMARY_TAIL_LEN: usize = 2 * ID_LEN;
/// User summary key tail: org, user and month.
const USER_SUMMARY_TAIL_LEN: usize = 2 * ID_LEN + 4;
/// Organization summary key tail: org and month.
const ORG_SUMMARY_TAIL_LEN: usize = ID_LEN + 4;
/// Exact length of one raw hourly key.
pub const RAW_KEY_LEN: usize = PREFIX_LEN + RAW_TAIL_LEN;
/// Exact length of one metadata ledger key.
pub const META_LEDGER_KEY_LEN: usize = PREFIX_LEN + META_TAIL_LEN;
/// Exact length of one database summary key.
pub const DB_SUMMARY_KEY_LEN: usize = PREFIX_LEN + DB_SUMMARY_TAIL_LEN;
/// Exact length of one user summary key.
pub const USER_SUMMARY_KEY_LEN: usize = PREFIX_LEN + USER_SUMMARY_TAIL_LEN;
/// Exact length of one organization summary key.
pub const ORG_SUMMARY_KEY_LEN: usize = PREFIX_LEN + ORG_SUMMARY_TAIL_LEN;

/// Decoded identity of one raw hourly row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RawUsageKey {
  /// UTC hour bucket (`timestamp_ms / HOUR_MS`).
  pub hour: u64,
  /// Organization identifier.
  pub org_id: u64,
  /// Database identifier.
  pub db_id: u64,
  /// Session user identifier, or zero for background work.
  pub user_id: u64,
  /// Cluster node identifier.
  pub node_id: u64,
  /// Node boot epoch isolating process incarnations.
  pub boot_epoch: u64,
}

/// Decoded identity of one metadata ledger row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MetaUsageKey {
  /// UTC hour bucket (`timestamp_ms / HOUR_MS`).
  pub hour: u64,
  /// Organization identifier.
  pub org_id: u64,
  /// Database identifier, or zero for organization-level metadata.
  pub db_id: u64,
  /// Cluster node identifier.
  pub node_id: u64,
  /// Node boot epoch isolating process incarnations.
  pub boot_epoch: u64,
}

/// Builds one record prefix with exact tail capacity.
pub(crate) fn prefix_with(table_id: i64, tail_len: usize) -> KeyBuf {
  let mut out = KeyBuf::with_capacity(PREFIX_LEN + tail_len);
  push_record_prefix(&mut out, table_id);
  out
}

/// Key of one node-exclusive raw hourly row.
#[must_use]
pub fn raw_hourly_key(key: &RawUsageKey) -> KeyBuf {
  let mut out = prefix_with(SYS_USAGE_RAW_HOURLY, RAW_TAIL_LEN);
  out.extend_from_slice(&key.hour.to_be_bytes());
  out.extend_from_slice(&key.org_id.to_be_bytes());
  out.extend_from_slice(&key.db_id.to_be_bytes());
  out.extend_from_slice(&key.user_id.to_be_bytes());
  out.extend_from_slice(&key.node_id.to_be_bytes());
  out.extend_from_slice(&key.boot_epoch.to_be_bytes());
  out
}

fn be_u64(bytes: &[u8], offset: usize) -> Option<u64> {
  let raw: [u8; 8] = bytes.get(offset..offset + 8)?.try_into().ok()?;
  Some(u64::from_be_bytes(raw))
}

fn be_u32(bytes: &[u8], offset: usize) -> Option<u32> {
  let raw: [u8; 4] = bytes.get(offset..offset + 4)?.try_into().ok()?;
  Some(u32::from_be_bytes(raw))
}

/// Decodes one raw hourly row key.
#[must_use]
pub fn decode_raw_hourly_key(key: &[u8]) -> Option<RawUsageKey> {
  if key.len() != RAW_KEY_LEN || record_table_id(key)? != SYS_USAGE_RAW_HOURLY {
    return None;
  }
  Some(RawUsageKey {
    hour: be_u64(key, PREFIX_LEN)?,
    org_id: be_u64(key, PREFIX_LEN + ID_LEN)?,
    db_id: be_u64(key, PREFIX_LEN + 2 * ID_LEN)?,
    user_id: be_u64(key, PREFIX_LEN + 3 * ID_LEN)?,
    node_id: be_u64(key, PREFIX_LEN + 4 * ID_LEN)?,
    boot_epoch: be_u64(key, PREFIX_LEN + 5 * ID_LEN)?,
  })
}

/// Decodes the hour of one raw hourly row key.
#[must_use]
pub fn decode_raw_hour(key: &[u8]) -> Option<u64> {
  decode_raw_hourly_key(key).map(|key| key.hour)
}

/// Half-open range of raw hourly rows whose hour is in `[begin_hour, end_hour)`.
#[must_use]
pub fn raw_hour_range(begin_hour: u64, end_hour: u64) -> KeyRange {
  hour_range(SYS_USAGE_RAW_HOURLY, begin_hour, end_hour)
}

/// Half-open range of every expired raw hourly row with `hour < end_hour`.
#[must_use]
pub fn raw_retention_range(end_hour: u64) -> KeyRange {
  raw_hour_range(0, end_hour)
}

/// Key of one node-exclusive metadata ledger row.
#[must_use]
pub fn meta_ledger_key(key: &MetaUsageKey) -> KeyBuf {
  let mut out = prefix_with(SYS_USAGE_META_LEDGER, META_TAIL_LEN);
  out.extend_from_slice(&key.hour.to_be_bytes());
  out.extend_from_slice(&key.org_id.to_be_bytes());
  out.extend_from_slice(&key.db_id.to_be_bytes());
  out.extend_from_slice(&key.node_id.to_be_bytes());
  out.extend_from_slice(&key.boot_epoch.to_be_bytes());
  out
}

/// Alias of [`meta_ledger_key`] for callers naming the ledger by hour.
#[must_use]
pub fn meta_hourly_key(key: &MetaUsageKey) -> KeyBuf {
  meta_ledger_key(key)
}

/// Decodes one metadata ledger row key.
#[must_use]
pub fn decode_meta_ledger_key(key: &[u8]) -> Option<MetaUsageKey> {
  if key.len() != META_LEDGER_KEY_LEN || record_table_id(key)? != SYS_USAGE_META_LEDGER {
    return None;
  }
  Some(MetaUsageKey {
    hour: be_u64(key, PREFIX_LEN)?,
    org_id: be_u64(key, PREFIX_LEN + ID_LEN)?,
    db_id: be_u64(key, PREFIX_LEN + 2 * ID_LEN)?,
    node_id: be_u64(key, PREFIX_LEN + 3 * ID_LEN)?,
    boot_epoch: be_u64(key, PREFIX_LEN + 4 * ID_LEN)?,
  })
}

/// Alias of [`decode_meta_ledger_key`].
#[must_use]
pub fn decode_meta_hourly_key(key: &[u8]) -> Option<MetaUsageKey> {
  decode_meta_ledger_key(key)
}

/// Decodes the hour of one metadata ledger row key.
#[must_use]
pub fn decode_meta_hour(key: &[u8]) -> Option<u64> {
  decode_meta_ledger_key(key).map(|key| key.hour)
}

/// Half-open range of metadata ledger rows whose hour is in `[begin_hour, end_hour)`.
#[must_use]
pub fn meta_hour_range(begin_hour: u64, end_hour: u64) -> KeyRange {
  hour_range(SYS_USAGE_META_LEDGER, begin_hour, end_hour)
}

/// Half-open range of metadata ledger rows with `hour < end_hour`.
#[must_use]
pub fn meta_retention_range(end_hour: u64) -> KeyRange {
  meta_hour_range(0, end_hour)
}

fn hour_range(table_id: i64, begin_hour: u64, end_hour: u64) -> KeyRange {
  let prefix = prefix_with(table_id, 0);
  let mut begin = prefix.clone();
  begin.extend_from_slice(&begin_hour.to_be_bytes());
  let mut end = prefix;
  end.extend_from_slice(&end_hour.to_be_bytes());
  KeyRange::with_bound(
    KeyBound::Included(begin.to_vec()),
    KeyBound::Excluded(end.to_vec()),
  )
}

/// Key of one database materialized summary.
#[must_use]
pub fn db_summary_key(org_id: u64, db_id: u64) -> KeyBuf {
  let mut out = prefix_with(SYS_USAGE_DB_SUMMARY, DB_SUMMARY_TAIL_LEN);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&db_id.to_be_bytes());
  out
}

/// Decodes one database summary key.
#[must_use]
pub fn decode_db_summary_key(key: &[u8]) -> Option<(u64, u64)> {
  if key.len() != DB_SUMMARY_KEY_LEN || record_table_id(key)? != SYS_USAGE_DB_SUMMARY {
    return None;
  }
  Some((be_u64(key, PREFIX_LEN)?, be_u64(key, PREFIX_LEN + ID_LEN)?))
}

/// Key of one user space or monthly summary.
#[must_use]
pub fn user_summary_key(org_id: u64, user_id: u64, month: u32) -> KeyBuf {
  let mut out = prefix_with(SYS_USAGE_USER_SUMMARY, USER_SUMMARY_TAIL_LEN);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&user_id.to_be_bytes());
  out.extend_from_slice(&month.to_be_bytes());
  out
}

/// Decodes one user summary key.
#[must_use]
pub fn decode_user_summary_key(key: &[u8]) -> Option<(u64, u64, u32)> {
  if key.len() != USER_SUMMARY_KEY_LEN || record_table_id(key)? != SYS_USAGE_USER_SUMMARY {
    return None;
  }
  Some((
    be_u64(key, PREFIX_LEN)?,
    be_u64(key, PREFIX_LEN + ID_LEN)?,
    be_u32(key, PREFIX_LEN + 2 * ID_LEN)?,
  ))
}

/// Key of one organization space or monthly summary.
#[must_use]
pub fn org_summary_key(org_id: u64, month: u32) -> KeyBuf {
  let mut out = prefix_with(SYS_USAGE_ORG_SUMMARY, ORG_SUMMARY_TAIL_LEN);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&month.to_be_bytes());
  out
}

/// Decodes one organization summary key.
#[must_use]
pub fn decode_org_summary_key(key: &[u8]) -> Option<(u64, u32)> {
  if key.len() != ORG_SUMMARY_KEY_LEN || record_table_id(key)? != SYS_USAGE_ORG_SUMMARY {
    return None;
  }
  Some((be_u64(key, PREFIX_LEN)?, be_u32(key, PREFIX_LEN + ID_LEN)?))
}

/// Whole-table range used by retention sweeps or diagnostics.
#[must_use]
pub fn table_range(table_id: i64) -> KeyRange {
  anydb_catalog::table_range(table_id)
}

/// Converts one UTC hour bucket to its `YYYYMM` calendar month.
#[must_use]
pub const fn month_of_hour(hour: u64) -> u32 {
  let days = (hour / 24) as i64;
  let (year, month) = civil_from_days(days);
  (year as u32) * 100 + month as u32
}

/// First UTC hour bucket of a `YYYYMM` month.
#[must_use]
pub const fn month_start_hour(month: u32) -> u64 {
  let year = (month / 100) as i64;
  let month_of_year = (month % 100) as i64;
  let days = days_from_civil(year, month_of_year, 1);
  if days <= 0 { 0 } else { (days as u64) * 24 }
}

/// Exclusive UTC hour bucket ending a `YYYYMM` month.
#[must_use]
pub const fn month_end_hour(month: u32) -> u64 {
  month_start_hour(next_month(month))
}

/// Calendar month following one `YYYYMM` month.
#[must_use]
pub const fn next_month(month: u32) -> u32 {
  let year = month / 100;
  let month_of_year = month % 100;
  if month_of_year == 12 {
    (year + 1) * 100 + 1
  } else {
    month + 1
  }
}

/// Calendar month preceding one `YYYYMM` month.
#[must_use]
pub const fn prev_month(month: u32) -> u32 {
  let year = month / 100;
  let month_of_year = month % 100;
  if month_of_year <= 1 {
    year.saturating_sub(1) * 100 + 12
  } else {
    month - 1
  }
}

const fn civil_from_days(days: i64) -> (i64, i64) {
  let z = days + 719_468;
  let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
  let doe = z - era * 146_097;
  let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
  let year = yoe + era * 400;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  let mp = (5 * doy + 2) / 153;
  let day = doy - (153 * mp + 2) / 5 + 1;
  let month = if mp < 10 { mp + 3 } else { mp - 9 };
  let _ = day;
  (year + if month <= 2 { 1 } else { 0 }, month)
}

const fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
  let y = if month <= 2 { year - 1 } else { year };
  let era = if y >= 0 { y } else { y - 399 } / 400;
  let yoe = y - era * 400;
  let mp = if month > 2 { month - 3 } else { month + 9 };
  let doy = (153 * mp + 2) / 5 + day - 1;
  let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  era * 146_097 + doe - 719_468
}

/// Physical table id encoded at the start of `key`, with the `_r` separator.
pub(crate) fn record_table_id(key: &[u8]) -> Option<i64> {
  if key.get(1 + ID_LEN..PREFIX_LEN)? != RECORD_PREFIX_SEP {
    return None;
  }
  table_id_of(key)
}
