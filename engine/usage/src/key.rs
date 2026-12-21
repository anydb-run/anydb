//! Time-first key layout of the two raw usage tables.
//!
//! - `SYS_USAGE_RAW_HOURLY`: `t || encode_i64(table) || _r || hour || org || db || node || epoch`.
//! - `SYS_USAGE_STORAGE_CHECKPOINT`: `t || encode_i64(table) || _r || org || db`.
//!
//! Every identifier is big-endian so range scans remain ordered. Placing
//! `hour` first lets retention sweep the expired prefix `[0, cutoff_hour)` and
//! stop without ever reading unexpired hot rows.

use anydb_base::{KeyBound, KeyRange};
use anydb_catalog::{ZONE_USAGE_BEGIN, ZONE_USAGE_END, table_id_of};
use anydb_tuple::{ID_LEN, KeyBuf, PREFIX_LEN, RECORD_PREFIX_SEP, push_record_prefix};

/// Raw per-hour read/write/storage counters for one database.
pub const SYS_USAGE_RAW_HOURLY: i64 = 196;
/// Folded storage baseline kept per database.
pub const SYS_USAGE_STORAGE_CHECKPOINT: i64 = 201;
/// Exclusive end of every reserved usage system table id.
pub const SYS_USAGE_TABLE_END: i64 = SYS_USAGE_STORAGE_CHECKPOINT + 1;

const _: () = assert!(SYS_USAGE_RAW_HOURLY >= ZONE_USAGE_BEGIN && SYS_USAGE_RAW_HOURLY < ZONE_USAGE_END);
const _: () =
  assert!(SYS_USAGE_STORAGE_CHECKPOINT >= ZONE_USAGE_BEGIN && SYS_USAGE_STORAGE_CHECKPOINT < ZONE_USAGE_END);
const _: () = assert!(SYS_USAGE_TABLE_END <= ZONE_USAGE_END);

/// Raw hourly key tail: hour, org, db, node and boot epoch.
const RAW_TAIL_LEN: usize = 5 * ID_LEN;
/// Checkpoint key tail: org and db.
const CHECKPOINT_TAIL_LEN: usize = 2 * ID_LEN;
/// Exact length of one raw hourly key.
pub const RAW_KEY_LEN: usize = PREFIX_LEN + RAW_TAIL_LEN;
/// Exact length of one storage checkpoint key.
pub const CHECKPOINT_KEY_LEN: usize = PREFIX_LEN + CHECKPOINT_TAIL_LEN;

/// Decoded identity of one raw hourly row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RawUsageKey {
  /// UTC hour bucket (`timestamp_ms / HOUR_MS`).
  pub hour: u64,
  /// Organization identifier.
  pub org_id: u64,
  /// Database identifier.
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
  out.extend_from_slice(&key.node_id.to_be_bytes());
  out.extend_from_slice(&key.boot_epoch.to_be_bytes());
  out
}

fn be_u64(bytes: &[u8], offset: usize) -> Option<u64> {
  let raw: [u8; 8] = bytes.get(offset..offset + 8)?.try_into().ok()?;
  Some(u64::from_be_bytes(raw))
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
    node_id: be_u64(key, PREFIX_LEN + 3 * ID_LEN)?,
    boot_epoch: be_u64(key, PREFIX_LEN + 4 * ID_LEN)?,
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
  let prefix = prefix_with(SYS_USAGE_RAW_HOURLY, 0);
  let mut begin = prefix.clone();
  begin.extend_from_slice(&begin_hour.to_be_bytes());
  let mut end = prefix;
  end.extend_from_slice(&end_hour.to_be_bytes());
  KeyRange::with_bound(
    KeyBound::Included(begin.to_vec()),
    KeyBound::Excluded(end.to_vec()),
  )
}

/// Half-open range of every expired raw hourly row with `hour < end_hour`.
#[must_use]
pub fn raw_retention_range(end_hour: u64) -> KeyRange {
  raw_hour_range(0, end_hour)
}

/// Key of one database storage checkpoint.
#[must_use]
pub fn checkpoint_key(org_id: u64, db_id: u64) -> KeyBuf {
  let mut out = prefix_with(SYS_USAGE_STORAGE_CHECKPOINT, CHECKPOINT_TAIL_LEN);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&db_id.to_be_bytes());
  out
}

/// Decodes one database storage checkpoint key.
#[must_use]
pub fn decode_checkpoint_key(key: &[u8]) -> Option<(u64, u64)> {
  if key.len() != CHECKPOINT_KEY_LEN
    || record_table_id(key)? != SYS_USAGE_STORAGE_CHECKPOINT
  {
    return None;
  }
  Some((
    be_u64(key, PREFIX_LEN)?,
    be_u64(key, PREFIX_LEN + ID_LEN)?,
  ))
}

/// Whole-table range used by retention sweeps or diagnostics.
#[must_use]
pub fn table_range(table_id: i64) -> KeyRange {
  anydb_catalog::table_range(table_id)
}

/// Physical table id encoded at the start of `key`, with the `_r` separator.
pub(crate) fn record_table_id(key: &[u8]) -> Option<i64> {
  if key.get(1 + ID_LEN..PREFIX_LEN)? != RECORD_PREFIX_SEP {
    return None;
  }
  table_id_of(key)
}
