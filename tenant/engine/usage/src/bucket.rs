//! Usage row types and R03 `UsageDeltaRow` / `UsageMetaDeltaRow` codecs.

use anydb_base::{MetaUsageDelta, RawUsageDelta};
use anydb_rel_sys::{UsageDeltaRow, UsageMetaDeltaRow};
use anydb_spi_type::{EngineId, KeyBuf};

/// Milliseconds in one hourly billing bucket.
pub const HOUR_MS: u64 = 3_600_000;
/// Milliseconds in one daily bucket.
pub const DAY_MS: u64 = 86_400_000;
/// Default post-hour grace window (10 minutes) before an hour settles.
pub const SETTLE_GRACE_MS: u64 = 10 * 60_000;

/// Exclusive UTC hour safe for billing settlement given a physical clock and grace.
#[inline]
#[must_use]
pub const fn settleable_hour_from_ms(physical_now_ms: u64, grace_ms: u64) -> u64 {
  physical_now_ms.saturating_sub(grace_ms) / HOUR_MS
}

/// Keyspace a persisted usage row belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum UsageTarget {
  /// Control-plane keyspace retained for TSO helpers, never written by usage.
  Sys,
  /// One engine keyspace owning R03 usage tables.
  Engine(EngineId),
}

/// One encoded usage row ready for a keyspace write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageRow {
  /// Keyspace the row is written to.
  pub target: UsageTarget,
  /// Logical R03 colocated key inside that keyspace.
  pub key: KeyBuf,
  /// `SROW`-encoded row payload.
  pub value: KeyBuf,
}

impl UsageRow {
  /// Builds one row from raw key and value bytes.
  #[must_use]
  pub fn from_parts(target: UsageTarget, key: &[u8], value: &[u8]) -> Self {
    Self {
      target,
      key: KeyBuf::from(key.to_vec()),
      value: KeyBuf::from(value.to_vec()),
    }
  }
}

/// Encodes `RawUsageDelta` into its canonical R03 `UsageDeltaRow` fields.
#[inline]
#[must_use]
pub fn delta_to_usage_row(
  tenant_id: u64,
  subject_kind: u8,
  subject_id: u64,
  engine_id: EngineId,
  hour_ts: u64,
  delta: RawUsageDelta,
) -> UsageDeltaRow {
  UsageDeltaRow {
    tenant_id,
    subject_kind,
    subject_id,
    engine_id: engine_id.get(),
    hour_ts,
    obj_cnt: i64::try_from(delta.write_row_cnt).unwrap_or(i64::MAX),
    byte_cnt: delta.storage_byte_delta,
    req_cnt: delta.read_row_cnt.saturating_add(delta.write_row_cnt),
    in_byte: delta.read_byte,
    out_byte: delta.write_byte,
    sealed: false,
    lua_cpu_ns: delta.lua_cpu_ns,
    writer_epoch: 0,
  }
}

/// Recovers `RawUsageDelta` from an R03 `UsageDeltaRow`.
#[inline]
#[must_use]
pub fn raw_delta_from_row(row: &UsageDeltaRow) -> RawUsageDelta {
  let write_row_cnt = u64::try_from(row.obj_cnt.max(0)).unwrap_or(0);
  let read_row_cnt = row.req_cnt.saturating_sub(write_row_cnt);
  RawUsageDelta {
    read_row_cnt,
    write_row_cnt,
    read_byte: row.in_byte,
    write_byte: row.out_byte,
    lua_cpu_ns: row.lua_cpu_ns,
    storage_byte_delta: row.byte_cnt,
  }
}

/// Encodes `MetaUsageDelta` into its canonical R03 `UsageMetaDeltaRow` fields.
#[inline]
#[must_use]
pub fn meta_delta_to_row(
  tenant_id: u64,
  resource_id: u64,
  node_id: u64,
  boot_epoch: u64,
  hour_ts: u64,
  delta: MetaUsageDelta,
) -> UsageMetaDeltaRow {
  UsageMetaDeltaRow {
    tenant_id,
    resource_id,
    node_id,
    boot_epoch,
    hour_ts,
    byte_cnt: delta.meta_byte_delta,
    obj_cnt: delta.obj_cnt_delta,
    sealed: false,
  }
}

/// Recovers `MetaUsageDelta` from an R03 `UsageMetaDeltaRow`.
#[inline]
#[must_use]
pub fn meta_delta_from_row(row: &UsageMetaDeltaRow) -> MetaUsageDelta {
  MetaUsageDelta {
    meta_byte_delta: row.byte_cnt,
    db_cnt_delta: 0,
    table_cnt_delta: 0,
    obj_cnt_delta: row.obj_cnt,
  }
}
