//! Usage row types and R03 `UsageDeltaRow` / `UsageMetaDeltaRow` codecs.

use anydb_base::{MetaUsageDelta, RawUsageDelta};
use anydb_rel_sys::{UsageDeltaRow, UsageMetaDeltaRow};
use anydb_spi_type::{EngineId, KeyBuf};

use crate::{Error, Result};

/// Milliseconds in one hourly billing bucket.
pub const HOUR_MS: u64 = 3_600_000;
/// Milliseconds in one daily bucket.
pub const DAY_MS: u64 = 86_400_000;
/// Fixed legacy encoded width kept for buffer-sizing helpers.
pub const RAW_VALUE_LEN: usize = 40;
/// Fixed legacy encoded width kept for buffer-sizing helpers.
pub const META_VALUE_LEN: usize = 32;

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

/// Encodes raw read/write/storage counters as 40 fixed little-endian bytes.
#[inline]
#[must_use]
pub fn encode_raw_delta(delta: RawUsageDelta) -> [u8; RAW_VALUE_LEN] {
  let mut out = [0_u8; RAW_VALUE_LEN];
  out[..8].copy_from_slice(&delta.read_row_cnt.to_le_bytes());
  out[8..16].copy_from_slice(&delta.write_row_cnt.to_le_bytes());
  out[16..24].copy_from_slice(&delta.read_byte.to_le_bytes());
  out[24..32].copy_from_slice(&delta.write_byte.to_le_bytes());
  out[32..].copy_from_slice(&delta.storage_byte_delta.to_le_bytes());
  out
}

/// Decodes one 40-byte raw counter value.
#[inline]
pub fn decode_raw_delta(value: &[u8]) -> Result<RawUsageDelta> {
  if value.len() != RAW_VALUE_LEN {
    return Err(Error::CorruptValue);
  }
  let read_row_cnt = u64::from_le_bytes(value[..8].try_into().map_err(|_| Error::CorruptValue)?);
  let write_row_cnt = u64::from_le_bytes(value[8..16].try_into().map_err(|_| Error::CorruptValue)?);
  let read_byte = u64::from_le_bytes(value[16..24].try_into().map_err(|_| Error::CorruptValue)?);
  let write_byte = u64::from_le_bytes(value[24..32].try_into().map_err(|_| Error::CorruptValue)?);
  let storage_byte_delta =
    i64::from_le_bytes(value[32..].try_into().map_err(|_| Error::CorruptValue)?);
  Ok(RawUsageDelta {
    read_row_cnt,
    write_row_cnt,
    read_byte,
    write_byte,
    storage_byte_delta,
  })
}

/// Encodes one metadata delta as 32 fixed little-endian bytes.
#[inline]
#[must_use]
pub fn encode_meta_delta(delta: MetaUsageDelta) -> [u8; META_VALUE_LEN] {
  let mut out = [0_u8; META_VALUE_LEN];
  out[..8].copy_from_slice(&delta.meta_byte_delta.to_le_bytes());
  out[8..16].copy_from_slice(&delta.db_cnt_delta.to_le_bytes());
  out[16..24].copy_from_slice(&delta.table_cnt_delta.to_le_bytes());
  out[24..32].copy_from_slice(&delta.obj_cnt_delta.to_le_bytes());
  out
}

/// Decodes one 32-byte metadata counter value.
#[inline]
pub fn decode_meta_delta(value: &[u8]) -> Result<MetaUsageDelta> {
  if value.len() != META_VALUE_LEN {
    return Err(Error::CorruptValue);
  }
  let meta_byte_delta = i64::from_le_bytes(value[..8].try_into().map_err(|_| Error::CorruptValue)?);
  let db_cnt_delta = i64::from_le_bytes(value[8..16].try_into().map_err(|_| Error::CorruptValue)?);
  let table_cnt_delta =
    i64::from_le_bytes(value[16..24].try_into().map_err(|_| Error::CorruptValue)?);
  let obj_cnt_delta =
    i64::from_le_bytes(value[24..32].try_into().map_err(|_| Error::CorruptValue)?);
  Ok(MetaUsageDelta {
    meta_byte_delta,
    db_cnt_delta,
    table_cnt_delta,
    obj_cnt_delta,
  })
}
