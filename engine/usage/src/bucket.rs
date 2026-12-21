//! Raw usage row types and fixed little-endian value codecs.

use anydb_base::{EngineKind, RawUsageDelta};
use anydb_tuple::KeyBuf;

use crate::{Error, Result};

/// Milliseconds in one hourly billing bucket.
pub const HOUR_MS: u64 = 3_600_000;
/// Milliseconds in one daily bucket.
pub const DAY_MS: u64 = 86_400_000;
/// Fixed encoded width of one raw hourly counter row.
pub const RAW_VALUE_LEN: usize = 24;
/// Fixed encoded width of one storage checkpoint row.
pub const CHECKPOINT_VALUE_LEN: usize = 16;

/// Keyspace a persisted usage row belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum UsageTarget {
  /// Control-plane keyspace retained for TSO helpers, never written by usage.
  Sys,
  /// One engine keyspace owning both raw tables.
  Engine(EngineKind),
}

/// One encoded usage row ready for a keyspace write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageRow {
  /// Keyspace the row is written to.
  pub target: UsageTarget,
  /// Logical key inside that keyspace.
  pub key: KeyBuf,
  /// Fixed-width encoded value.
  pub value: KeyBuf,
}

impl UsageRow {
  /// Builds one row from raw key and value bytes.
  #[must_use]
  pub fn from_parts(target: UsageTarget, key: &[u8], value: &[u8]) -> Self {
    Self {
      target,
      key: KeyBuf::from_vec(key.to_vec()),
      value: KeyBuf::from_vec(value.to_vec()),
    }
  }
}

/// Encodes the three raw counters as 24 fixed little-endian bytes.
#[inline]
#[must_use]
pub fn encode_raw_delta(delta: RawUsageDelta) -> [u8; RAW_VALUE_LEN] {
  let mut out = [0_u8; RAW_VALUE_LEN];
  out[..8].copy_from_slice(&delta.read_row_cnt.to_le_bytes());
  out[8..16].copy_from_slice(&delta.write_row_cnt.to_le_bytes());
  out[16..].copy_from_slice(&delta.storage_byte_delta.to_le_bytes());
  out
}

/// Decodes one 24-byte raw counter value.
///
/// # Errors
///
/// Returns [`Error::CorruptValue`] when the width is not exactly 24 bytes.
#[inline]
pub fn decode_raw_delta(value: &[u8]) -> Result<RawUsageDelta> {
  if value.len() != RAW_VALUE_LEN {
    return Err(Error::CorruptValue);
  }
  let read_row_cnt = u64::from_le_bytes(
    value[..8]
      .try_into()
      .map_err(|_| Error::CorruptValue)?,
  );
  let write_row_cnt = u64::from_le_bytes(
    value[8..16]
      .try_into()
      .map_err(|_| Error::CorruptValue)?,
  );
  let storage_byte_delta = i64::from_le_bytes(
    value[16..]
      .try_into()
      .map_err(|_| Error::CorruptValue)?,
  );
  Ok(RawUsageDelta {
    read_row_cnt,
    write_row_cnt,
    storage_byte_delta,
  })
}
