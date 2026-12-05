//! Fixed-width value codec for [`UsageSlice`] and [`UsageTotal`].
//!
//! The wire layout is an explicit constant, not `size_of::<UsageSlice>()`, so a
//! future field change cannot silently break decoding of existing bills. Byte
//! zero carries the engine tag (or [`ENGINE_TAG_TENANT`]), byte one the format
//! version, bytes two and three stay reserved zero, and the remaining bytes are
//! fixed big-endian counters.

use core::mem::size_of;

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId, UsageSlice};

use crate::{
  bucket::{UsageCounter, UsageTotal},
  error::{Error, Result},
};

/// Encoded length of one usage value.
pub const USAGE_VALUE_LEN: usize = 104;

const _: () = assert!(size_of::<UsageSlice>() == USAGE_VALUE_LEN);

/// Current value format version.
const VALUE_VERSION: u8 = 1;

/// Engine tag reserved for a cross-engine tenant total.
pub const ENGINE_TAG_TENANT: u8 = u8::MAX;

/// Encodes one engine slice into its fixed big-endian representation.
#[must_use]
pub fn encode_value(slice: &UsageSlice) -> [u8; USAGE_VALUE_LEN] {
  let mut out = [0_u8; USAGE_VALUE_LEN];
  out[0] = slice.engine().map_or(ENGINE_TAG_TENANT, |kind| kind as u8);
  out[1] = VALUE_VERSION;
  out[4..8].copy_from_slice(&slice.node_id.to_be_bytes());
  out[8..16].copy_from_slice(&slice.tenant_id.to_be_bytes());
  out[16..24].copy_from_slice(&slice.db_id.to_be_bytes());
  out[24..32].copy_from_slice(&slice.role_id.to_be_bytes());
  out[32..40].copy_from_slice(&slice.sql_cpu_us.to_be_bytes());
  out[40..48].copy_from_slice(&slice.tikv_cpu_us.to_be_bytes());
  out[48..56].copy_from_slice(&slice.read_op_cnt.to_be_bytes());
  out[56..64].copy_from_slice(&slice.write_op_cnt.to_be_bytes());
  out[64..72].copy_from_slice(&slice.processed_byte_cnt.to_be_bytes());
  out[72..80].copy_from_slice(&slice.write_byte_cnt.to_be_bytes());
  out[80..88].copy_from_slice(&slice.net_byte_cnt.to_be_bytes());
  out[88..96].copy_from_slice(&slice.logical_byte_delta.to_be_bytes());
  out[96..104].copy_from_slice(&slice.window_start_ms.to_be_bytes());
  out
}

/// Encodes one cross-engine tenant total with the reserved tenant tag.
#[must_use]
pub fn encode_total_value(total: &UsageTotal) -> [u8; USAGE_VALUE_LEN] {
  let mut out = [0_u8; USAGE_VALUE_LEN];
  out[0] = ENGINE_TAG_TENANT;
  out[1] = VALUE_VERSION;
  out[4..8].copy_from_slice(&total.node_id.to_be_bytes());
  out[8..16].copy_from_slice(&total.tenant_id.to_be_bytes());
  out[32..40].copy_from_slice(&total.sql_cpu_us.to_be_bytes());
  out[40..48].copy_from_slice(&total.tikv_cpu_us.to_be_bytes());
  out[48..56].copy_from_slice(&total.read_op_cnt.to_be_bytes());
  out[56..64].copy_from_slice(&total.write_op_cnt.to_be_bytes());
  out[64..72].copy_from_slice(&total.processed_byte_cnt.to_be_bytes());
  out[72..80].copy_from_slice(&total.write_byte_cnt.to_be_bytes());
  out[80..88].copy_from_slice(&total.net_byte_cnt.to_be_bytes());
  out[88..96].copy_from_slice(&total.logical_byte_delta.to_be_bytes());
  out[96..104].copy_from_slice(&total.window_start_ms.to_be_bytes());
  out
}

/// Decodes one engine usage value.
///
/// # Errors
///
/// Returns [`Error::CorruptValue`] for a wrong length, an unknown version or an
/// engine tag that names no engine.
pub fn decode_value(raw: &[u8]) -> Result<UsageSlice> {
  let buf = checked_buf(raw)?;
  let engine = EngineKind::from_tag(buf[0]).ok_or(Error::CorruptValue)?;
  let window_start_ms = u64_at(buf, 96);
  let mut slice = UsageSlice::new(
    engine,
    u32_at(buf, 4),
    TenantId::new(u64_at(buf, 8)),
    DatabaseId::new(u64_at(buf, 16)),
    RoleId::new(u64_at(buf, 24)),
  );
  copy_counter(&mut slice, buf);
  slice.window_start_ms = window_start_ms;
  Ok(slice)
}

/// Decodes one cross-engine tenant total value.
///
/// # Errors
///
/// Returns [`Error::CorruptValue`] unless the tag is exactly
/// [`ENGINE_TAG_TENANT`], the version matches and the reserved bytes are zero.
pub fn decode_total_value(raw: &[u8]) -> Result<UsageTotal> {
  let buf = checked_buf(raw)?;
  if buf[0] != ENGINE_TAG_TENANT {
    return Err(Error::CorruptValue);
  }
  let counter = counter_of(buf);
  Ok(UsageTotal::from_counter(
    u64_at(buf, 8),
    u32_at(buf, 4),
    u64_at(buf, 96),
    counter,
  ))
}

/// Validates the fixed header and returns the exact-length array.
fn checked_buf(raw: &[u8]) -> Result<&[u8; USAGE_VALUE_LEN]> {
  let buf: &[u8; USAGE_VALUE_LEN] = raw.try_into().map_err(|_| Error::CorruptValue)?;
  if buf[1] != VALUE_VERSION || buf[2] != 0 || buf[3] != 0 {
    return Err(Error::CorruptValue);
  }
  Ok(buf)
}

/// Copies the eight counters into one slice.
fn copy_counter(slice: &mut UsageSlice, buf: &[u8; USAGE_VALUE_LEN]) {
  slice.sql_cpu_us = u64_at(buf, 32);
  slice.tikv_cpu_us = u64_at(buf, 40);
  slice.read_op_cnt = u64_at(buf, 48);
  slice.write_op_cnt = u64_at(buf, 56);
  slice.processed_byte_cnt = u64_at(buf, 64);
  slice.write_byte_cnt = u64_at(buf, 72);
  slice.net_byte_cnt = u64_at(buf, 80);
  slice.logical_byte_delta = i64_at(buf, 88);
}

/// Reads the eight counters of one value.
fn counter_of(buf: &[u8; USAGE_VALUE_LEN]) -> UsageCounter {
  UsageCounter {
    sql_cpu_us: u64_at(buf, 32),
    tikv_cpu_us: u64_at(buf, 40),
    read_op_cnt: u64_at(buf, 48),
    write_op_cnt: u64_at(buf, 56),
    processed_byte_cnt: u64_at(buf, 64),
    write_byte_cnt: u64_at(buf, 72),
    net_byte_cnt: u64_at(buf, 80),
    logical_byte_delta: i64_at(buf, 88),
  }
}

#[inline]
fn u64_at(buf: &[u8; USAGE_VALUE_LEN], offset: usize) -> u64 {
  let mut raw = [0_u8; 8];
  raw.copy_from_slice(&buf[offset..offset + 8]);
  u64::from_be_bytes(raw)
}

#[inline]
fn u32_at(buf: &[u8; USAGE_VALUE_LEN], offset: usize) -> u32 {
  let mut raw = [0_u8; 4];
  raw.copy_from_slice(&buf[offset..offset + 4]);
  u32::from_be_bytes(raw)
}

#[inline]
fn i64_at(buf: &[u8; USAGE_VALUE_LEN], offset: usize) -> i64 {
  u64_at(buf, offset) as i64
}
