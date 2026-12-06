//! Fixed-width value codec for [`UsageSlice`] and [`UsageTotal`].
//!
//! The wire layout is an explicit constant, not `size_of::<UsageSlice>()`, so a
//! future field change cannot silently break decoding of existing bills. Byte
//! zero carries the engine tag (or [`ENGINE_TAG_TENANT`]), byte one the format
//! version, bytes two and three stay reserved zero, and the remaining bytes are
//! fixed big-endian counters.

use core::{mem::size_of, ops::Range};

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId, UsageSlice};

use crate::{
  bucket::{UsageCounter, UsageTotal},
  error::{Error, Result},
};

/// Encoded length of one usage value.
pub const USAGE_VALUE_LEN: usize = 112;

const _: () = assert!(size_of::<UsageSlice>() == USAGE_VALUE_LEN);

/// Current value format version.
const VALUE_VERSION: u8 = 1;
/// Header bytes two through eight stay reserved zero.
const HEADER_RESERVED: Range<usize> = 2..8;
/// Cross-engine tenant total bytes 24 through 40 stay reserved zero.
const TENANT_RESERVED: Range<usize> = 24..40;

/// Engine tag reserved for a cross-engine tenant total.
pub const ENGINE_TAG_TENANT: u8 = u8::MAX;

/// Encodes one engine slice into its fixed big-endian representation.
///
/// # Errors
///
/// Returns [`Error::CorruptValue`] when the slice names no protocol engine,
/// instead of silently writing a tenant tag for an engine row.
pub fn encode_value(slice: &UsageSlice) -> Result<[u8; USAGE_VALUE_LEN]> {
  let engine = slice.engine().ok_or(Error::CorruptValue)?;
  let mut out = [0_u8; USAGE_VALUE_LEN];
  out[0] = engine as u8;
  out[1] = VALUE_VERSION;
  out[8..16].copy_from_slice(&slice.node_id.to_be_bytes());
  out[16..24].copy_from_slice(&slice.tenant_id.to_be_bytes());
  out[24..32].copy_from_slice(&slice.db_id.to_be_bytes());
  out[32..40].copy_from_slice(&slice.role_id.to_be_bytes());
  out[40..48].copy_from_slice(&slice.sql_cpu_us.to_be_bytes());
  out[48..56].copy_from_slice(&slice.tikv_cpu_us.to_be_bytes());
  out[56..64].copy_from_slice(&slice.read_op_cnt.to_be_bytes());
  out[64..72].copy_from_slice(&slice.write_op_cnt.to_be_bytes());
  out[72..80].copy_from_slice(&slice.processed_byte_cnt.to_be_bytes());
  out[80..88].copy_from_slice(&slice.write_byte_cnt.to_be_bytes());
  out[88..96].copy_from_slice(&slice.net_byte_cnt.to_be_bytes());
  out[96..104].copy_from_slice(&slice.logical_byte_delta.to_be_bytes());
  out[104..112].copy_from_slice(&slice.window_start_ms.to_be_bytes());
  Ok(out)
}

/// Encodes one cross-engine tenant total with the reserved tenant tag.
#[must_use]
pub fn encode_total_value(total: &UsageTotal) -> [u8; USAGE_VALUE_LEN] {
  let mut out = [0_u8; USAGE_VALUE_LEN];
  out[0] = ENGINE_TAG_TENANT;
  out[1] = VALUE_VERSION;
  out[8..16].copy_from_slice(&total.node_id.to_be_bytes());
  out[16..24].copy_from_slice(&total.tenant_id.to_be_bytes());
  out[40..48].copy_from_slice(&total.sql_cpu_us.to_be_bytes());
  out[48..56].copy_from_slice(&total.tikv_cpu_us.to_be_bytes());
  out[56..64].copy_from_slice(&total.read_op_cnt.to_be_bytes());
  out[64..72].copy_from_slice(&total.write_op_cnt.to_be_bytes());
  out[72..80].copy_from_slice(&total.processed_byte_cnt.to_be_bytes());
  out[80..88].copy_from_slice(&total.write_byte_cnt.to_be_bytes());
  out[88..96].copy_from_slice(&total.net_byte_cnt.to_be_bytes());
  out[96..104].copy_from_slice(&total.logical_byte_delta.to_be_bytes());
  out[104..112].copy_from_slice(&total.window_start_ms.to_be_bytes());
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
  let window_start_ms = u64_at(buf, 104);
  let mut slice = UsageSlice::new(
    engine,
    u64_at(buf, 8),
    TenantId::new(u64_at(buf, 16)),
    DatabaseId::new(u64_at(buf, 24)),
    RoleId::new(u64_at(buf, 32)),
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
/// [`ENGINE_TAG_TENANT`], the version matches, the header reserved bytes and
/// the tenant identity bytes `24..40` are zero.
pub fn decode_total_value(raw: &[u8]) -> Result<UsageTotal> {
  let buf = checked_buf(raw)?;
  if buf[0] != ENGINE_TAG_TENANT || buf[TENANT_RESERVED].iter().any(|&byte| byte != 0) {
    return Err(Error::CorruptValue);
  }
  let counter = counter_of(buf);
  Ok(UsageTotal::from_counter(
    u64_at(buf, 16),
    u64_at(buf, 8),
    u64_at(buf, 104),
    counter,
  ))
}

/// Validates the fixed header and returns the exact-length array.
fn checked_buf(raw: &[u8]) -> Result<&[u8; USAGE_VALUE_LEN]> {
  let buf: &[u8; USAGE_VALUE_LEN] = raw.try_into().map_err(|_| Error::CorruptValue)?;
  if buf[1] != VALUE_VERSION || buf[HEADER_RESERVED].iter().any(|&byte| byte != 0) {
    return Err(Error::CorruptValue);
  }
  Ok(buf)
}

/// Copies the eight counters into one slice.
fn copy_counter(slice: &mut UsageSlice, buf: &[u8; USAGE_VALUE_LEN]) {
  slice.sql_cpu_us = u64_at(buf, 40);
  slice.tikv_cpu_us = u64_at(buf, 48);
  slice.read_op_cnt = u64_at(buf, 56);
  slice.write_op_cnt = u64_at(buf, 64);
  slice.processed_byte_cnt = u64_at(buf, 72);
  slice.write_byte_cnt = u64_at(buf, 80);
  slice.net_byte_cnt = u64_at(buf, 88);
  slice.logical_byte_delta = i64_at(buf, 96);
}

/// Reads the eight counters of one value.
fn counter_of(buf: &[u8; USAGE_VALUE_LEN]) -> UsageCounter {
  UsageCounter {
    sql_cpu_us: u64_at(buf, 40),
    tikv_cpu_us: u64_at(buf, 48),
    read_op_cnt: u64_at(buf, 56),
    write_op_cnt: u64_at(buf, 64),
    processed_byte_cnt: u64_at(buf, 72),
    write_byte_cnt: u64_at(buf, 80),
    net_byte_cnt: u64_at(buf, 88),
    logical_byte_delta: i64_at(buf, 96),
  }
}

#[inline]
fn u64_at(buf: &[u8; USAGE_VALUE_LEN], offset: usize) -> u64 {
  let mut raw = [0_u8; 8];
  raw.copy_from_slice(&buf[offset..offset + 8]);
  u64::from_be_bytes(raw)
}

#[inline]
fn i64_at(buf: &[u8; USAGE_VALUE_LEN], offset: usize) -> i64 {
  u64_at(buf, offset) as i64
}
