//! Fixed-width value codec for [`UsageSlice`].
//!
//! The persisted layout mirrors the in-memory `repr(C)` slice, so a bucket
//! value is exactly [`USAGE_VALUE_LEN`] bytes and round-trips every billable
//! counter without a schema, allocation or text conversion.

use core::mem::size_of;

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId, UsageSlice};

use crate::error::{Error, Result};

/// Encoded length of one usage value.
pub const USAGE_VALUE_LEN: usize = size_of::<UsageSlice>();

/// Engine tag reserved for a cross-engine tenant rollup.
const ENGINE_TAG_TENANT: u8 = u8::MAX;

/// Encodes one slice into its fixed big-endian representation.
#[must_use]
pub fn encode_value(slice: &UsageSlice) -> [u8; USAGE_VALUE_LEN] {
  let mut out = [0_u8; USAGE_VALUE_LEN];
  out[0] = slice.engine().map_or(ENGINE_TAG_TENANT, |kind| kind as u8);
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

/// Decodes one engine usage value.
///
/// A cross-engine tenant rollup carries no authoritative engine tag, so it is
/// rejected here; use [`decode_total_value`] for `<prefix>_sys` rows.
///
/// # Errors
///
/// Returns [`Error::CorruptValue`] for a wrong length or an unknown engine tag.
pub fn decode_value(raw: &[u8]) -> Result<UsageSlice> {
  let engine = EngineKind::from_tag(raw.first().copied().ok_or(Error::CorruptValue)?)
    .ok_or(Error::CorruptValue)?;
  decode_common(raw, engine)
}

/// Decodes one cross-engine tenant rollup value.
///
/// # Errors
///
/// Returns [`Error::CorruptValue`] for a wrong length.
pub fn decode_total_value(raw: &[u8]) -> Result<UsageSlice> {
  // The tenant rollup has no engine, so parse the remaining fields through a
  // neutral placeholder and keep the encoded tag untouched only for identity.
  let engine = match raw.first().copied() {
    Some(tag) => EngineKind::from_tag(tag).unwrap_or(EngineKind::Pg),
    None => return Err(Error::CorruptValue),
  };
  decode_common(raw, engine)
}

fn decode_common(raw: &[u8], engine: EngineKind) -> Result<UsageSlice> {
  if raw.len() != USAGE_VALUE_LEN {
    return Err(Error::CorruptValue);
  }
  let mut slice = UsageSlice::new(
    engine,
    u32_at(raw, 4),
    TenantId::new(u64_at(raw, 8)),
    DatabaseId::new(u64_at(raw, 16)),
    RoleId::new(u64_at(raw, 24)),
  );
  slice.sql_cpu_us = u64_at(raw, 32);
  slice.tikv_cpu_us = u64_at(raw, 40);
  slice.read_op_cnt = u64_at(raw, 48);
  slice.write_op_cnt = u64_at(raw, 56);
  slice.processed_byte_cnt = u64_at(raw, 64);
  slice.write_byte_cnt = u64_at(raw, 72);
  slice.net_byte_cnt = u64_at(raw, 80);
  slice.logical_byte_delta = i64_at(raw, 88);
  slice.window_start_ms = u64_at(raw, 96);
  Ok(slice)
}

#[inline]
fn u64_at(raw: &[u8], offset: usize) -> u64 {
  let mut bytes = [0_u8; 8];
  bytes.copy_from_slice(&raw[offset..offset + 8]);
  u64::from_be_bytes(bytes)
}

#[inline]
fn u32_at(raw: &[u8], offset: usize) -> u32 {
  let mut bytes = [0_u8; 4];
  bytes.copy_from_slice(&raw[offset..offset + 4]);
  u32::from_be_bytes(bytes)
}

#[inline]
fn i64_at(raw: &[u8], offset: usize) -> i64 {
  i64::from_be_bytes(u64_at(raw, offset).to_be_bytes())
}
