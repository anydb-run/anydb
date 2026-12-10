//! Compact binary codecs shared by schema and document rows.
//!
//! Reading reuses [`anydb_base::WireReader`] so every length-prefixed or
//! truncated field has exactly one bounds-checked implementation. Only the
//! fixed-width writers live here, because the persisted search rows use a
//! big-endian layout independent of the tuple codec.

use anydb_base::WireReader;
pub(crate) use anydb_base::WireReader as Reader;

use crate::error::Result;

/// Page size shared by chunked batch gets and prefix scans.
pub(crate) const SCAN_BATCH: usize = 1_024;

/// Appends one length-prefixed byte string.
#[inline]
pub(crate) fn put_raw(out: &mut Vec<u8>, value: &[u8]) {
  put_u32(out, u32::try_from(value.len()).unwrap_or(u32::MAX));
  out.extend_from_slice(value);
}

/// Appends one length-prefixed UTF-8 string.
#[inline]
pub(crate) fn put_str(out: &mut Vec<u8>, value: &str) {
  put_raw(out, value.as_bytes());
}

/// Appends one big-endian `u32`.
#[inline]
pub(crate) fn put_u32(out: &mut Vec<u8>, value: u32) {
  out.extend_from_slice(&value.to_be_bytes());
}

/// Appends one big-endian `u64`.
#[inline]
pub(crate) fn put_u64(out: &mut Vec<u8>, value: u64) {
  out.extend_from_slice(&value.to_be_bytes());
}

/// Appends one little-endian `f32` bit pattern.
#[inline]
pub(crate) fn put_f32(out: &mut Vec<u8>, value: f32) {
  out.extend_from_slice(&value.to_bits().to_le_bytes());
}

/// Reads one length-prefixed UTF-8 string.
#[inline]
pub(crate) fn read_str(reader: &mut WireReader<'_>) -> Result<Box<str>> {
  Ok(Box::from(reader.str_ref()?))
}

/// Reads one length-prefixed key as boxed bytes.
#[inline]
pub(crate) fn read_key(reader: &mut WireReader<'_>) -> Result<Box<[u8]>> {
  Ok(Box::from(reader.raw()?))
}

/// Encodes a normalized finite number with `-0.0` collapsed to `+0.0`.
#[inline]
pub(crate) fn norm_float(value: f64) -> f64 {
  if value == 0.0 { 0.0 } else { value }
}
