//! Compact binary codecs shared by schema and document rows.

use core::str;

use crate::error::{Error, Result};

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

/// Appends one `f32` bit pattern.
#[inline]
pub(crate) fn put_f32(out: &mut Vec<u8>, value: f32) {
  put_u32(out, value.to_bits());
}

/// Bounded cursor over an encoded row.
pub(crate) struct Reader<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  /// Wraps one encoded row.
  #[inline]
  pub(crate) const fn new(raw: &'a [u8]) -> Self {
    Self { raw, pos: 0 }
  }

  /// Whether the row was fully consumed.
  #[inline]
  pub(crate) const fn done(&self) -> bool {
    self.pos == self.raw.len()
  }

  /// Reads one byte.
  pub(crate) fn u8(&mut self) -> Result<u8> {
    let value = *self
      .raw
      .get(self.pos)
      .ok_or_else(|| Error::Corrupt(Box::from("truncated byte")))?;
    self.pos += 1;
    Ok(value)
  }

  /// Reads one big-endian `u32`.
  pub(crate) fn u32(&mut self) -> Result<u32> {
    let chunk = self
      .raw
      .get(self.pos..self.pos + 4)
      .ok_or_else(|| Error::Corrupt(Box::from("truncated u32")))?;
    self.pos += 4;
    let mut buf = [0_u8; 4];
    buf.copy_from_slice(chunk);
    Ok(u32::from_be_bytes(buf))
  }

  /// Reads one big-endian `u64`.
  pub(crate) fn u64(&mut self) -> Result<u64> {
    let chunk = self
      .raw
      .get(self.pos..self.pos + 8)
      .ok_or_else(|| Error::Corrupt(Box::from("truncated u64")))?;
    self.pos += 8;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(chunk);
    Ok(u64::from_be_bytes(buf))
  }

  /// Reads one `f32` bit pattern.
  pub(crate) fn f32(&mut self) -> Result<f32> {
    Ok(f32::from_bits(self.u32()?))
  }

  /// Reads one length-prefixed byte string.
  pub(crate) fn raw(&mut self) -> Result<&'a [u8]> {
    let len = usize::try_from(self.u32()?)
      .map_err(|_| Error::Corrupt(Box::from("byte length overflow")))?;
    let value = self
      .raw
      .get(self.pos..self.pos.saturating_add(len))
      .ok_or_else(|| Error::Corrupt(Box::from("truncated bytes")))?;
    self.pos = self.pos.saturating_add(len);
    Ok(value)
  }

  /// Reads exactly `cnt` bytes.
  pub(crate) fn take(&mut self, cnt: usize) -> Result<&'a [u8]> {
    let value = self
      .raw
      .get(self.pos..self.pos.saturating_add(cnt))
      .ok_or_else(|| Error::Corrupt(Box::from("truncated fixed payload")))?;
    self.pos = self.pos.saturating_add(cnt);
    Ok(value)
  }

  /// Reads one length-prefixed UTF-8 string.
  pub(crate) fn str(&mut self) -> Result<Box<str>> {
    let raw = self.raw()?;
    str::from_utf8(raw)
      .map(Box::from)
      .map_err(|_| Error::Corrupt(Box::from("invalid UTF-8 string")))
  }

  /// Reads one length-prefixed key as boxed bytes.
  pub(crate) fn key(&mut self) -> Result<Box<[u8]>> {
    Ok(Box::from(self.raw()?))
  }
}

/// Encodes a normalized finite number with `-0.0` collapsed to `+0.0`.
#[inline]
pub(crate) fn norm_float(value: f64) -> f64 {
  if value == 0.0 { 0.0 } else { value }
}
