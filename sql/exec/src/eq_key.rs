//! Shared length-prefixed canonical equality key writer.
//!
//! Grouping, distinct, sort-dedup and correlation keys share one segment
//! format: `[u32 len LE][exact payload][u8 is_null]`. Payload bytes stream
//! directly into the destination buffer and the length prefix is backpatched
//! in place, eliminating scratch buffers and secondary copies.

use anydb_base::{Datum, OwnedDatum};
use smallvec::SmallVec;

use crate::{
  error::{Error, Result},
  runtime_filter::{ByteSink, exact_encode_datum_to},
};

/// Growable byte buffer supporting in-place segment length backpatching.
pub(crate) trait EqKeyBuf: ByteSink {
  fn clear_key(&mut self);
  fn key_len(&self) -> usize;
  fn truncate_key(&mut self, len: usize);
  fn write_len_at(&mut self, pos: usize, len: u32);
}

impl EqKeyBuf for Vec<u8> {
  #[inline]
  fn clear_key(&mut self) {
    self.clear();
  }

  #[inline]
  fn key_len(&self) -> usize {
    self.len()
  }

  #[inline]
  fn truncate_key(&mut self, len: usize) {
    self.truncate(len);
  }

  #[inline]
  fn write_len_at(&mut self, pos: usize, len: u32) {
    if let Some(dst) = self.get_mut(pos..pos + 4) {
      dst.copy_from_slice(&len.to_le_bytes());
    }
  }
}

impl EqKeyBuf for SmallVec<[u8; 32]> {
  #[inline]
  fn clear_key(&mut self) {
    self.clear();
  }

  #[inline]
  fn key_len(&self) -> usize {
    self.len()
  }

  #[inline]
  fn truncate_key(&mut self, len: usize) {
    self.truncate(len);
  }

  #[inline]
  fn write_len_at(&mut self, pos: usize, len: u32) {
    if let Some(dst) = self.get_mut(pos..pos + 4) {
      dst.copy_from_slice(&len.to_le_bytes());
    }
  }
}

impl EqKeyBuf for SmallVec<[u8; 64]> {
  #[inline]
  fn clear_key(&mut self) {
    self.clear();
  }

  #[inline]
  fn key_len(&self) -> usize {
    self.len()
  }

  #[inline]
  fn truncate_key(&mut self, len: usize) {
    self.truncate(len);
  }

  #[inline]
  fn write_len_at(&mut self, pos: usize, len: u32) {
    if let Some(dst) = self.get_mut(pos..pos + 4) {
      dst.copy_from_slice(&len.to_le_bytes());
    }
  }
}

/// Appends one `[u32 len LE][exact payload][u8 is_null]` segment directly
/// into `out`, failing explicitly if the payload length cannot fit in `u32`
/// or a non-null datum cannot be canonically encoded.
#[inline]
pub(crate) fn append_eq_key_datum(value: Datum<'_>, out: &mut impl EqKeyBuf) -> Result<()> {
  if value.is_null() {
    out.push_slice(&0_u32.to_le_bytes());
    out.push_byte(1);
    return Ok(());
  }
  let len_pos = out.key_len();
  out.push_slice(&0_u32.to_le_bytes());
  let payload_start = out.key_len();
  if exact_encode_datum_to(value, out).is_none() {
    out.truncate_key(len_pos);
    return Err(Error::Invalid("equality key datum encoding failed"));
  }
  let raw_len = out.key_len().saturating_sub(payload_start);
  let Ok(len) = u32::try_from(raw_len) else {
    out.truncate_key(len_pos);
    return Err(Error::Invalid("equality key segment exceeds u32 length"));
  };
  out.write_len_at(len_pos, len);
  out.push_byte(0);
  Ok(())
}

/// Appends one owned datum segment directly into `out`.
#[inline]
pub(crate) fn append_eq_key_owned(value: &OwnedDatum, out: &mut impl EqKeyBuf) -> Result<()> {
  append_eq_key_datum(value.as_datum(), out)
}

/// Appends selected columns from borrowed lanes into `out` without clearing it.
///
/// Out-of-bounds column slots return [`Error::RowWidth`] instead of encoding
/// as SQL `NULL`.
pub(crate) fn append_eq_key_col_li(
  col_li: &[Datum<'_>],
  key_col_li: &[usize],
  out: &mut impl EqKeyBuf,
) -> Result<()> {
  for &col in key_col_li {
    let value = col_li.get(col).copied().ok_or(Error::RowWidth)?;
    append_eq_key_datum(value, out)?;
  }
  Ok(())
}

/// Encodes selected columns from borrowed lanes into `out` (cleared first).
///
/// Out-of-bounds column slots return [`Error::RowWidth`] instead of encoding
/// as SQL `NULL`.
pub(crate) fn encode_eq_key_col_li(
  col_li: &[Datum<'_>],
  key_col_li: &[usize],
  out: &mut impl EqKeyBuf,
) -> Result<()> {
  out.clear_key();
  append_eq_key_col_li(col_li, key_col_li, out)
}

/// Encodes selected columns from an owned row into `out` (cleared first).
///
/// Out-of-bounds column slots return [`Error::RowWidth`] instead of encoding
/// as SQL `NULL`.
pub(crate) fn encode_eq_key_row(
  row: &[OwnedDatum],
  key_col_li: &[usize],
  out: &mut impl EqKeyBuf,
) -> Result<()> {
  out.clear_key();
  for &col in key_col_li {
    let value = row.get(col).ok_or(Error::RowWidth)?;
    append_eq_key_datum(value.as_datum(), out)?;
  }
  Ok(())
}
