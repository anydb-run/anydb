//! Generic versioned codec for compact idle-session overlays.
//!
//! A protocol session serializes its cold fields with [`OverlayWriter`] and
//! restores them with [`OverlayReader`]. Lengths are big-endian `u64`, so the
//! same payload decodes on 32-bit and 64-bit targets, and the reader never
//! allocates: it borrows slices straight out of the parked payload.

use core::str;

use anydb_engine_spi::DehydratedOverlay;

use crate::error::{Error, Result};

/// Builder for one compact session overlay.
#[derive(Default)]
pub struct OverlayWriter {
  /// Encoded bytes accumulated so far.
  payload: Vec<u8>,
}

impl OverlayWriter {
  /// Creates an empty writer.
  #[inline]
  #[must_use]
  pub const fn new() -> Self {
    Self {
      payload: Vec::new(),
    }
  }

  /// Creates an empty writer with space for `cap` bytes.
  #[inline]
  #[must_use]
  pub fn with_capacity(cap: usize) -> Self {
    Self {
      payload: Vec::with_capacity(cap),
    }
  }

  /// Appends one byte.
  #[inline]
  pub fn u8(mut self, val: u8) -> Self {
    self.payload.push(val);
    self
  }

  /// Appends one big-endian 16-bit value.
  #[inline]
  pub fn u16(mut self, val: u16) -> Self {
    self.payload.extend_from_slice(&val.to_be_bytes());
    self
  }

  /// Appends one big-endian 32-bit value.
  #[inline]
  pub fn u32(mut self, val: u32) -> Self {
    self.payload.extend_from_slice(&val.to_be_bytes());
    self
  }

  /// Appends one big-endian 64-bit value.
  #[inline]
  pub fn u64(mut self, val: u64) -> Self {
    self.payload.extend_from_slice(&val.to_be_bytes());
    self
  }

  /// Appends a length-prefixed byte slice.
  #[inline]
  pub fn slice(mut self, val: &[u8]) -> Self {
    self
      .payload
      .extend_from_slice(&(val.len() as u64).to_be_bytes());
    self.payload.extend_from_slice(val);
    self
  }

  /// Appends a length-prefixed UTF-8 string.
  #[inline]
  pub fn str(self, val: &str) -> Self {
    self.slice(val.as_bytes())
  }

  /// Encoded byte count so far.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.payload.len()
  }

  /// Whether nothing has been encoded yet.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.payload.is_empty()
  }

  /// Freezes the payload into an overlay owned by the idle pool.
  #[must_use]
  pub fn finish(self, epoch: u64) -> DehydratedOverlay {
    DehydratedOverlay {
      epoch,
      payload: self.payload.into_boxed_slice(),
    }
  }
}

/// Borrowing decoder for one compact session overlay.
pub struct OverlayReader<'a> {
  /// Payload being decoded.
  payload: &'a [u8],
  /// First unread byte.
  pos: usize,
}

impl<'a> OverlayReader<'a> {
  /// Borrows one overlay payload.
  #[inline]
  #[must_use]
  pub const fn new(payload: &'a [u8]) -> Self {
    Self { payload, pos: 0 }
  }

  /// Unread byte count.
  #[inline]
  #[must_use]
  pub fn remaining(&self) -> usize {
    self.payload.len() - self.pos
  }

  /// Whether every byte was consumed.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.remaining() == 0
  }

  /// Reads one byte.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the payload is truncated.
  pub fn u8(&mut self) -> Result<u8> {
    Ok(self.take(1)?[0])
  }

  /// Reads one big-endian 16-bit value.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the payload is truncated.
  pub fn u16(&mut self) -> Result<u16> {
    let raw = self.take(2)?;
    Ok(u16::from_be_bytes([raw[0], raw[1]]))
  }

  /// Reads one big-endian 32-bit value.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the payload is truncated.
  pub fn u32(&mut self) -> Result<u32> {
    let raw = self.take(4)?;
    Ok(u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]))
  }

  /// Reads one big-endian 64-bit value.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the payload is truncated.
  pub fn u64(&mut self) -> Result<u64> {
    let raw = self.take(8)?;
    Ok(u64::from_be_bytes([
      raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
    ]))
  }

  /// Reads one length-prefixed byte slice.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the length or the slice is truncated.
  pub fn slice(&mut self) -> Result<&'a [u8]> {
    let len = usize::try_from(self.u64()?)
      .map_err(|_| Error::State("overlay slice length does not fit this target"))?;
    self.take(len)
  }

  /// Reads one length-prefixed UTF-8 string.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the payload is truncated or not UTF-8.
  pub fn str(&mut self) -> Result<&'a str> {
    str::from_utf8(self.slice()?).map_err(|_| Error::State("overlay string is not UTF-8"))
  }

  /// Takes the next `len` bytes.
  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self
      .pos
      .checked_add(len)
      .filter(|&end| end <= self.payload.len())
      .ok_or(Error::State("overlay payload is truncated"))?;
    let slice = &self.payload[self.pos..end];
    self.pos = end;
    Ok(slice)
  }
}
