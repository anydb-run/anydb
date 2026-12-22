//! Generic versioned codec for compact idle-session overlays over [`hio_conn`].

use anydb_engine_spi::DehydratedOverlay;
use hio_conn::{OverlayReader as HioOverlayReader, OverlayWriter as HioOverlayWriter};

use crate::error::Result;

/// Builder for one compact session overlay.
#[derive(Default)]
pub struct OverlayWriter {
  /// Underlying protocol-agnostic overlay writer.
  inner: HioOverlayWriter,
}

impl OverlayWriter {
  /// Creates an empty writer.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      inner: HioOverlayWriter::new(),
    }
  }

  /// Creates an empty writer with space for `cap` bytes.
  #[inline]
  #[must_use]
  pub fn with_capacity(cap: usize) -> Self {
    Self {
      inner: HioOverlayWriter::with_capacity(cap),
    }
  }

  /// Appends one byte.
  #[inline]
  #[must_use]
  pub fn u8(mut self, val: u8) -> Self {
    self.inner.push_u8(val);
    self
  }

  /// Appends one big-endian 16-bit value.
  #[inline]
  #[must_use]
  pub fn u16(mut self, val: u16) -> Self {
    self.inner.push_u16(val);
    self
  }

  /// Appends one big-endian 32-bit value.
  #[inline]
  #[must_use]
  pub fn u32(mut self, val: u32) -> Self {
    self.inner.push_u32(val);
    self
  }

  /// Appends one big-endian 64-bit value.
  #[inline]
  #[must_use]
  pub fn u64(mut self, val: u64) -> Self {
    self.inner.push_u64(val);
    self
  }

  /// Appends a length-prefixed byte slice.
  ///
  /// # Errors
  ///
  /// Returns an error when the slice is wider than the `u32` length field.
  #[inline]
  pub fn slice(mut self, val: &[u8]) -> Result<Self> {
    self.inner.push_slice(val)?;
    Ok(self)
  }

  /// Appends a length-prefixed UTF-8 string.
  ///
  /// # Errors
  ///
  /// Returns an error when the string is wider than the `u32` length field.
  #[inline]
  pub fn str(self, val: &str) -> Result<Self> {
    self.slice(val.as_bytes())
  }

  /// Encoded byte count so far.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.inner.len()
  }

  /// Whether nothing has been encoded yet.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.inner.is_empty()
  }

  /// Freezes the payload into an overlay owned by the idle pool.
  #[inline]
  #[must_use]
  pub fn finish(self) -> DehydratedOverlay {
    DehydratedOverlay {
      payload: self.inner.finish().payload,
    }
  }
}

/// Borrowing decoder for one compact session overlay.
pub struct OverlayReader<'a> {
  /// Underlying protocol-agnostic overlay reader.
  inner: HioOverlayReader<'a>,
}

impl<'a> OverlayReader<'a> {
  /// Borrows one overlay payload.
  #[inline]
  #[must_use]
  pub const fn new(payload: &'a [u8]) -> Self {
    Self {
      inner: HioOverlayReader::new(payload),
    }
  }

  /// Unread byte count.
  #[inline]
  #[must_use]
  pub fn remaining(&self) -> usize {
    self.inner.remaining()
  }

  /// Whether every byte was consumed.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.inner.is_empty()
  }

  /// Reads one byte.
  ///
  /// # Errors
  ///
  /// Returns an error when the payload is truncated.
  #[inline]
  pub fn u8(&mut self) -> Result<u8> {
    Ok(self.inner.u8()?)
  }

  /// Reads one big-endian 16-bit value.
  ///
  /// # Errors
  ///
  /// Returns an error when the payload is truncated.
  #[inline]
  pub fn u16(&mut self) -> Result<u16> {
    Ok(self.inner.u16()?)
  }

  /// Reads one big-endian 32-bit value.
  ///
  /// # Errors
  ///
  /// Returns an error when the payload is truncated.
  #[inline]
  pub fn u32(&mut self) -> Result<u32> {
    Ok(self.inner.u32()?)
  }

  /// Reads one big-endian 64-bit value.
  ///
  /// # Errors
  ///
  /// Returns an error when the payload is truncated.
  #[inline]
  pub fn u64(&mut self) -> Result<u64> {
    Ok(self.inner.u64()?)
  }

  /// Reads one length-prefixed byte slice.
  ///
  /// # Errors
  ///
  /// Returns an error when the length or slice is truncated.
  #[inline]
  pub fn slice(&mut self) -> Result<&'a [u8]> {
    Ok(self.inner.slice()?)
  }

  /// Reads one length-prefixed UTF-8 string.
  ///
  /// # Errors
  ///
  /// Returns an error when the payload is truncated or not UTF-8.
  #[inline]
  pub fn str(&mut self) -> Result<&'a str> {
    Ok(self.inner.str()?)
  }
}
