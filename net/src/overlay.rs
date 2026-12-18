//! Generic versioned codec for compact idle-session overlays.
//!
//! A protocol session serializes its cold fields with [`OverlayWriter`] and
//! restores them with [`OverlayReader`]. The byte layout is the shared
//! [`anydb_base::WireWriter`] / [`anydb_base::WireReader`] layout: every field
//! is big-endian and every variable-width field carries a `u32` length, so the
//! same payload decodes on 32-bit and 64-bit targets. The reader never
//! allocates and borrows slices straight out of the parked payload.

use core::str;

use anydb_base::{Error as BaseError, WireReader, WireWriter};
use anydb_engine_spi::DehydratedOverlay;

use crate::error::{Error, Result};

/// Failure of a field wider than the shared `u32` length prefix.
const LEN_LIMIT: &str = "overlay field exceeds its u32 length";

/// Builder for one compact session overlay.
#[derive(Default)]
pub struct OverlayWriter {
  /// Shared append-only wire writer.
  wire: WireWriter,
}

impl OverlayWriter {
  /// Creates an empty writer.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      wire: WireWriter::new(&[]),
    }
  }

  /// Creates an empty writer with space for `cap` bytes.
  #[inline]
  #[must_use]
  pub fn with_capacity(cap: usize) -> Self {
    Self {
      wire: WireWriter::with_capacity(cap),
    }
  }

  /// Appends one byte.
  #[inline]
  pub fn u8(mut self, val: u8) -> Self {
    self.wire.u8(val);
    self
  }

  /// Appends one big-endian 16-bit value.
  #[inline]
  pub fn u16(mut self, val: u16) -> Self {
    self.wire.u16(val);
    self
  }

  /// Appends one big-endian 32-bit value.
  #[inline]
  pub fn u32(mut self, val: u32) -> Self {
    self.wire.u32(val);
    self
  }

  /// Appends one big-endian 64-bit value.
  #[inline]
  pub fn u64(mut self, val: u64) -> Self {
    self.wire.u64(val);
    self
  }

  /// Appends a length-prefixed byte slice.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the slice is wider than the shared `u32`
  /// length field. Skipping the field would desynchronize every later field of
  /// the payload, so the encoder refuses the value instead.
  #[inline]
  pub fn slice(mut self, val: &[u8]) -> Result<Self> {
    if u32::try_from(val.len()).is_err() {
      return Err(Error::State(LEN_LIMIT));
    }
    // The width was checked above, so the shared writer's identical check
    // cannot fail here; mapping it keeps the builder allocation free.
    self.wire.raw(val).map_err(|_| Error::State(LEN_LIMIT))?;
    Ok(self)
  }

  /// Appends a length-prefixed UTF-8 string.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the string is wider than the shared `u32`
  /// length field.
  #[inline]
  pub fn str(self, val: &str) -> Result<Self> {
    self.slice(val.as_bytes())
  }

  /// Encoded byte count so far.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.wire.buf.len()
  }

  /// Whether nothing has been encoded yet.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.wire.buf.is_empty()
  }

  /// Freezes the payload into an overlay owned by the idle pool.
  #[must_use]
  pub fn finish(self) -> DehydratedOverlay {
    DehydratedOverlay {
      payload: self.wire.buf.into_boxed_slice(),
    }
  }
}

/// Borrowing decoder for one compact session overlay.
pub struct OverlayReader<'a> {
  /// Shared bounds-checked wire reader.
  wire: WireReader<'a>,
}

impl<'a> OverlayReader<'a> {
  /// Borrows one overlay payload.
  #[inline]
  #[must_use]
  pub const fn new(payload: &'a [u8]) -> Self {
    Self {
      wire: WireReader::new(payload),
    }
  }

  /// Unread byte count.
  #[inline]
  #[must_use]
  pub fn remaining(&self) -> usize {
    self.wire.remaining()
  }

  /// Whether every byte was consumed.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.wire.remaining() == 0
  }

  /// Reads one byte.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the payload is truncated.
  pub fn u8(&mut self) -> Result<u8> {
    self.wire.u8().map_err(truncated)
  }

  /// Reads one big-endian 16-bit value.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the payload is truncated.
  pub fn u16(&mut self) -> Result<u16> {
    self.wire.u16().map_err(truncated)
  }

  /// Reads one big-endian 32-bit value.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the payload is truncated.
  pub fn u32(&mut self) -> Result<u32> {
    self.wire.u32().map_err(truncated)
  }

  /// Reads one big-endian 64-bit value.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the payload is truncated.
  pub fn u64(&mut self) -> Result<u64> {
    self.wire.u64().map_err(truncated)
  }

  /// Reads one length-prefixed byte slice.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the length or the slice is truncated.
  pub fn slice(&mut self) -> Result<&'a [u8]> {
    self.wire.raw().map_err(truncated)
  }

  /// Reads one length-prefixed UTF-8 string.
  ///
  /// # Errors
  ///
  /// Returns [`Error::State`] when the payload is truncated or not UTF-8.
  pub fn str(&mut self) -> Result<&'a str> {
    str::from_utf8(self.slice()?).map_err(|_| Error::State("overlay string is not UTF-8"))
  }
}

/// Maps a shared wire failure into the overlay vocabulary.
fn truncated(_: BaseError) -> Error {
  Error::State("overlay payload is truncated")
}
