//! Bounds-checked little-endian payload reader shared by statistics codecs.

/// Failure kind of one [`PayloadReader`] operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadError {
  /// Length arithmetic overflowed the platform index range.
  Overflow,
  /// The requested bytes are not available in the payload.
  Truncated,
}

/// Bounds-checked little-endian reader.
#[derive(Debug, Clone, Copy)]
pub struct PayloadReader<'a> {
  data: &'a [u8],
  pos: usize,
}

impl<'a> PayloadReader<'a> {
  /// Creates a reader over `data`.
  pub const fn new(data: &'a [u8]) -> Self {
    Self { data, pos: 0 }
  }

  /// Bytes left after the current position.
  pub fn remaining(&self) -> usize {
    self.data.len().saturating_sub(self.pos)
  }

  /// Reads the next `len` bytes.
  pub fn take(&mut self, len: usize) -> Result<&'a [u8], PayloadError> {
    let end = self.pos.checked_add(len).ok_or(PayloadError::Overflow)?;
    let raw = self
      .data
      .get(self.pos..end)
      .ok_or(PayloadError::Truncated)?;
    self.pos = end;
    Ok(raw)
  }

  /// Reads one byte.
  pub fn u8(&mut self) -> Result<u8, PayloadError> {
    self
      .take(1)?
      .first()
      .copied()
      .ok_or(PayloadError::Truncated)
  }

  /// Reads one little-endian `u32`.
  pub fn u32(&mut self) -> Result<u32, PayloadError> {
    let raw = self.take(4)?;
    let buf: [u8; 4] = raw.try_into().map_err(|_| PayloadError::Truncated)?;
    Ok(u32::from_le_bytes(buf))
  }

  /// Reads one little-endian `u64`.
  pub fn u64(&mut self) -> Result<u64, PayloadError> {
    let raw = self.take(8)?;
    let buf: [u8; 8] = raw.try_into().map_err(|_| PayloadError::Truncated)?;
    Ok(u64::from_le_bytes(buf))
  }

  /// Reads one little-endian `i64`.
  pub fn i64(&mut self) -> Result<i64, PayloadError> {
    let raw = self.take(8)?;
    let buf: [u8; 8] = raw.try_into().map_err(|_| PayloadError::Truncated)?;
    Ok(i64::from_le_bytes(buf))
  }

  /// Reads one little-endian `f64`.
  pub fn f64(&mut self) -> Result<f64, PayloadError> {
    let raw = self.take(8)?;
    let buf: [u8; 8] = raw.try_into().map_err(|_| PayloadError::Truncated)?;
    Ok(f64::from_le_bytes(buf))
  }
}
