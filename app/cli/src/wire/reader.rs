//! Bounds-checked cursor over one protocol frame body.

use core::str::from_utf8;

use anydb_pg_proto::{ProtoError, Result};

/// Sequential reader over a borrowed frame body.
pub struct Reader<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  /// Starts at the first byte.
  #[inline]
  pub const fn new(raw: &'a [u8]) -> Self {
    Self { raw, pos: 0 }
  }

  /// Bytes not consumed yet.
  #[inline]
  pub const fn remaining(&self) -> usize {
    self.raw.len() - self.pos
  }

  /// Consumes `cnt` bytes.
  pub fn take(&mut self, cnt: usize) -> Result<&'a [u8]> {
    let end = self.pos.checked_add(cnt).ok_or(ProtoError::Eof {
      need: cnt,
      got: self.remaining(),
    })?;
    let slice = self.raw.get(self.pos..end).ok_or(ProtoError::Eof {
      need: cnt,
      got: self.remaining(),
    })?;
    self.pos = end;
    Ok(slice)
  }

  /// Reads one unsigned byte.
  pub fn u8(&mut self) -> Result<u8> {
    let raw = self.take(1)?;
    Ok(raw[0])
  }

  /// Reads a signed 16-bit big-endian value.
  pub fn i16(&mut self) -> Result<i16> {
    let raw = self.take(2)?;
    Ok(i16::from_be_bytes([raw[0], raw[1]]))
  }

  /// Reads an unsigned 32-bit big-endian value.
  pub fn u32(&mut self) -> Result<u32> {
    let raw = self.take(4)?;
    Ok(u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]))
  }

  /// Reads a signed 32-bit big-endian value.
  pub fn i32(&mut self) -> Result<i32> {
    let raw = self.take(4)?;
    Ok(i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]))
  }

  /// Reads one NUL terminated UTF-8 string.
  pub fn cstr(&mut self) -> Result<&'a str> {
    let rest = &self.raw[self.pos..];
    let end = rest
      .iter()
      .position(|byte| *byte == 0)
      .ok_or(ProtoError::MissingNul)?;
    let text = from_utf8(&rest[..end])?;
    self.pos += end + 1;
    Ok(text)
  }

  /// Rejects trailing bytes.
  pub fn finish(&self) -> Result<()> {
    if self.pos == self.raw.len() {
      Ok(())
    } else {
      Err(ProtoError::Trailing(self.raw.len() - self.pos))
    }
  }
}
