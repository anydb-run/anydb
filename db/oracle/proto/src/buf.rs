//! Bounds-checked big-endian slice cursor and writer.
//!
//! Both types borrow caller storage: decoding never allocates and encoding
//! writes directly into the scratch buffer the caller owns.

use crate::{Error, Result};

/// Cursor over one borrowed byte slice.
#[derive(Debug, Clone, Copy)]
pub struct Reader<'a> {
  buf: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  /// Wraps `buf` at its first byte.
  #[inline]
  #[must_use]
  pub const fn new(buf: &'a [u8]) -> Self {
    Self { buf, pos: 0 }
  }

  /// Bytes consumed so far.
  #[inline]
  #[must_use]
  pub const fn position(&self) -> usize {
    self.pos
  }

  /// Bytes left to consume.
  #[inline]
  #[must_use]
  pub const fn remaining(&self) -> usize {
    self.buf.len() - self.pos
  }

  /// Whether every byte has been consumed.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.pos == self.buf.len()
  }

  /// Consumes one byte.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when the slice is exhausted.
  pub fn get_u8(&mut self) -> Result<u8> {
    let byte = *self
      .buf
      .get(self.pos)
      .ok_or(Error::NeedBytes { need: 1, got: 0 })?;
    self.pos += 1;
    Ok(byte)
  }

  /// Consumes a big-endian `u16`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when fewer than two bytes remain.
  pub fn get_u16(&mut self) -> Result<u16> {
    let raw = self.get_bytes(2)?;
    if let [hi, lo] = raw {
      return Ok(u16::from_be_bytes([*hi, *lo]));
    }
    Err(Error::NeedBytes {
      need: 2,
      got: raw.len(),
    })
  }

  /// Consumes a big-endian `u32`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when fewer than four bytes remain.
  pub fn get_u32(&mut self) -> Result<u32> {
    let raw = self.get_bytes(4)?;
    if let [a, b, c, d] = raw {
      return Ok(u32::from_be_bytes([*a, *b, *c, *d]));
    }
    Err(Error::NeedBytes {
      need: 4,
      got: raw.len(),
    })
  }

  /// Consumes a big-endian `u64`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when fewer than eight bytes remain.
  pub fn get_u64(&mut self) -> Result<u64> {
    let raw = self.get_bytes(8)?;
    if let [a, b, c, d, e, f, g, h] = raw {
      return Ok(u64::from_be_bytes([*a, *b, *c, *d, *e, *f, *g, *h]));
    }
    Err(Error::NeedBytes {
      need: 8,
      got: raw.len(),
    })
  }

  /// Consumes exactly `len` bytes and borrows them from the input.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when fewer than `len` bytes remain.
  pub fn get_bytes(&mut self, len: usize) -> Result<&'a [u8]> {
    let available = self.remaining();
    let end = self.pos.checked_add(len).ok_or(Error::NeedBytes {
      need: len,
      got: available,
    })?;
    let bytes = self.buf.get(self.pos..end).ok_or(Error::NeedBytes {
      need: len,
      got: available,
    })?;
    self.pos = end;
    Ok(bytes)
  }

  /// Consumes a `u16` length prefix and the body it announces.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when the prefix or its body is incomplete.
  pub fn get_sized(&mut self) -> Result<&'a [u8]> {
    let len = usize::from(self.get_u16()?);
    self.get_bytes(len)
  }

  /// Consumes a `u32` length prefix and the body it announces.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when the prefix or its body is incomplete.
  pub fn get_sized32(&mut self) -> Result<&'a [u8]> {
    let len = self.get_u32()?;
    let len = usize::try_from(len).map_err(|_| Error::NeedBytes {
      need: usize::MAX,
      got: self.remaining(),
    })?;
    self.get_bytes(len)
  }

  /// Borrows every byte that has not been consumed yet.
  #[inline]
  #[must_use]
  pub fn get_rest(&mut self) -> &'a [u8] {
    let rest = &self.buf[self.pos..];
    self.pos = self.buf.len();
    rest
  }
}

/// Writer over one caller-provided byte slice.
#[derive(Debug)]
pub struct Writer<'a> {
  buf: &'a mut [u8],
  pos: usize,
}

impl<'a> Writer<'a> {
  /// Wraps `buf` at its first byte.
  #[inline]
  #[must_use]
  pub fn new(buf: &'a mut [u8]) -> Self {
    Self { buf, pos: 0 }
  }

  /// Bytes written so far.
  #[inline]
  #[must_use]
  pub const fn position(&self) -> usize {
    self.pos
  }

  /// Bytes left to write.
  #[inline]
  #[must_use]
  pub const fn remaining(&self) -> usize {
    self.buf.len() - self.pos
  }

  /// Appends one byte.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when no byte is left.
  pub fn put_u8(&mut self, value: u8) -> Result<()> {
    let slot = self
      .buf
      .get_mut(self.pos)
      .ok_or(Error::NeedBytes { need: 1, got: 0 })?;
    *slot = value;
    self.pos += 1;
    Ok(())
  }

  /// Appends a big-endian `u16`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when fewer than two bytes are left.
  pub fn put_u16(&mut self, value: u16) -> Result<()> {
    self.put_bytes(&value.to_be_bytes())
  }

  /// Appends a big-endian `u32`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when fewer than four bytes are left.
  pub fn put_u32(&mut self, value: u32) -> Result<()> {
    self.put_bytes(&value.to_be_bytes())
  }

  /// Appends a big-endian `u64`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when fewer than eight bytes are left.
  pub fn put_u64(&mut self, value: u64) -> Result<()> {
    self.put_bytes(&value.to_be_bytes())
  }

  /// Appends `src` verbatim.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when the slice cannot hold `src`.
  pub fn put_bytes(&mut self, src: &[u8]) -> Result<()> {
    let available = self.remaining();
    let end = self.pos.checked_add(src.len()).ok_or(Error::NeedBytes {
      need: src.len(),
      got: available,
    })?;
    let dst = self.buf.get_mut(self.pos..end).ok_or(Error::NeedBytes {
      need: src.len(),
      got: available,
    })?;
    dst.copy_from_slice(src);
    self.pos = end;
    Ok(())
  }

  /// Bytes written, which is the slice offset after this writer.
  #[inline]
  #[must_use]
  pub const fn finish(self) -> usize {
    self.pos
  }
}
