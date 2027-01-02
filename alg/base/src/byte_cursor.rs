//! Checked `#![no_std]` fixed-width little-endian and big-endian slice readers.

#![forbid(unsafe_code)]

/// Reads a little-endian `u16` at byte offset `off`, returning `None` on out-of-bounds or overflow.
#[inline]
#[must_use]
pub fn read_u16_le(buf: &[u8], off: usize) -> Option<u16> {
  let end = off.checked_add(2)?;
  let slice = buf.get(off..end)?;
  Some(u16::from_le_bytes([slice[0], slice[1]]))
}

/// Reads a little-endian `u32` at byte offset `off`, returning `None` on out-of-bounds or overflow.
#[inline]
#[must_use]
pub fn read_u32_le(buf: &[u8], off: usize) -> Option<u32> {
  let end = off.checked_add(4)?;
  let slice = buf.get(off..end)?;
  Some(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

/// Reads a little-endian `u64` at byte offset `off`, returning `None` on out-of-bounds or overflow.
#[inline]
#[must_use]
pub fn read_u64_le(buf: &[u8], off: usize) -> Option<u64> {
  let end = off.checked_add(8)?;
  let slice = buf.get(off..end)?;
  let bytes: [u8; 8] = slice.try_into().ok()?;
  Some(u64::from_le_bytes(bytes))
}

/// Reads a big-endian `u16` at byte offset `off`, returning `None` on out-of-bounds or overflow.
#[inline]
#[must_use]
pub fn read_u16_be(buf: &[u8], off: usize) -> Option<u16> {
  let end = off.checked_add(2)?;
  let slice = buf.get(off..end)?;
  Some(u16::from_be_bytes([slice[0], slice[1]]))
}

/// Reads a big-endian `u32` at byte offset `off`, returning `None` on out-of-bounds or overflow.
#[inline]
#[must_use]
pub fn read_u32_be(buf: &[u8], off: usize) -> Option<u32> {
  let end = off.checked_add(4)?;
  let slice = buf.get(off..end)?;
  Some(u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

/// Reads a big-endian `u64` at byte offset `off`, returning `None` on out-of-bounds or overflow.
#[inline]
#[must_use]
pub fn read_u64_be(buf: &[u8], off: usize) -> Option<u64> {
  let end = off.checked_add(8)?;
  let slice = buf.get(off..end)?;
  let bytes: [u8; 8] = slice.try_into().ok()?;
  Some(u64::from_be_bytes(bytes))
}

/// Zero-allocation forward cursor over a byte slice.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ByteCursor<'a> {
  buf: &'a [u8],
}

impl<'a> ByteCursor<'a> {
  /// Wraps `buf` in a forward byte cursor.
  #[inline]
  #[must_use]
  pub const fn new(buf: &'a [u8]) -> Self {
    Self { buf }
  }

  /// Returns the remaining unread bytes.
  #[inline]
  #[must_use]
  pub const fn remaining(&self) -> usize {
    self.buf.len()
  }

  /// Returns `true` when no unread bytes remain.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.buf.is_empty()
  }

  /// Returns the remaining unread slice without advancing.
  #[inline]
  #[must_use]
  pub const fn as_slice(&self) -> &'a [u8] {
    self.buf
  }

  /// Advances by one byte.
  #[inline]
  pub fn read_u8(&mut self) -> Option<u8> {
    let (&byte, rest) = self.buf.split_first()?;
    self.buf = rest;
    Some(byte)
  }

  /// Reads a fixed-size `[u8; N]` chunk and advances the cursor.
  #[inline]
  pub fn read_array<const N: usize>(&mut self) -> Option<[u8; N]> {
    let (head, rest) = self.buf.split_first_chunk::<N>()?;
    self.buf = rest;
    Some(*head)
  }

  /// Reads `len` bytes and advances the cursor.
  #[inline]
  pub fn read_bytes(&mut self, len: usize) -> Option<&'a [u8]> {
    let (head, rest) = self.buf.split_at_checked(len)?;
    self.buf = rest;
    Some(head)
  }

  /// Reads a little-endian `u16` and advances.
  #[inline]
  pub fn read_u16_le(&mut self) -> Option<u16> {
    self.read_array::<2>().map(u16::from_le_bytes)
  }

  /// Reads a little-endian `u32` and advances.
  #[inline]
  pub fn read_u32_le(&mut self) -> Option<u32> {
    self.read_array::<4>().map(u32::from_le_bytes)
  }

  /// Reads a little-endian `u64` and advances.
  #[inline]
  pub fn read_u64_le(&mut self) -> Option<u64> {
    self.read_array::<8>().map(u64::from_le_bytes)
  }

  /// Reads a big-endian `u16` and advances.
  #[inline]
  pub fn read_u16_be(&mut self) -> Option<u16> {
    self.read_array::<2>().map(u16::from_be_bytes)
  }

  /// Reads a big-endian `u32` and advances.
  #[inline]
  pub fn read_u32_be(&mut self) -> Option<u32> {
    self.read_array::<4>().map(u32::from_be_bytes)
  }

  /// Reads a big-endian `u64` and advances.
  #[inline]
  pub fn read_u64_be(&mut self) -> Option<u64> {
    self.read_array::<8>().map(u64::from_be_bytes)
  }
}
