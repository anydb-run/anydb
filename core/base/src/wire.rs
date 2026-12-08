//! Append-only writer and bounds-checked reader for length-prefixed values.
//!
//! Every field is big-endian and every variable-width field carries a `u32`
//! length, so two peers with different native endianness decode the same bytes
//! and a malformed or truncated value is rejected before a large allocation.

use core::{fmt, str};

use crate::error::{Error, Result};

/// Append-only writer.
#[derive(Debug, Clone, Default)]
pub struct WireWriter {
  /// Encoded bytes, exposed so a caller can back-fill a length prefix.
  pub buf: Vec<u8>,
}

impl WireWriter {
  /// Creates an empty writer with a hint for `cap` bytes.
  #[inline]
  pub fn with_capacity(cap: usize) -> Self {
    Self {
      buf: Vec::with_capacity(cap),
    }
  }

  /// Creates a writer prefixed with `header`.
  pub fn new(header: &[u8]) -> Self {
    let mut buf = Vec::with_capacity(128);
    buf.extend_from_slice(header);
    Self { buf }
  }

  /// Appends one byte.
  #[inline]
  pub fn u8(&mut self, value: u8) {
    self.buf.push(value);
  }

  /// Appends one big-endian `u16`.
  #[inline]
  pub fn u16(&mut self, value: u16) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends one big-endian `u32`.
  #[inline]
  pub fn u32(&mut self, value: u32) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends one big-endian `i32`.
  #[inline]
  pub fn i32(&mut self, value: i32) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends one big-endian `u64`.
  #[inline]
  pub fn u64(&mut self, value: u64) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends one big-endian `i64`.
  #[inline]
  pub fn i64(&mut self, value: i64) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends one big-endian `i128`.
  #[inline]
  pub fn i128(&mut self, value: i128) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends one big-endian `u128`.
  #[inline]
  pub fn u128(&mut self, value: u128) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends one little-endian `f32`.
  #[inline]
  pub fn f32(&mut self, value: f32) {
    self.buf.extend_from_slice(&value.to_le_bytes());
  }

  /// Appends a length-prefixed byte string.
  pub fn raw(&mut self, raw: &[u8]) -> Result<()> {
    self.u32(u32::try_from(raw.len()).map_err(|_| Error::Codec("wire length"))?);
    self.buf.extend_from_slice(raw);
    Ok(())
  }

  /// Appends a length-prefixed UTF-8 string.
  #[inline]
  pub fn text(&mut self, text: &str) -> Result<()> {
    self.raw(text.as_bytes())
  }

  /// Appends the decimal representation of `value` without a temporary string.
  pub fn display(&mut self, value: impl fmt::Display) -> Result<()> {
    let len_pos = self.buf.len();
    self.u32(0);
    let start = self.buf.len();
    fmt::write(&mut VecTail { buf: &mut self.buf }, format_args!("{value}"))
      .map_err(|_| Error::Codec("wire display"))?;
    let len = u32::try_from(self.buf.len() - start).map_err(|_| Error::Codec("wire length"))?;
    self.buf[len_pos..len_pos + 4].copy_from_slice(&len.to_be_bytes());
    Ok(())
  }

  /// Appends an optional length-prefixed byte string.
  pub fn opt_raw(&mut self, raw: Option<&[u8]>) -> Result<()> {
    match raw {
      Some(raw) => {
        self.u8(1);
        self.raw(raw)
      }
      None => {
        self.u8(0);
        Ok(())
      }
    }
  }
}

/// Zero-allocation `fmt::Write` adapter that appends to a byte vector.
struct VecTail<'a> {
  buf: &'a mut Vec<u8>,
}

impl fmt::Write for VecTail<'_> {
  #[inline]
  fn write_str(&mut self, text: &str) -> fmt::Result {
    self.buf.extend_from_slice(text.as_bytes());
    Ok(())
  }
}

/// Bounds-checked reader.
#[derive(Debug, Clone, Copy)]
pub struct WireReader<'a> {
  data: &'a [u8],
  pos: usize,
}

impl<'a> WireReader<'a> {
  /// Creates a reader over `data`.
  #[inline]
  pub const fn new(data: &'a [u8]) -> Self {
    Self { data, pos: 0 }
  }

  /// Bytes left after the current position.
  #[inline]
  pub fn remaining(&self) -> usize {
    self.data.len().saturating_sub(self.pos)
  }

  /// Reads the next `len` bytes.
  #[inline]
  pub fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self
      .pos
      .checked_add(len)
      .ok_or(Error::Codec("wire length"))?;
    let raw = self
      .data
      .get(self.pos..end)
      .ok_or(Error::Codec("wire truncated"))?;
    self.pos = end;
    Ok(raw)
  }

  /// Reads one byte.
  #[inline]
  pub fn u8(&mut self) -> Result<u8> {
    self
      .take(1)?
      .first()
      .copied()
      .ok_or(Error::Codec("wire truncated"))
  }

  /// Reads one big-endian `u16`.
  #[inline]
  pub fn u16(&mut self) -> Result<u16> {
    let raw = self.take(2)?;
    let mut buf = [0_u8; 2];
    buf.copy_from_slice(raw);
    Ok(u16::from_be_bytes(buf))
  }

  /// Reads one big-endian `u32`.
  #[inline]
  pub fn u32(&mut self) -> Result<u32> {
    let raw = self.take(4)?;
    let mut buf = [0_u8; 4];
    buf.copy_from_slice(raw);
    Ok(u32::from_be_bytes(buf))
  }

  /// Reads one big-endian `i32`.
  #[inline]
  pub fn i32(&mut self) -> Result<i32> {
    Ok(self.u32()? as i32)
  }

  /// Reads one big-endian `u64`.
  #[inline]
  pub fn u64(&mut self) -> Result<u64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(u64::from_be_bytes(buf))
  }

  /// Reads one big-endian `i64`.
  #[inline]
  pub fn i64(&mut self) -> Result<i64> {
    Ok(self.u64()? as i64)
  }

  /// Reads one big-endian `i128`.
  #[inline]
  pub fn i128(&mut self) -> Result<i128> {
    let raw = self.take(16)?;
    let mut buf = [0_u8; 16];
    buf.copy_from_slice(raw);
    Ok(i128::from_be_bytes(buf))
  }

  /// Reads one big-endian `u128`.
  #[inline]
  pub fn u128(&mut self) -> Result<u128> {
    let raw = self.take(16)?;
    let mut buf = [0_u8; 16];
    buf.copy_from_slice(raw);
    Ok(u128::from_be_bytes(buf))
  }

  /// Reads one little-endian `f32`.
  #[inline]
  pub fn f32(&mut self) -> Result<f32> {
    let raw = self.take(4)?;
    let mut buf = [0_u8; 4];
    buf.copy_from_slice(raw);
    Ok(f32::from_le_bytes(buf))
  }

  /// Reads a length-prefixed byte string.
  #[inline]
  pub fn raw(&mut self) -> Result<&'a [u8]> {
    let len = self.u32()? as usize;
    self.take(len)
  }

  /// Reads a length-prefixed UTF-8 string.
  #[inline]
  pub fn str_ref(&mut self) -> Result<&'a str> {
    str::from_utf8(self.raw()?).map_err(|_| Error::Codec("wire utf8"))
  }

  /// Reads an optional length-prefixed byte string.
  pub fn opt_raw(&mut self) -> Result<Option<&'a [u8]>> {
    match self.u8()? {
      0 => Ok(None),
      1 => self.raw().map(Some),
      _ => Err(Error::Codec("wire optional tag")),
    }
  }

  /// Whether every byte was consumed.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.pos == self.data.len()
  }
}
