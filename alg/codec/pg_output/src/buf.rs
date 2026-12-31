//! Bounds-checked cursor and big-endian writers for `pg_output`.

use core::str::from_utf8;

use memchr::memchr;

use crate::error::{Error, Result};

/// Cap on columns in one `Relation` or `TupleData` message.
pub(crate) const MAX_FIELD_COUNT: usize = 1_664;

/// Cursor over a borrowed message body.
///
/// Every accessor checks the requested width first, so malformed input cannot
/// read out of bounds.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Reader<'a> {
  buf: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  #[inline]
  pub(crate) const fn new(buf: &'a [u8]) -> Self {
    Self { buf, pos: 0 }
  }

  #[inline]
  pub(crate) fn remaining(&self) -> usize {
    self.buf.len().saturating_sub(self.pos)
  }

  #[inline]
  pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let rest = &self.buf[self.pos..];
    let Some(head) = rest.get(..len) else {
      return Err(Error::Eof {
        need: len,
        got: rest.len(),
      });
    };
    self.pos += len;
    Ok(head)
  }

  #[inline]
  pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
    let mut out = [0u8; N];
    out.copy_from_slice(self.take(N)?);
    Ok(out)
  }

  #[inline]
  pub(crate) fn u8(&mut self) -> Result<u8> {
    let rest = &self.buf[self.pos..];
    let Some(&first) = rest.first() else {
      return Err(Error::Eof { need: 1, got: 0 });
    };
    self.pos += 1;
    Ok(first)
  }

  #[inline]
  pub(crate) fn i16(&mut self) -> Result<i16> {
    Ok(i16::from_be_bytes(self.array()?))
  }

  #[inline]
  pub(crate) fn i32(&mut self) -> Result<i32> {
    Ok(i32::from_be_bytes(self.array()?))
  }

  #[inline]
  pub(crate) fn u32(&mut self) -> Result<u32> {
    Ok(u32::from_be_bytes(self.array()?))
  }

  #[inline]
  pub(crate) fn i64(&mut self) -> Result<i64> {
    Ok(i64::from_be_bytes(self.array()?))
  }

  #[inline]
  pub(crate) fn u64(&mut self) -> Result<u64> {
    Ok(u64::from_be_bytes(self.array()?))
  }

  /// Reads a NUL-terminated byte string without its terminator.
  pub(crate) fn cstr_raw(&mut self) -> Result<&'a [u8]> {
    let rest = &self.buf[self.pos..];
    let Some(offset) = memchr(0, rest) else {
      return Err(Error::MissingNul);
    };
    let raw = &rest[..offset];
    self.pos += offset + 1;
    Ok(raw)
  }

  /// Reads a NUL-terminated UTF-8 string without its terminator.
  pub(crate) fn cstr(&mut self) -> Result<&'a str> {
    Ok(from_utf8(self.cstr_raw()?)?)
  }

  /// Rejects any byte left after the last field.
  pub(crate) fn finish(&self) -> Result<()> {
    match self.remaining() {
      0 => Ok(()),
      len => Err(Error::Trailing(len)),
    }
  }
}

/// Checks a signed wire column count against [`MAX_FIELD_COUNT`].
#[inline]
pub(crate) fn check_field_count(count: i16, what: &'static str) -> Result<usize> {
  if count < 0 {
    return Err(Error::BadNumber(what, i64::from(count)));
  }
  let count = usize::try_from(count).map_err(|_| Error::BadNumber(what, i64::from(count)))?;
  if count > MAX_FIELD_COUNT {
    return Err(Error::LengthLimit { what, len: count });
  }
  Ok(count)
}

/// Decodes a non-negative `Int32` byte length.
pub(crate) fn non_neg_len(len: i32, what: &'static str) -> Result<usize> {
  if len < 0 {
    return Err(Error::BadNumber(what, i64::from(len)));
  }
  usize::try_from(len).map_err(|_| Error::BadNumber(what, i64::from(len)))
}

/// Decodes an `Int32` length where `-1` means SQL NULL.
pub(crate) fn nullable_len(len: i32, what: &'static str) -> Result<Option<usize>> {
  match len {
    -1 => Ok(None),
    len if len < -1 => Err(Error::BadNumber(what, i64::from(len))),
    len => usize::try_from(len)
      .map(Some)
      .map_err(|_| Error::BadNumber(what, i64::from(len))),
  }
}

/// Big-endian writers into a growable byte vector.
pub(crate) mod write {
  use memchr::memchr;

  use crate::error::{Error, Result};

  #[inline]
  pub(crate) fn u8(out: &mut Vec<u8>, value: u8) {
    out.push(value);
  }

  #[inline]
  pub(crate) fn i16(out: &mut Vec<u8>, value: i16) {
    out.extend_from_slice(&value.to_be_bytes());
  }

  #[inline]
  pub(crate) fn i32(out: &mut Vec<u8>, value: i32) {
    out.extend_from_slice(&value.to_be_bytes());
  }

  #[inline]
  pub(crate) fn u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_be_bytes());
  }

  #[inline]
  pub(crate) fn i64(out: &mut Vec<u8>, value: i64) {
    out.extend_from_slice(&value.to_be_bytes());
  }

  #[inline]
  pub(crate) fn u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends a NUL-terminated UTF-8 string.
  pub(crate) fn cstr(out: &mut Vec<u8>, value: &str) -> Result<()> {
    let raw = value.as_bytes();
    if memchr(0, raw).is_some() {
      return Err(Error::EmbeddedNul("C string"));
    }
    out.extend_from_slice(raw);
    out.push(0);
    Ok(())
  }

  /// Validates a column count against [`super::MAX_FIELD_COUNT`] and converts it to `Int16`.
  #[inline]
  pub(crate) fn field_count_i16(len: usize, what: &'static str) -> Result<i16> {
    if len > super::MAX_FIELD_COUNT {
      return Err(Error::LengthLimit { what, len });
    }
    i16::try_from(len).map_err(|_| Error::TooLarge)
  }
}
