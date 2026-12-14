//! Bounds checked little-endian readers and length-encoded writers.

use core::str::from_utf8;

use crate::error::{Error, Result};

/// Cursor over a borrowed message body.
#[derive(Debug, Clone, Copy)]
pub struct Reader<'a> {
  buf: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  /// Creates a cursor at the start of `buf`.
  #[inline]
  #[must_use]
  pub const fn new(buf: &'a [u8]) -> Self {
    Self { buf, pos: 0 }
  }

  /// Bytes left after the cursor.
  #[inline]
  #[must_use]
  pub fn remaining(&self) -> usize {
    self.buf.len() - self.pos
  }

  #[inline]
  pub(crate) fn rest(&self) -> &'a [u8] {
    &self.buf[self.pos..]
  }

  #[inline]
  pub(crate) fn peek(&self) -> Option<u8> {
    self.buf.get(self.pos).copied()
  }

  /// Takes the next `len` bytes.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Eof`] when fewer than `len` bytes remain.
  #[inline]
  pub fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let rest = self.rest();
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
  pub(crate) fn skip(&mut self, len: usize) -> Result<()> {
    self.take(len).map(|_| ())
  }

  #[inline]
  pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
    let mut out = [0_u8; N];
    out.copy_from_slice(self.take(N)?);
    Ok(out)
  }

  #[inline]
  pub(crate) fn u8(&mut self) -> Result<u8> {
    let rest = self.rest();
    let Some(&first) = rest.first() else {
      return Err(Error::Eof { need: 1, got: 0 });
    };
    self.pos += 1;
    Ok(first)
  }

  #[inline]
  pub(crate) fn u16_le(&mut self) -> Result<u16> {
    Ok(u16::from_le_bytes(self.array()?))
  }

  #[inline]
  pub(crate) fn u32_le(&mut self) -> Result<u32> {
    Ok(u32::from_le_bytes(self.array()?))
  }

  #[inline]
  pub(crate) fn u64_le(&mut self) -> Result<u64> {
    Ok(u64::from_le_bytes(self.array()?))
  }

  /// Reads a NUL terminated byte string without its terminator.
  pub(crate) fn cstr_raw(&mut self) -> Result<&'a [u8]> {
    let rest = self.rest();
    let Some(offset) = rest.iter().position(|&byte| byte == 0) else {
      return Err(Error::MissingNul);
    };
    let raw = &rest[..offset];
    self.pos += offset + 1;
    Ok(raw)
  }

  /// Reads a NUL terminated UTF-8 string without its terminator.
  pub(crate) fn cstr_str(&mut self) -> Result<&'a str> {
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

/// Reads one length-encoded integer.
///
/// # Errors
///
/// Returns [`Error::Eof`] for a truncated value and [`Error::BadLength`] for an
/// illegal prefix.
pub fn read_lenenc_int(r: &mut Reader<'_>) -> Result<u64> {
  let prefix = r.u8()?;
  match prefix {
    0x00..=0xfa => Ok(u64::from(prefix)),
    0xfc => Ok(u64::from(r.u16_le()?)),
    0xfd => {
      let raw = r.array::<3>()?;
      Ok(u64::from(raw[0]) | (u64::from(raw[1]) << 8) | (u64::from(raw[2]) << 16))
    }
    0xfe => r.u64_le(),
    other => Err(Error::BadLength(other)),
  }
}

/// Reads one length-encoded byte string; `0xfb` decodes to `None`.
pub(crate) fn read_lenenc_str<'a>(r: &mut Reader<'a>) -> Result<Option<&'a [u8]>> {
  let prefix = r.u8()?;
  match prefix {
    0xfb => Ok(None),
    0x00..=0xfa => Ok(Some(r.take(usize::from(prefix))?)),
    0xfc => {
      let len = usize::from(r.u16_le()?);
      Ok(Some(r.take(len)?))
    }
    0xfd => {
      let raw = r.array::<3>()?;
      let len = usize::from(raw[0]) | (usize::from(raw[1]) << 8) | (usize::from(raw[2]) << 16);
      Ok(Some(r.take(len)?))
    }
    0xfe => {
      let len = usize::try_from(r.u64_le()?).map_err(|_| Error::LengthOverflow)?;
      Ok(Some(r.take(len)?))
    }
    other => Err(Error::BadLength(other)),
  }
}

/// Reads a mandatory length-encoded byte string.
pub(crate) fn read_lenenc_value<'a>(r: &mut Reader<'a>) -> Result<&'a [u8]> {
  read_lenenc_str(r)?.ok_or(Error::UnexpectedNull)
}

/// Writes one canonical length-encoded integer.
pub fn write_lenenc_int(out: &mut Vec<u8>, value: u64) {
  if value < 0xfb {
    out.push(value as u8);
  } else if value <= u64::from(u16::MAX) {
    out.push(0xfc);
    out.extend_from_slice(&(value as u16).to_le_bytes());
  } else if value <= 0x00ff_ffff {
    out.push(0xfd);
    let raw = (value as u32).to_le_bytes();
    out.extend_from_slice(&raw[..3]);
  } else {
    out.push(0xfe);
    out.extend_from_slice(&value.to_le_bytes());
  }
}

/// Writes one length-encoded byte string.
pub(crate) fn write_lenenc_str(out: &mut Vec<u8>, bytes: &[u8]) {
  write_lenenc_int(out, bytes.len() as u64);
  out.extend_from_slice(bytes);
}

/// Writes a NUL terminated string, rejecting an embedded NUL.
pub(crate) fn write_cstr(out: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
  if bytes.contains(&0) {
    return Err(Error::BadValue("NUL terminated string contains NUL"));
  }
  out.extend_from_slice(bytes);
  out.push(0);
  Ok(())
}

#[inline]
pub(crate) fn write_u16_le(out: &mut Vec<u8>, value: u16) {
  out.extend_from_slice(&value.to_le_bytes());
}

#[inline]
pub(crate) fn write_u32_le(out: &mut Vec<u8>, value: u32) {
  out.extend_from_slice(&value.to_le_bytes());
}

#[inline]
pub(crate) fn write_u64_le(out: &mut Vec<u8>, value: u64) {
  out.extend_from_slice(&value.to_le_bytes());
}
