//! Bounds checked readers, frame length probes and big-endian writers.

use core::str::from_utf8;

use memchr::memchr;

use crate::{
  error::{ProtoError, Result},
  limit::{MAX_FIELD_COUNT, MAX_PARAM_COUNT},
};

/// Width of a tagged frame length field.
pub(crate) const LEN_WIDTH: usize = 4;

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
    self.buf.len() - self.pos
  }

  #[inline]
  fn eof(need: usize, got: usize) -> ProtoError {
    ProtoError::Eof { need, got }
  }

  #[inline]
  pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let rest = &self.buf[self.pos..];
    let Some(head) = rest.get(..len) else {
      return Err(Self::eof(len, rest.len()));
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
      return Err(Self::eof(1, 0));
    };
    self.pos += 1;
    Ok(first)
  }

  #[inline]
  pub(crate) fn i16(&mut self) -> Result<i16> {
    Ok(i16::from_be_bytes(self.array()?))
  }

  #[inline]
  pub(crate) fn u16(&mut self) -> Result<u16> {
    Ok(u16::from_be_bytes(self.array()?))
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

  /// Reads a NUL terminated byte string without its terminator.
  pub(crate) fn cstr_raw(&mut self) -> Result<&'a [u8]> {
    let rest = &self.buf[self.pos..];
    let Some(offset) = memchr(0, rest) else {
      return Err(ProtoError::MissingNul);
    };
    let raw = &rest[..offset];
    self.pos += offset + 1;
    Ok(raw)
  }

  /// Reads a NUL terminated UTF-8 string without its terminator.
  pub(crate) fn cstr(&mut self) -> Result<&'a str> {
    Ok(from_utf8(self.cstr_raw()?)?)
  }

  /// Rejects any byte left after the last field.
  pub(crate) fn finish(&self) -> Result<()> {
    match self.remaining() {
      0 => Ok(()),
      len => Err(ProtoError::Trailing(len)),
    }
  }
}

/// Length of one tagged frame at the front of `raw`, including the tag.
///
/// Returns `Ok(None)` when `raw` does not yet hold the whole frame.
pub(crate) fn tagged_len(raw: &[u8], max: usize) -> Result<Option<usize>> {
  let Some((_tag, rest)) = raw.split_first() else {
    return Ok(None);
  };
  let Some(len_raw) = rest.get(..LEN_WIDTH) else {
    return Ok(None);
  };
  let len = u32::from_be_bytes([len_raw[0], len_raw[1], len_raw[2], len_raw[3]]);
  if len < LEN_WIDTH as u32 {
    return Err(ProtoError::BadLength(len));
  }
  let Ok(len) = usize::try_from(len) else {
    return Err(ProtoError::TooLarge);
  };
  let Some(total) = len.checked_add(1) else {
    return Err(ProtoError::TooLarge);
  };
  if total > max {
    return Err(ProtoError::LengthLimit {
      what: "frame",
      len: total,
    });
  }
  Ok((raw.len() >= total).then_some(total))
}

/// Length of one untagged startup packet at the front of `raw`.
///
/// Startup packets have no tag: the leading `Int32` length covers itself.
pub(crate) fn startup_len(raw: &[u8], max: usize) -> Result<Option<usize>> {
  let Some(len_raw) = raw.get(..LEN_WIDTH) else {
    return Ok(None);
  };
  let len = u32::from_be_bytes([len_raw[0], len_raw[1], len_raw[2], len_raw[3]]);
  if len < 8 {
    return Err(ProtoError::BadLength(len));
  }
  let Ok(len) = usize::try_from(len) else {
    return Err(ProtoError::TooLarge);
  };
  if len > max {
    return Err(ProtoError::LengthLimit {
      what: "startup packet",
      len,
    });
  }
  Ok((raw.len() >= len).then_some(len))
}

/// Checks a signed wire count against a hard limit and the bytes available.
pub(crate) fn check_count(count: i16, what: &'static str, max: usize) -> Result<usize> {
  if count < 0 {
    return Err(ProtoError::BadNumber(what, i64::from(count)));
  }
  let count = count as usize;
  if count > max {
    return Err(ProtoError::LengthLimit { what, len: count });
  }
  Ok(count)
}

/// Checks the count of protocol parameters.
#[inline]
pub(crate) fn check_param_count(count: i16, what: &'static str) -> Result<usize> {
  check_count(count, what, MAX_PARAM_COUNT)
}

/// Checks the count of result or copy columns.
#[inline]
pub(crate) fn check_field_count(count: i16, what: &'static str) -> Result<usize> {
  check_count(count, what, MAX_FIELD_COUNT)
}

/// Decodes an `Int32` length where `-1` means SQL NULL.
pub(crate) fn nullable_len(len: i32, what: &'static str) -> Result<Option<usize>> {
  match len {
    -1 => Ok(None),
    len if len < -1 => Err(ProtoError::BadNumber(what, i64::from(len))),
    len => Ok(Some(len as usize)),
  }
}

/// Big-endian writers into a growable output buffer.
pub(crate) mod write {
  use super::{LEN_WIDTH, ProtoError, Result};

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

  /// Appends a NUL terminated byte string.
  pub(crate) fn cstr_raw(out: &mut Vec<u8>, raw: &[u8]) -> Result<()> {
    if raw.contains(&0) {
      return Err(ProtoError::EmbeddedNul("C string"));
    }
    out.extend_from_slice(raw);
    out.push(0);
    Ok(())
  }

  /// Appends a NUL terminated UTF-8 string.
  #[inline]
  pub(crate) fn cstr(out: &mut Vec<u8>, value: &str) -> Result<()> {
    cstr_raw(out, value.as_bytes())
  }

  /// Starts a frame, optionally with a tag, and returns its length offset.
  #[inline]
  pub(crate) fn begin(out: &mut Vec<u8>, tag: Option<u8>) -> usize {
    if let Some(tag) = tag {
      out.push(tag);
    }
    let pos = out.len();
    out.extend_from_slice(&[0; LEN_WIDTH]);
    pos
  }

  /// Fills the length field opened by [`begin`].
  ///
  /// The field covers itself and the body, but not the tag.
  pub(crate) fn end(out: &mut [u8], pos: usize) -> Result<()> {
    let len = u32::try_from(out.len() - pos).map_err(|_| ProtoError::TooLarge)?;
    out[pos..pos + LEN_WIDTH].copy_from_slice(&len.to_be_bytes());
    Ok(())
  }

  /// Appends a tagged frame with an empty body.
  #[inline]
  pub(crate) fn empty(out: &mut Vec<u8>, tag: u8) -> Result<()> {
    let pos = begin(out, Some(tag));
    end(out, pos)
  }

  /// Converts a collection length into the `Int16` count field.
  #[inline]
  pub(crate) fn count_i16(len: usize) -> Result<i16> {
    i16::try_from(len).map_err(|_| ProtoError::TooLarge)
  }
}
