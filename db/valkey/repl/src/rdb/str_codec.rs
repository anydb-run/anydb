//! RDB length, integer-string, LZF-string, and decompression budget helpers.

use core::result::Result as CoreResult;
use std::borrow::Cow;

use itoa::Buffer;

use crate::{
  error::{Error, Result},
  rdb::{
    decode::{Decoded, RdbLimit, slice_at},
    lzf,
  },
};

/// Result of one incremental parsing attempt.
pub(super) type Attempt<T> = CoreResult<Decoded<T>, Error>;

/// Shared per-record decompression and string payload budget.
#[derive(Debug, Clone, Copy)]
pub(super) struct DecodeBudget {
  remaining: usize,
}

impl DecodeBudget {
  /// Builds a budget capped at `max` decoded string bytes.
  #[inline]
  pub(super) const fn new(max: usize) -> Self {
    Self { remaining: max }
  }

  /// Charges `bytes` against the budget, failing closed on overflow or exhaustion.
  #[inline]
  pub(super) fn charge(&mut self, bytes: usize) -> Result<()> {
    self.remaining = self.remaining.checked_sub(bytes).ok_or(Error::Corrupt)?;
    Ok(())
  }
}

/// One decoded RDB length: either a plain count or a special encoding selector.
pub(super) enum LenValue {
  /// Plain 6/14/32/64-bit length.
  Len(u64),
  /// Special 8/16/32-bit integer or LZF selector.
  Special(u8),
}

/// Reads one RDB length, decoding the 6/14/32/64-bit forms and the special
/// string selector. The returned position is absolute.
pub(super) fn read_len_value(raw: &[u8], at: usize) -> Attempt<LenValue> {
  let Some(&first) = raw.get(at) else {
    return Ok(Decoded::Incomplete);
  };
  let next = at + 1;
  match first >> 6 {
    0 => Ok(Decoded::Done(LenValue::Len(u64::from(first & 0x3F)), next)),
    1 => {
      let Some(&second) = raw.get(next) else {
        return Ok(Decoded::Incomplete);
      };
      let len = (u64::from(first & 0x3F) << 8) | u64::from(second);
      Ok(Decoded::Done(LenValue::Len(len), next + 1))
    }
    2 => match first {
      0x80 => {
        let Some(bytes) = slice_at(raw, next, 4) else {
          return Ok(Decoded::Incomplete);
        };
        let len = u64::from(u32::from_be_bytes(
          bytes.try_into().map_err(|_| Error::Corrupt)?,
        ));
        Ok(Decoded::Done(LenValue::Len(len), next + 4))
      }
      0x81 => {
        let Some(bytes) = slice_at(raw, next, 8) else {
          return Ok(Decoded::Incomplete);
        };
        let len = u64::from_be_bytes(bytes.try_into().map_err(|_| Error::Corrupt)?);
        Ok(Decoded::Done(LenValue::Len(len), next + 8))
      }
      _ => Err(Error::Corrupt),
    },
    _ => Ok(Decoded::Done(LenValue::Special(first & 0x3F), next)),
  }
}

/// Reads one plain count and its absolute end position.
pub(super) fn plain_len(raw: &[u8], at: usize) -> Attempt<(u64, usize)> {
  match read_len_value(raw, at)? {
    Decoded::Done(LenValue::Len(len), next) => Ok(Decoded::Done((len, next), next)),
    Decoded::Done(LenValue::Special(_), _) => Err(Error::Corrupt),
    Decoded::Incomplete => Ok(Decoded::Incomplete),
  }
}

/// Reads one element count, rejecting a count above the configured bound.
pub(super) fn element_cnt(raw: &[u8], at: usize, limit: &RdbLimit) -> Attempt<(usize, usize)> {
  let Decoded::Done((cnt, next), _) = plain_len(raw, at)? else {
    return Ok(Decoded::Incomplete);
  };
  if cnt > limit.element_cnt {
    return Err(Error::Corrupt);
  }
  Ok(Decoded::Done((cnt as usize, next), next))
}

/// Reads one length-prefixed string zero-copy for plain payloads, expanding
/// integer and LZF encodings into owned buffers only when required.
pub(super) fn read_string_cow<'a>(
  raw: &'a [u8],
  at: usize,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
) -> Attempt<Cow<'a, [u8]>> {
  match read_len_value(raw, at)? {
    Decoded::Incomplete => Ok(Decoded::Incomplete),
    Decoded::Done(LenValue::Len(len), next) => {
      if len > limit.string_bytes as u64 {
        return Err(Error::Corrupt);
      }
      let len = len as usize;
      let Some(bytes) = slice_at(raw, next, len) else {
        return Ok(Decoded::Incomplete);
      };
      budget.charge(len)?;
      Ok(Decoded::Done(Cow::Borrowed(bytes), next + len))
    }
    Decoded::Done(LenValue::Special(kind), next) => {
      match special_string(raw, next, kind, limit, budget)? {
        Decoded::Done(owned, end) => Ok(Decoded::Done(Cow::Owned(owned), end)),
        Decoded::Incomplete => Ok(Decoded::Incomplete),
      }
    }
  }
}

/// Reads one length-prefixed string, expanding integer and LZF encodings.
pub(super) fn read_string(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
) -> Attempt<Vec<u8>> {
  match read_string_cow(raw, at, limit, budget)? {
    Decoded::Done(bytes, next) => Ok(Decoded::Done(bytes.into_owned(), next)),
    Decoded::Incomplete => Ok(Decoded::Incomplete),
  }
}

/// Decodes one special string form: 8/16/32-bit integer or LZF compressed body.
fn special_string(
  raw: &[u8],
  at: usize,
  kind: u8,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
) -> Attempt<Vec<u8>> {
  match kind {
    0 => {
      let Some(bytes) = slice_at(raw, at, 1) else {
        return Ok(Decoded::Incomplete);
      };
      let out = int_bytes(i64::from(bytes[0] as i8));
      budget.charge(out.len())?;
      Ok(Decoded::Done(out, at + 1))
    }
    1 => {
      let Some(bytes) = slice_at(raw, at, 2) else {
        return Ok(Decoded::Incomplete);
      };
      let value = i64::from(i16::from_le_bytes(
        bytes.try_into().map_err(|_| Error::Corrupt)?,
      ));
      let out = int_bytes(value);
      budget.charge(out.len())?;
      Ok(Decoded::Done(out, at + 2))
    }
    2 => {
      let Some(bytes) = slice_at(raw, at, 4) else {
        return Ok(Decoded::Incomplete);
      };
      let value = i64::from(i32::from_le_bytes(
        bytes.try_into().map_err(|_| Error::Corrupt)?,
      ));
      let out = int_bytes(value);
      budget.charge(out.len())?;
      Ok(Decoded::Done(out, at + 4))
    }
    3 => {
      let Decoded::Done((compressed_len, next), _) = plain_len(raw, at)? else {
        return Ok(Decoded::Incomplete);
      };
      let Decoded::Done((plain_len, body_at), _) = plain_len(raw, next)? else {
        return Ok(Decoded::Incomplete);
      };
      if compressed_len == 0
        || plain_len == 0
        || compressed_len >= plain_len
        || plain_len > limit.string_bytes as u64
        || compressed_len > limit.string_bytes as u64
      {
        return Err(Error::Corrupt);
      }
      let compressed_len = compressed_len as usize;
      let plain_len = plain_len as usize;
      let Some(compressed) = slice_at(raw, body_at, compressed_len) else {
        return Ok(Decoded::Incomplete);
      };
      budget.charge(plain_len)?;
      let body = lzf::decompress(compressed, plain_len)?;
      Ok(Decoded::Done(body, body_at + compressed_len))
    }
    _ => Err(Error::Corrupt),
  }
}

/// Renders one RDB integer string as decimal bytes.
fn int_bytes(value: i64) -> Vec<u8> {
  let mut text = Buffer::new();
  text.format(value).as_bytes().to_vec()
}

/// Reads one complete RDB string from `raw` at `*at`, advancing `*at` on success.
///
/// Rejects truncated inputs with [`Error::Corrupt`].
pub fn read_rdb_string_exact(raw: &[u8], at: &mut usize) -> Result<Vec<u8>> {
  let limit = RdbLimit::default();
  let mut budget = DecodeBudget::new(limit.decompressed_bytes);
  match read_string(raw, *at, &limit, &mut budget)? {
    Decoded::Done(bytes, next) => {
      *at = next;
      Ok(bytes)
    }
    Decoded::Incomplete => Err(Error::Corrupt),
  }
}
