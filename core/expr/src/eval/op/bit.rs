//! `bit`/`varbit` casting, including hexadecimal text and integer narrowing.

use core::iter::repeat_n;

use anydb_base::{Datum, SqlType};

use super::{super::EvalCtx, *};
use crate::error::{CastPairData, Error, Result};

/// Casts a value to `bit`/`varbit` text representation.
///
/// Bit values are stored as `'0'`/`'1'` text. Integer sources are reduced to
/// their two's-complement low `n` bits, so `5::bit(8)` is `00000101` and
/// `-1::bit(4)` is `1111`. Without a modifier `bit` defaults to one bit while
/// `varbit` keeps the minimal representation.
pub(super) fn cast_to_bit<'a>(
  value: Datum<'a>,
  to: SqlType,
  type_mod: i32,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let width = bit_width_of(type_mod, to);
  match value {
    Datum::Text(text) => {
      // PostgreSQL accepts a hexadecimal spelling introduced by `x`/`X`, so
      // the common `('x' || md5(...))::bit(64)` idiom expands each digit to
      // four bits before the width rule applies. Surrounding ASCII blanks are
      // ignored before the marker is recognized.
      let trimmed = text.trim_matches(|ch: char| ch.is_ascii_whitespace());
      let hex_bit;
      let (bit_str, from_hex) = if let Some(hex) = trimmed.strip_prefix(['x', 'X']) {
        hex_bit = hex_to_bit(hex).ok_or(Error::InvalidCast(Box::new(CastPairData {
          from: "text",
          to: to.name(),
        })))?;
        (hex_bit.as_str(), true)
      } else {
        (trimmed, false)
      };
      // An empty hexadecimal string is a valid zero-length bit value; empty
      // plain text is not, matching PostgreSQL's `bit` input rules.
      if (!from_hex && bit_str.is_empty())
        || !bit_str.bytes().all(|byte| matches!(byte, b'0' | b'1'))
      {
        return Err(Error::InvalidCast(Box::new(CastPairData {
          from: "text",
          to: to.name(),
        })));
      }
      let rendered = fit_bit_text(bit_str, to, width)?;
      Ok(Datum::Text(ctx.alloc_text_owned(rendered)))
    }
    other => {
      let Datum::Int8(number) = cast_to_integer(other, SqlType::Int8)? else {
        return Err(Error::InvalidCast(Box::new(CastPairData {
          from: type_name(other),
          to: to.name(),
        })));
      };
      let width = match width {
        Some(width) => width,
        None => minimal_bit_width(number),
      };
      Ok(Datum::Text(
        ctx.alloc_text_owned(bit_pattern(number, width)),
      ))
    }
  }
}

/// Expands hexadecimal digits to their most-significant-first bit spelling.
///
/// An empty string is accepted and expands to a zero-length bit value.
fn hex_to_bit(hex: &str) -> Option<String> {
  let mut out = String::with_capacity(hex.len().saturating_mul(4));
  for byte in hex.bytes() {
    let nibble = match byte {
      b'0'..=b'9' => byte - b'0',
      b'a'..=b'f' => byte - b'a' + 10,
      b'A'..=b'F' => byte - b'A' + 10,
      _ => return None,
    };
    for shift in (0..4).rev() {
      out.push(if (nibble >> shift) & 1 == 1 { '1' } else { '0' });
    }
  }
  Some(out)
}

/// Fixed width requested by a `bit`/`varbit` modifier.
fn bit_width_of(type_mod: i32, to: SqlType) -> Option<usize> {
  match type_mod {
    width if width > 0 => Some(width as usize),
    _ if to == SqlType::Bit => Some(1),
    _ => None,
  }
}

/// Applies PostgreSQL's right zero padding and truncation to a bit string.
///
/// Both `bit(n)` and `varbit(n)` drop excess bits on the right, but only
/// `bit(n)` zero-pads a shorter value to the declared width.
fn fit_bit_text(text: &str, to: SqlType, width: Option<usize>) -> Result<String> {
  let Some(width) = width else {
    return Ok(String::from(text));
  };
  let len = text.len();
  if len == width {
    return Ok(String::from(text));
  }
  if len > width {
    return Ok(String::from(&text[..width]));
  }
  if to == SqlType::VarBit {
    return Ok(String::from(text));
  }
  let mut out = String::with_capacity(width);
  out.push_str(text);
  out.extend(repeat_n('0', width - len));
  Ok(out)
}

/// Width of the minimal two's-complement spelling of one integer.
fn minimal_bit_width(value: i64) -> usize {
  if value < 0 {
    64
  } else {
    (64 - (value as u64).leading_zeros()).max(1) as usize
  }
}

/// Renders the low `width` bits of one integer, most significant first.
fn bit_pattern(value: i64, width: usize) -> String {
  let raw = value as u128;
  let width = width.min(128);
  let mut out = String::with_capacity(width);
  for shift in (0..width).rev() {
    out.push(if (raw >> shift) & 1 == 1 { '1' } else { '0' });
  }
  out
}

/// Parses a `bit`/`varbit` text value as an unsigned binary integer.
pub(super) fn cast_bit_to_integer(value: Datum<'_>, to: SqlType) -> Result<Datum<'static>> {
  let Datum::Text(text) = value else {
    return Err(Error::InvalidCast(Box::new(CastPairData {
      from: type_name(value),
      to: to.name(),
    })));
  };
  let mut acc = 0_u128;
  for byte in text.bytes() {
    if !matches!(byte, b'0' | b'1') {
      return Err(Error::InvalidCast(Box::new(CastPairData {
        from: "bit",
        to: to.name(),
      })));
    }
    acc = acc
      .checked_mul(2)
      .and_then(|value| value.checked_add(u128::from(byte == b'1')))
      .ok_or_else(out_of_range)?;
  }
  // A bit string wider than the target cannot be represented.
  if let Some(width) = signed_width(to).or_else(|| unsigned_width(to))
    && u32::try_from(text.len()).is_ok_and(|len| len > width)
  {
    return Err(out_of_range());
  }
  if matches!(
    to,
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Uint128
  ) {
    return unsigned_datum(to, acc);
  }
  // A value exactly as wide as the signed target is a two's-complement
  // pattern, so a set most significant bit yields a negative value.
  let len = u32::try_from(text.len()).ok();
  let value = match signed_width(to) {
    Some(width) if len == Some(width) => {
      if width == 128 {
        acc as i128
      } else if (acc >> (width - 1)) & 1 == 1 {
        (acc | (!0_u128 << width)) as i128
      } else {
        acc as i128
      }
    }
    _ => i128::try_from(acc).map_err(|_| out_of_range())?,
  };
  signed_datum(to, value)
}
