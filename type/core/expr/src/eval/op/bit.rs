//! `bit`/`varbit` casting and native bitwise operations.

use anydb_base::{BitRef, Datum, encode_bit_wire};
use anydb_spi_type::SqlType;

use super::{super::EvalCtx, *};
use crate::{
  error::{CastPairData, Error, Result, TypeMismatchData},
  ir::BinaryOp,
};

/// Casts a value to native `Datum::Bit` representation.
///
/// Integer sources are reduced to their two's-complement low `n` bits, so
/// `5::bit(8)` is `00000101` and `-1::bit(4)` is `1111`. Without a modifier
/// `bit` defaults to one bit while `varbit` keeps the minimal representation.
pub(super) fn cast_to_bit<'a>(
  value: Datum<'a>,
  to: SqlType,
  type_mod: i32,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let width = bit_width_of(type_mod, to);
  match value {
    Datum::Bit(bit_view) => {
      let unchanged = width.is_none()
        || width.is_some_and(|w| bit_view.bit_len() == w as u64)
        || (to == SqlType::VarBit && width.is_some_and(|w| bit_view.bit_len() <= w as u64));
      if unchanged {
        return Ok(Datum::Bit(bit_view));
      }
      let (bit_cnt, packed) = fit_bit_bytes(bit_view.bit_len(), bit_view.payload(), to, width)?;
      encode_and_alloc(bit_cnt, &packed, to, type_name(value), ctx)
    }
    Datum::Text(text) => {
      // PostgreSQL accepts a hexadecimal spelling introduced by `x`/`X`, so
      // the common `('x' || md5(...))::bit(64)` idiom expands each digit to
      // four bits before the width rule applies. Surrounding ASCII blanks are
      // ignored before the marker is recognized.
      let trimmed = text.trim_matches(|ch: char| ch.is_ascii_whitespace());
      let (bit_cnt, packed) = if let Some(hex) = trimmed.strip_prefix(['x', 'X']) {
        parse_hex_bits(hex).ok_or(Error::InvalidCast(Box::new(CastPairData {
          from: "text",
          to: to.name(),
        })))?
      } else {
        // An empty hexadecimal string is a valid zero-length bit value; empty
        // plain text is not, matching PostgreSQL's `bit` input rules.
        if trimmed.is_empty() {
          return Err(Error::InvalidCast(Box::new(CastPairData {
            from: "text",
            to: to.name(),
          })));
        }
        parse_bin_bits(trimmed).ok_or(Error::InvalidCast(Box::new(CastPairData {
          from: "text",
          to: to.name(),
        })))?
      };
      let (fit_cnt, fit_packed) = fit_bit_bytes(bit_cnt, &packed, to, width)?;
      encode_and_alloc(fit_cnt, &fit_packed, to, "text", ctx)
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
      let (bit_cnt, packed) = int_to_bit_bytes(number, width).ok_or_else(out_of_range)?;
      encode_and_alloc(bit_cnt, &packed, to, type_name(other), ctx)
    }
  }
}

/// Encodes `bit_cnt` + `packed` and allocates the wire buffer into `ctx`.
fn encode_and_alloc<'a>(
  bit_cnt: u64,
  packed: &[u8],
  to: SqlType,
  from: &'static str,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let wire = encode_bit_wire(bit_cnt, packed).map_err(|_| {
    Error::InvalidCast(Box::new(CastPairData {
      from,
      to: to.name(),
    }))
  })?;
  Ok(Datum::Bit(ctx.alloc_bit_owned(wire)?))
}

/// Packs ASCII `'0'`/`'1'` text into MSB-first bytes.
fn parse_bin_bits(bits: &str) -> Option<(u64, Vec<u8>)> {
  let bit_cnt = u64::try_from(bits.len()).ok()?;
  let mut packed = vec![0_u8; bits.len().div_ceil(8)];
  for (idx, byte) in bits.bytes().enumerate() {
    match byte {
      b'0' => {}
      b'1' => packed[idx / 8] |= 1_u8 << (7 - (idx % 8)),
      _ => return None,
    }
  }
  Some((bit_cnt, packed))
}

/// Packs hexadecimal digits into MSB-first bytes.
///
/// An empty string is accepted and expands to a zero-length bit value.
fn parse_hex_bits(hex: &str) -> Option<(u64, Vec<u8>)> {
  let bit_cnt = u64::try_from(hex.len().checked_mul(4)?).ok()?;
  let mut packed = vec![0_u8; hex.len().div_ceil(2)];
  for (idx, byte) in hex.bytes().enumerate() {
    let nibble = match byte {
      b'0'..=b'9' => byte - b'0',
      b'a'..=b'f' => byte - b'a' + 10,
      b'A'..=b'F' => byte - b'A' + 10,
      _ => return None,
    };
    if idx % 2 == 0 {
      packed[idx / 2] |= nibble << 4;
    } else {
      packed[idx / 2] |= nibble;
    }
  }
  Some((bit_cnt, packed))
}

/// Fixed width requested by a `bit`/`varbit` modifier.
fn bit_width_of(type_mod: i32, to: SqlType) -> Option<usize> {
  match type_mod {
    width if width > 0 => Some(width as usize),
    _ if to == SqlType::Bit => Some(1),
    _ => None,
  }
}

/// Clears unused low trailing padding bits in the last payload byte.
#[inline]
fn mask_trailing_bits(bit_cnt: u64, packed: &mut [u8]) {
  let rem = (bit_cnt % 8) as u32;
  if rem != 0
    && let Some(last) = packed.last_mut()
  {
    *last &= !((1_u8 << (8 - rem)) - 1);
  }
}

/// Applies PostgreSQL's right zero padding and truncation to a bit payload.
///
/// Both `bit(n)` and `varbit(n)` drop excess bits on the right, but only
/// `bit(n)` zero-pads a shorter value to the declared width.
fn fit_bit_bytes(
  bit_cnt: u64,
  payload: &[u8],
  to: SqlType,
  width: Option<usize>,
) -> Result<(u64, Vec<u8>)> {
  let Some(width) = width else {
    return Ok((bit_cnt, payload.to_vec()));
  };
  let target = width as u64;
  if bit_cnt == target {
    return Ok((bit_cnt, payload.to_vec()));
  }
  let target_bytes = width.div_ceil(8);
  if bit_cnt > target {
    let mut out = payload[..target_bytes].to_vec();
    mask_trailing_bits(target, &mut out);
    return Ok((target, out));
  }
  if to == SqlType::VarBit {
    return Ok((bit_cnt, payload.to_vec()));
  }
  let mut out = vec![0_u8; target_bytes];
  out[..payload.len()].copy_from_slice(payload);
  Ok((target, out))
}

/// Width of the minimal two's-complement spelling of one integer.
fn minimal_bit_width(value: i64) -> usize {
  if value < 0 {
    64
  } else {
    (64 - (value as u64).leading_zeros()).max(1) as usize
  }
}

/// Maximum bit width supported by integer-to-bit casts (1 MiB payload).
const MAX_INT_BIT_WIDTH: usize = 8 * 1024 * 1024;

/// Encodes `value` into `width` MSB-first two's-complement bits, sign-extending
/// when `width > 64`.
fn int_to_bit_bytes(value: i64, width: usize) -> Option<(u64, Vec<u8>)> {
  if width > MAX_INT_BIT_WIDTH {
    return None;
  }
  let bit_cnt = u64::try_from(width).ok()?;
  let byte_len = width.div_ceil(8);
  let fill = if value < 0 { 0xFF_u8 } else { 0x00_u8 };
  let mut packed = vec![fill; byte_len];
  mask_trailing_bits(bit_cnt, &mut packed);
  let raw = value as u64;
  for bit_from_lsb in 0..width.min(64) {
    let idx = width - 1 - bit_from_lsb;
    let mask = 1_u8 << (7 - (idx % 8));
    if (raw >> bit_from_lsb) & 1 == 1 {
      packed[idx / 8] |= mask;
    } else {
      packed[idx / 8] &= !mask;
    }
  }
  Some((bit_cnt, packed))
}

/// Parses a `bit`/`varbit` value as an unsigned or two's-complement integer.
pub(super) fn cast_bit_to_integer(value: Datum<'_>, to: SqlType) -> Result<Datum<'static>> {
  let (bit_len, acc) = match value {
    Datum::Bit(bit_view) => {
      let bit_len = bit_view.bit_len();
      if let Some(width) = signed_width(to).or_else(|| unsigned_width(to))
        && bit_len > u64::from(width)
      {
        return Err(out_of_range());
      }
      if bit_len > 128 {
        return Err(out_of_range());
      }
      let mut acc = 0_u128;
      for idx in 0..bit_len {
        acc = (acc << 1) | u128::from(bit_view.bit_at(idx) == Some(true));
      }
      (usize::try_from(bit_len).map_err(|_| out_of_range())?, acc)
    }
    Datum::Text(text) => {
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
      if let Some(width) = signed_width(to).or_else(|| unsigned_width(to))
        && u32::try_from(text.len()).is_ok_and(|len| len > width)
      {
        return Err(out_of_range());
      }
      (text.len(), acc)
    }
    other => {
      return Err(Error::InvalidCast(Box::new(CastPairData {
        from: type_name(other),
        to: to.name(),
      })));
    }
  };
  if matches!(
    to,
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Uint128
  ) {
    return unsigned_datum(to, acc);
  }
  // A value exactly as wide as the signed target is a two's-complement
  // pattern, so a set most significant bit yields a negative value.
  let len = u32::try_from(bit_len).ok();
  let number = match signed_width(to) {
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
  signed_datum(to, number)
}

/// Evaluates unary bitwise `~` on a `bit` / `varbit` value.
pub(crate) fn bit_not_datum<'a>(value: BitRef<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let bit_len = value.bit_len();
  let mut out: Vec<u8> = value.payload().iter().map(|&b| !b).collect();
  mask_trailing_bits(bit_len, &mut out);
  let wire = encode_bit_wire(bit_len, &out).map_err(|_| out_of_range())?;
  Ok(Datum::Bit(ctx.alloc_bit_owned(wire)?))
}

/// Evaluates `bit || bit` concatenation.
pub(crate) fn bit_concat<'a>(
  left: BitRef<'a>,
  right: BitRef<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let l_len = left.bit_len();
  let r_len = right.bit_len();
  let total = l_len.checked_add(r_len).ok_or_else(out_of_range)?;
  let total_bytes = usize::try_from(total.div_ceil(8)).map_err(|_| out_of_range())?;
  let mut packed = vec![0_u8; total_bytes];
  let l_payload = left.payload();
  packed[..l_payload.len()].copy_from_slice(l_payload);
  let bit_off = (l_len % 8) as u32;
  let dst_base = usize::try_from(l_len / 8).map_err(|_| out_of_range())?;
  let r_payload = right.payload();
  if bit_off == 0 {
    packed[dst_base..dst_base + r_payload.len()].copy_from_slice(r_payload);
  } else {
    for (idx, &byte) in r_payload.iter().enumerate() {
      packed[dst_base + idx] |= byte >> bit_off;
      if let Some(next) = packed.get_mut(dst_base + idx + 1) {
        *next |= byte << (8 - bit_off);
      }
    }
  }
  let wire = encode_bit_wire(total, &packed).map_err(|_| out_of_range())?;
  Ok(Datum::Bit(ctx.alloc_bit_owned(wire)?))
}

/// Evaluates `&`, `|`, `#`, `<<`, `>>` on `Datum::Bit` operands.
pub(crate) fn bit_binary<'a>(
  op: BinaryOp,
  left: Datum<'a>,
  right: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Option<Datum<'a>>> {
  match (op, left, right) {
    (BinaryOp::BitAnd | BinaryOp::BitOr | BinaryOp::BitXor, Datum::Bit(l), Datum::Bit(r)) => {
      if l.bit_len() != r.bit_len() {
        return Err(Error::InvalidArgument(
          "cannot operate on bit strings of different sizes",
        ));
      }
      let l_payload = l.payload();
      let r_payload = r.payload();
      let mut out = Vec::with_capacity(l_payload.len());
      for (&lb, &rb) in l_payload.iter().zip(r_payload.iter()) {
        out.push(match op {
          BinaryOp::BitAnd => lb & rb,
          BinaryOp::BitOr => lb | rb,
          _ => lb ^ rb,
        });
      }
      let wire = encode_bit_wire(l.bit_len(), &out).map_err(|_| out_of_range())?;
      Ok(Some(Datum::Bit(ctx.alloc_bit_owned(wire)?)))
    }
    (BinaryOp::Shl | BinaryOp::Shr, Datum::Bit(l), r) if is_integer(r) => {
      bit_shift(op, l, r, ctx).map(Some)
    }
    _ => Ok(None),
  }
}

/// Bit-length-preserving shift for `bit` / `varbit`.
fn bit_shift<'a>(
  mut op: BinaryOp,
  left: BitRef<'a>,
  right: Datum<'_>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let shift: u128 = if let Some(value) = unsigned_value(right) {
    value
  } else {
    let count = signed_value(right).ok_or(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "integer",
      actual: type_name(right),
    })))?;
    if count < 0 {
      op = if op == BinaryOp::Shl {
        BinaryOp::Shr
      } else {
        BinaryOp::Shl
      };
    }
    count.unsigned_abs()
  };
  let bit_len = left.bit_len();
  if shift == 0 || bit_len == 0 {
    return Ok(Datum::Bit(left));
  }
  let src = left.payload();
  let byte_len = src.len();
  let mut out = vec![0_u8; byte_len];
  if shift < u128::from(bit_len) {
    let shift_usize = shift as usize;
    let byte_shift = shift_usize / 8;
    let bit_shift = (shift_usize % 8) as u32;
    if op == BinaryOp::Shl {
      for (idx, dst) in out.iter_mut().enumerate() {
        let src_idx = idx + byte_shift;
        if src_idx < byte_len {
          let hi = src[src_idx] << bit_shift;
          let lo = if bit_shift == 0 {
            0
          } else {
            src.get(src_idx + 1).copied().unwrap_or(0) >> (8 - bit_shift)
          };
          *dst = hi | lo;
        }
      }
    } else {
      for (idx, dst) in out.iter_mut().enumerate().skip(byte_shift) {
        let src_idx = idx - byte_shift;
        let lo = src[src_idx] >> bit_shift;
        let hi = if bit_shift != 0 && src_idx > 0 {
          src[src_idx - 1] << (8 - bit_shift)
        } else {
          0
        };
        *dst = hi | lo;
      }
    }
    mask_trailing_bits(bit_len, &mut out);
  }
  let wire = encode_bit_wire(bit_len, &out).map_err(|_| out_of_range())?;
  Ok(Datum::Bit(ctx.alloc_bit_owned(wire)?))
}
