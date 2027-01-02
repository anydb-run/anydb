//! Authoritative `ordkey`-backed order-preserving datum key encoder for `anydb_spi_rel`.

use anydb_spi_type::{Datum, InetAddr, OwnedDatum};
use ordkey::{
  encode_bytes, encode_f32_arr, encode_f64_arr, encode_i8_arr, encode_i16_arr, encode_i32_arr,
  encode_i64_arr, encode_i128_arr, encode_u8_arr, encode_u16_arr, encode_u32_arr, encode_u64_arr,
  encode_u128_arr,
};

use crate::error::{RelErr, RelResult};

const DECIMAL_NEG_INFINITY: u8 = 0x00;
const DECIMAL_INFINITY: u8 = 0xFE;
const DECIMAL_NAN: u8 = 0xFF;
const DECIMAL_MAX_PRECISION: u8 = 81;
const DECIMAL_EXTENDED: u8 = DECIMAL_MAX_PRECISION + 1;
const DIGIT_PER_WORD: usize = 9;
const WORD_BUF_LEN: usize = 9;
const WORD_SIZE: usize = 4;
const WORD_MAX: u32 = 999_999_999;
const DIG_TO_BYTE: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
const TEN_POW: [u32; 10] = [
  1,
  10,
  100,
  1_000,
  10_000,
  100_000,
  1_000_000,
  10_000_000,
  100_000_000,
  1_000_000_000,
];

/// Shared type tags for SPI order-preserving key encoding, aligned with wire datum tags.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum KeyTag {
  /// SQL `NULL`.
  Null = 0,
  /// `bool`.
  Bool = 1,
  /// `i8`.
  Int1 = 2,
  /// `u8`.
  Uint1 = 3,
  /// `i16`.
  Int2 = 4,
  /// `u16`.
  Uint2 = 5,
  /// `i32`.
  Int4 = 6,
  /// `u32`.
  Uint4 = 7,
  /// `i64`.
  Int8 = 8,
  /// `u64`.
  Uint8 = 9,
  /// `i128`.
  Int128 = 10,
  /// `u128`.
  Uint128 = 11,
  /// `f32`.
  Float4 = 12,
  /// `f64`.
  Float8 = 13,
  /// UTF-8 `text`.
  Text = 14,
  /// Binary `bytea`.
  Bytea = 15,
  /// 16-byte `uuid`.
  Uuid = 16,
  /// Microseconds `timestamp`.
  Timestamp = 17,
  /// Days `date`.
  Date = 18,
  /// Microseconds `time`.
  Time = 19,
  /// Microseconds plus east UTC offset `timetz`.
  TimeTz = 20,
  /// Calendar `interval`.
  Interval = 21,
  /// Dense `float4` vector.
  Vector = 22,
  /// 32-bit object identifier.
  Oid = 23,
  /// Binary `jsonb`.
  Jsonb = 24,
  /// Network `inet` or `cidr`.
  Inet = 25,
  /// Arbitrary-precision `numeric`.
  Numeric = 26,
  /// Array (unsupported for order-preserving keys).
  Array = 27,
  /// 6-byte IEEE 802 MAC address.
  MacAddr = 28,
  /// 8-byte extended MAC address.
  MacAddr8 = 29,
  /// Variable-length `bit` / `varbit`.
  Bit = 30,
  /// Full-text `tsvector` (unsupported for B-tree order-preserving keys).
  TsVector = 31,
  /// Full-text `tsquery` (unsupported for B-tree order-preserving keys).
  TsQuery = 32,
  /// 16-byte fixed-width binary hash.
  Hash16 = 33,
  /// 32-byte fixed-width binary hash.
  Hash32 = 34,
}

/// Encodes borrowed index key datums in authoritative order-preserving byte order.
///
/// # Errors
///
/// Returns [`RelErr::TypeMismatch`] for unsupported key types (`Array`, `TsVector`, `TsQuery`),
/// malformed `Numeric`/`Inet` payloads, non-finite vector elements, or vector dimensions exceeding `u32::MAX`.
pub fn try_encode_spi_key_col(col_li: &[Datum<'_>], out: &mut Vec<u8>) -> RelResult<()> {
  for &datum in col_li {
    encode_spi_datum_ord(datum, out)?;
  }
  Ok(())
}

/// Encodes owned index key datums in authoritative order-preserving byte order.
pub fn try_encode_spi_owned_key_col(col_li: &[OwnedDatum], out: &mut Vec<u8>) -> RelResult<()> {
  for datum in col_li {
    encode_spi_datum_ord(datum.as_datum(), out)?;
  }
  Ok(())
}

/// Appends canonical PostgreSQL `inet` comparison bytes:
/// `family (0=V4, 1=V6) || masked_network || prefix (1B) || addr`.
pub fn encode_inet_ord(addr: InetAddr, out: &mut Vec<u8>) -> RelResult<()> {
  match addr {
    InetAddr::V4 { addr, prefix } => {
      if prefix > 32 {
        return Err(RelErr::TypeMismatch(Box::from("ipv4 prefix exceeds 32")));
      }
      let mask = if prefix == 0 {
        0_u32
      } else {
        !0_u32 << (32 - prefix)
      };
      let masked = (u32::from_be_bytes(addr) & mask).to_be_bytes();
      out.reserve(10);
      out.push(0);
      out.extend_from_slice(&masked);
      out.push(prefix);
      out.extend_from_slice(&addr);
    }
    InetAddr::V6 { addr, prefix } => {
      if prefix > 128 {
        return Err(RelErr::TypeMismatch(Box::from("ipv6 prefix exceeds 128")));
      }
      let mask = if prefix == 0 {
        0_u128
      } else {
        !0_u128 << (128 - prefix)
      };
      let masked = (u128::from_be_bytes(addr) & mask).to_be_bytes();
      out.reserve(34);
      out.push(1);
      out.extend_from_slice(&masked);
      out.push(prefix);
      out.extend_from_slice(&addr);
    }
  }
  Ok(())
}

/// Encodes an encoded `anydb_spi_type::DecimalRef` payload into its canonical
/// order-preserving binary key (`-Infinity < negative < zero < positive < Infinity < NaN`).
pub fn encode_decimal_ord(raw: &[u8], out: &mut Vec<u8>) -> RelResult<()> {
  match raw {
    [DECIMAL_NEG_INFINITY] => {
      out.push(0x00);
      Ok(())
    }
    [DECIMAL_INFINITY] => {
      out.push(0x04);
      Ok(())
    }
    [DECIMAL_NAN] => {
      out.push(0x05);
      Ok(())
    }
    [DECIMAL_EXTENDED, rest @ ..] => encode_extended_numeric_ord(rest, out),
    _ => encode_compact_numeric_ord(raw, out),
  }
}

/// Encodes one borrowed [`Datum`] in authoritative order-preserving byte order.
pub fn encode_spi_datum_ord(datum: Datum<'_>, out: &mut Vec<u8>) -> RelResult<()> {
  match datum {
    Datum::Null => out.push(KeyTag::Null as u8),
    Datum::Bool(v) => {
      out.push(KeyTag::Bool as u8);
      out.push(u8::from(v));
    }
    Datum::Int1(v) => {
      out.push(KeyTag::Int1 as u8);
      out.extend_from_slice(&encode_i8_arr(v));
    }
    Datum::Uint1(v) => {
      out.push(KeyTag::Uint1 as u8);
      out.extend_from_slice(&encode_u8_arr(v));
    }
    Datum::Int2(v) => {
      out.push(KeyTag::Int2 as u8);
      out.extend_from_slice(&encode_i16_arr(v));
    }
    Datum::Uint2(v) => {
      out.push(KeyTag::Uint2 as u8);
      out.extend_from_slice(&encode_u16_arr(v));
    }
    Datum::Int4(v) => {
      out.push(KeyTag::Int4 as u8);
      out.extend_from_slice(&encode_i32_arr(v));
    }
    Datum::Uint4(v) => {
      out.push(KeyTag::Uint4 as u8);
      out.extend_from_slice(&encode_u32_arr(v));
    }
    Datum::Int8(v) => {
      out.push(KeyTag::Int8 as u8);
      out.extend_from_slice(&encode_i64_arr(v));
    }
    Datum::Uint8(v) => {
      out.push(KeyTag::Uint8 as u8);
      out.extend_from_slice(&encode_u64_arr(v));
    }
    Datum::Int128(v) => {
      out.push(KeyTag::Int128 as u8);
      out.extend_from_slice(&encode_i128_arr(v.get()));
    }
    Datum::Uint128(v) => {
      out.push(KeyTag::Uint128 as u8);
      out.extend_from_slice(&encode_u128_arr(v.get()));
    }
    Datum::Float4(v) => {
      out.push(KeyTag::Float4 as u8);
      out.extend_from_slice(&encode_f32_arr(v));
    }
    Datum::Float8(v) => {
      out.push(KeyTag::Float8 as u8);
      out.extend_from_slice(&encode_f64_arr(v));
    }
    Datum::Text(v) => {
      out.push(KeyTag::Text as u8);
      encode_bytes(v.as_bytes(), out);
    }
    Datum::Bytea(v) => {
      out.push(KeyTag::Bytea as u8);
      encode_bytes(v, out);
    }
    Datum::Uuid(v) => {
      out.push(KeyTag::Uuid as u8);
      out.extend_from_slice(&v.0);
    }
    Datum::Hash16(v) => {
      out.push(KeyTag::Hash16 as u8);
      out.extend_from_slice(v.as_bytes());
    }
    Datum::Hash32(v) => {
      out.push(KeyTag::Hash32 as u8);
      out.extend_from_slice(v);
    }
    Datum::Timestamp(v) => {
      out.push(KeyTag::Timestamp as u8);
      out.extend_from_slice(&encode_i64_arr(v));
    }
    Datum::Date(v) => {
      out.push(KeyTag::Date as u8);
      out.extend_from_slice(&encode_i32_arr(v));
    }
    Datum::Time(v) => {
      out.push(KeyTag::Time as u8);
      out.extend_from_slice(&encode_i64_arr(v));
    }
    Datum::TimeTz(v, off) => {
      out.push(KeyTag::TimeTz as u8);
      out.extend_from_slice(&encode_i64_arr(v));
      out.extend_from_slice(&encode_i32_arr(off));
    }
    Datum::Interval(v) => {
      out.push(KeyTag::Interval as u8);
      out.extend_from_slice(&encode_i32_arr(v.month));
      out.extend_from_slice(&encode_i32_arr(v.day));
      out.extend_from_slice(&encode_i64_arr(v.micro));
    }
    Datum::Vector(v) => {
      encode_vector_ord(v, out)?;
    }
    Datum::Oid(v) => {
      out.push(KeyTag::Oid as u8);
      out.extend_from_slice(&encode_u32_arr(v));
    }
    Datum::Jsonb(v) => {
      out.push(KeyTag::Jsonb as u8);
      encode_bytes(v.as_bytes(), out);
    }
    Datum::Inet(v) => {
      out.push(KeyTag::Inet as u8);
      encode_inet_ord(v, out)?;
    }
    Datum::Numeric(v) => {
      out.push(KeyTag::Numeric as u8);
      encode_decimal_ord(v.as_bytes(), out)?;
    }
    Datum::Array(_) => {
      return Err(RelErr::TypeMismatch(Box::from(
        "unsupported index key datum type: array",
      )));
    }
    Datum::MacAddr(v) => {
      out.push(KeyTag::MacAddr as u8);
      out.extend_from_slice(&v);
    }
    Datum::MacAddr8(v) => {
      out.push(KeyTag::MacAddr8 as u8);
      out.extend_from_slice(&v);
    }
    Datum::Bit(v) => {
      out.push(KeyTag::Bit as u8);
      encode_bytes(v.payload(), out);
      out.extend_from_slice(&encode_u64_arr(v.bit_len()));
    }
    Datum::TsVector(_) => {
      return Err(RelErr::TypeMismatch(Box::from(
        "unsupported index key datum type: tsvector",
      )));
    }
    Datum::TsQuery(_) => {
      return Err(RelErr::TypeMismatch(Box::from(
        "unsupported index key datum type: tsquery",
      )));
    }
  }
  Ok(())
}

fn encode_vector_ord(vec: &[f32], out: &mut Vec<u8>) -> RelResult<()> {
  if u32::try_from(vec.len()).is_err() {
    return Err(RelErr::TypeMismatch(Box::from(
      "vector dimension exceeds u32::MAX",
    )));
  }
  for &elem in vec {
    if !elem.is_finite() {
      return Err(RelErr::TypeMismatch(Box::from(
        "vector element is not finite",
      )));
    }
  }
  out.push(KeyTag::Vector as u8);
  let mut order_buf = Vec::with_capacity(vec.len() * 4);
  for &elem in vec {
    let canonical = if elem == 0.0 { 0.0_f32 } else { elem };
    order_buf.extend_from_slice(&encode_f32_arr(canonical));
  }
  encode_bytes(&order_buf, out);
  out.reserve(vec.len() * 4);
  for &elem in vec {
    let canonical = if elem == 0.0 { 0.0_f32 } else { elem };
    out.extend_from_slice(&canonical.to_le_bytes());
  }
  Ok(())
}

fn encode_extended_numeric_ord(rest: &[u8], out: &mut Vec<u8>) -> RelResult<()> {
  let mut len = 0_u64;
  let mut used = 0_usize;
  let mut shift = 0_u32;
  loop {
    let &byte = rest
      .get(used)
      .ok_or_else(|| RelErr::TypeMismatch(Box::from("invalid decimal varint")))?;
    if used > 0 && byte == 0 {
      return Err(RelErr::TypeMismatch(Box::from("overlong decimal varint")));
    }
    if shift == 63 && byte > 1 {
      return Err(RelErr::TypeMismatch(Box::from("decimal varint overflow")));
    }
    used += 1;
    len |= u64::from(byte & 0x7F) << shift;
    if byte & 0x80 == 0 {
      break;
    }
    shift += 7;
    if shift >= 64 {
      return Err(RelErr::TypeMismatch(Box::from("invalid decimal varint")));
    }
  }
  let len =
    usize::try_from(len).map_err(|_| RelErr::TypeMismatch(Box::from("invalid decimal length")))?;
  if used.checked_add(len) != Some(rest.len()) {
    return Err(RelErr::TypeMismatch(Box::from("invalid decimal length")));
  }
  let text = rest
    .get(used..)
    .ok_or_else(|| RelErr::TypeMismatch(Box::from("invalid decimal text")))?;
  let (negative, body) = match text.split_first() {
    Some((b'-', tail)) => (true, tail),
    _ => (false, text),
  };
  let (int_digits, frac_digits) = match body.iter().position(|b| *b == b'.') {
    Some(dot) => (&body[..dot], &body[dot + 1..]),
    None => (body, &[][..]),
  };
  if int_digits.is_empty()
    || !int_digits.iter().all(u8::is_ascii_digit)
    || !frac_digits.iter().all(u8::is_ascii_digit)
  {
    return Err(RelErr::TypeMismatch(Box::from("invalid decimal text")));
  }
  emit_normalized_decimal_key(negative, int_digits, frac_digits, out)
}

fn encode_compact_numeric_ord(raw: &[u8], out: &mut Vec<u8>) -> RelResult<()> {
  let (&precision, tail) = raw
    .split_first()
    .ok_or_else(|| RelErr::TypeMismatch(Box::from("empty decimal payload")))?;
  let (&fraction, payload) = tail
    .split_first()
    .ok_or_else(|| RelErr::TypeMismatch(Box::from("truncated decimal payload")))?;
  if precision == 0 || precision > DECIMAL_MAX_PRECISION || fraction > precision {
    return Err(RelErr::TypeMismatch(Box::from("invalid decimal header")));
  }
  let int_cnt = usize::from(precision - fraction);
  let frac_cnt = usize::from(fraction);
  if int_cnt.div_ceil(DIGIT_PER_WORD) + frac_cnt.div_ceil(DIGIT_PER_WORD) > WORD_BUF_LEN {
    return Err(RelErr::TypeMismatch(Box::from("invalid decimal words")));
  }
  let (int_word, int_left) = (int_cnt / DIGIT_PER_WORD, int_cnt % DIGIT_PER_WORD);
  let (frac_word, frac_left) = (frac_cnt / DIGIT_PER_WORD, frac_cnt % DIGIT_PER_WORD);
  let expected_payload =
    int_word * WORD_SIZE + DIG_TO_BYTE[int_left] + frac_word * WORD_SIZE + DIG_TO_BYTE[frac_left];
  if expected_payload == 0 || payload.len() != expected_payload {
    return Err(RelErr::TypeMismatch(Box::from("invalid decimal payload")));
  }
  let negative = payload[0] & 0x80 == 0;
  let mask = if negative { u32::MAX } else { 0 };
  let mut digits = [b'0'; DECIMAL_MAX_PRECISION as usize];
  let mut len = 0_usize;
  let mut cursor = 0_usize;
  let mut first = true;

  if int_left > 0 {
    let val = read_dec_word(payload, &mut cursor, DIG_TO_BYTE[int_left], &mut first)? ^ mask;
    if val >= TEN_POW[int_left] {
      return Err(RelErr::TypeMismatch(Box::from("invalid decimal digit")));
    }
    push_dec_digits(&mut digits, &mut len, val, int_left)?;
  }
  for _ in 0..int_word {
    let val = read_dec_word(payload, &mut cursor, WORD_SIZE, &mut first)? ^ mask;
    if val > WORD_MAX {
      return Err(RelErr::TypeMismatch(Box::from("invalid decimal word")));
    }
    push_dec_digits(&mut digits, &mut len, val, DIGIT_PER_WORD)?;
  }
  for _ in 0..frac_word {
    let val = read_dec_word(payload, &mut cursor, WORD_SIZE, &mut first)? ^ mask;
    if val > WORD_MAX {
      return Err(RelErr::TypeMismatch(Box::from("invalid decimal word")));
    }
    push_dec_digits(&mut digits, &mut len, val, DIGIT_PER_WORD)?;
  }
  if frac_left > 0 {
    let val = read_dec_word(payload, &mut cursor, DIG_TO_BYTE[frac_left], &mut first)? ^ mask;
    if val
      .checked_mul(TEN_POW[DIGIT_PER_WORD - frac_left])
      .is_none_or(|scaled| scaled > WORD_MAX)
    {
      return Err(RelErr::TypeMismatch(Box::from("invalid decimal digit")));
    }
    push_dec_digits(&mut digits, &mut len, val, frac_left)?;
  }
  emit_normalized_decimal_key(negative, &digits[..int_cnt], &digits[int_cnt..len], out)
}

fn emit_normalized_decimal_key(
  negative: bool,
  int_digits: &[u8],
  frac_digits: &[u8],
  out: &mut Vec<u8>,
) -> RelResult<()> {
  let (exponent, trimmed_int, trimmed_frac) =
    if let Some(idx) = int_digits.iter().position(|d| *d != b'0') {
      let exp = i64::try_from(int_digits.len() - idx)
        .map_err(|_| RelErr::TypeMismatch(Box::from("numeric exponent overflow")))?;
      (exp, &int_digits[idx..], frac_digits)
    } else if let Some(idx) = frac_digits.iter().position(|d| *d != b'0') {
      let neg_idx = i64::try_from(idx)
        .map_err(|_| RelErr::TypeMismatch(Box::from("numeric exponent overflow")))?;
      (-neg_idx, &[][..], &frac_digits[idx..])
    } else {
      out.push(0x02);
      return Ok(());
    };

  let mut frac_end = trimmed_frac.len();
  while frac_end > 0 && trimmed_frac[frac_end - 1] == b'0' {
    frac_end -= 1;
  }
  let mut int_end = trimmed_int.len();
  if frac_end == 0 {
    while int_end > 1 && trimmed_int[int_end - 1] == b'0' {
      int_end -= 1;
    }
  }

  out.push(if negative { 0x01 } else { 0x03 });
  let body_start = out.len();
  out.extend_from_slice(&encode_i64_arr(exponent));
  out.extend_from_slice(&trimmed_int[..int_end]);
  out.extend_from_slice(&trimmed_frac[..frac_end]);
  out.push(0);
  if negative {
    for b in &mut out[body_start..] {
      *b = !*b;
    }
  }
  Ok(())
}

fn read_dec_word(raw: &[u8], cursor: &mut usize, size: usize, first: &mut bool) -> RelResult<u32> {
  if size == 0 {
    return Err(RelErr::TypeMismatch(Box::from("invalid decimal word size")));
  }
  let end = cursor
    .checked_add(size)
    .ok_or_else(|| RelErr::TypeMismatch(Box::from("decimal word offset overflow")))?;
  let buf = raw
    .get(*cursor..end)
    .ok_or_else(|| RelErr::TypeMismatch(Box::from("truncated decimal payload")))?;
  *cursor = end;
  let mut head = buf[0];
  if *first {
    head ^= 0x80;
    *first = false;
  }
  let value = match size {
    1 => i32::from(head as i8) as u32,
    2 => ((i32::from(head as i8) << 8) + i32::from(buf[1])) as u32,
    3 => {
      if head & 0x80 != 0 {
        0xFF00_0000 | (u32::from(head) << 16) | (u32::from(buf[1]) << 8) | u32::from(buf[2])
      } else {
        (u32::from(head) << 16) | (u32::from(buf[1]) << 8) | u32::from(buf[2])
      }
    }
    4 => {
      ((i32::from(head as i8) << 24)
        + (i32::from(buf[1]) << 16)
        + (i32::from(buf[2]) << 8)
        + i32::from(buf[3])) as u32
    }
    _ => {
      return Err(RelErr::TypeMismatch(Box::from(
        "invalid decimal word width",
      )));
    }
  };
  Ok(value)
}

fn push_dec_digits(buf: &mut [u8], len: &mut usize, mut val: u32, width: usize) -> RelResult<()> {
  if *len + width > buf.len() {
    return Err(RelErr::TypeMismatch(Box::from("decimal digit overflow")));
  }
  for idx in (0..width).rev() {
    buf[*len + idx] = b'0' + (val % 10) as u8;
    val /= 10;
  }
  *len += width;
  Ok(())
}
