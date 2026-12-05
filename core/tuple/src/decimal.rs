//! TiKV 9 `MyDecimal` wire codec and PostgreSQL `numeric` key ordering.
//!
//! The binary payload is `precision(1) | fraction(1) | words`. A word holds up
//! to nine decimal digits in big-endian order, and the high bit of the first
//! payload byte records the sign. Negative values complement every word before
//! the first byte flips its high bit, exactly like `tidb_query_datatype`'s
//! `DecimalEncoder::write_decimal` and `DecimalDecoder::read_decimal`.
//!
//! Decoding sign-extends one-, two- and three-byte words before applying the
//! complement mask, which is the part `read_word` in TiKV performs with
//! `i8`/`i32` casts.

use core::str::from_utf8;

use anydb_base::SqlDecimal;

use crate::{
  error::{Error, Result},
  key_codec::TupleBuf,
};

/// Largest precision the TiKV nine-word buffer can represent.
pub const DECIMAL_MAX_PRECISION: u8 = 81;
/// Largest fractional digit count a MySQL `DECIMAL` column accepts.
pub const DECIMAL_MAX_FRACTION: u8 = 30;
/// Width of the `precision | fraction` header.
pub const DECIMAL_HEAD_LEN: usize = 2;
/// Decimal digits stored in one word.
pub const DIGITS_PER_WORD: usize = 9;
/// Width of one word.
pub const WORD_SIZE: usize = 4;
/// Largest value one full word can carry.
pub const WORD_MAX: u32 = 999_999_999;

/// Bytes needed for `0..=9` leading digits.
const DIG_2_BYTES: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
/// Powers of ten used by the word validators.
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

/// A validated borrowed `MyDecimal` payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecimalRef<'a> {
  raw: &'a [u8],
  precision: u8,
  fraction: u8,
}

impl<'a> DecimalRef<'a> {
  /// Validates one complete `MyDecimal` payload.
  pub fn new(raw: &'a [u8]) -> Result<Self> {
    let (precision, fraction, len) = header(raw)?;
    if len != raw.len() {
      return Err(Error::Decimal);
    }
    Ok(Self {
      raw,
      precision,
      fraction,
    })
  }

  /// Total decimal digit count.
  #[inline]
  pub const fn precision(&self) -> u8 {
    self.precision
  }

  /// Fractional digit count.
  #[inline]
  pub const fn fraction(&self) -> u8 {
    self.fraction
  }

  /// Whether the payload stores a negative value.
  pub fn is_negative(&self) -> bool {
    self.payload()[0] & 0x80 == 0
  }

  /// Borrowed payload after the header.
  #[inline]
  fn payload(&self) -> &'a [u8] {
    &self.raw[DECIMAL_HEAD_LEN..]
  }

  /// Writes the canonical plain decimal text without an exponent.
  pub fn write_text(&self, out: &mut Vec<u8>) -> Result<()> {
    let payload = self.payload();
    let mask = if payload[0] & 0x80 != 0 { 0 } else { u32::MAX };
    let negative = mask != 0;
    let int_cnt = usize::from(self.precision - self.fraction);
    let frac_cnt = usize::from(self.fraction);
    let (int_word, int_left) = split_word_cnt(int_cnt);
    let (frac_word, frac_left) = split_word_cnt(frac_cnt);
    let mut cursor = 0_usize;
    let mut first = true;

    let mut int_buf = [b'0'; DECIMAL_MAX_PRECISION as usize];
    let mut int_len = 0_usize;
    if int_left > 0 {
      let value = read_word(payload, &mut cursor, DIG_2_BYTES[int_left], &mut first)? ^ mask;
      if value >= TEN_POW[int_left + 1] {
        return Err(Error::Decimal);
      }
      push_digit_li(&mut int_buf, &mut int_len, value, int_left)?;
    }
    for _ in 0..int_word {
      let value = read_word(payload, &mut cursor, WORD_SIZE, &mut first)? ^ mask;
      if value > WORD_MAX {
        return Err(Error::Decimal);
      }
      push_digit_li(&mut int_buf, &mut int_len, value, DIGITS_PER_WORD)?;
    }

    let mut frac_buf = [b'0'; DECIMAL_MAX_PRECISION as usize];
    let mut frac_len = 0_usize;
    for _ in 0..frac_word {
      let value = read_word(payload, &mut cursor, WORD_SIZE, &mut first)? ^ mask;
      if value > WORD_MAX {
        return Err(Error::Decimal);
      }
      push_digit_li(&mut frac_buf, &mut frac_len, value, DIGITS_PER_WORD)?;
    }
    if frac_left > 0 {
      let value = read_word(payload, &mut cursor, DIG_2_BYTES[frac_left], &mut first)? ^ mask;
      if value
        .checked_mul(TEN_POW[DIGITS_PER_WORD - frac_left])
        .is_none_or(|scaled| scaled > WORD_MAX)
      {
        return Err(Error::Decimal);
      }
      push_digit_li(&mut frac_buf, &mut frac_len, value, frac_left)?;
    }
    if cursor != payload.len() {
      return Err(Error::Decimal);
    }

    let zero = int_buf[..int_len].iter().all(|digit| *digit == b'0')
      && frac_buf[..frac_len].iter().all(|digit| *digit == b'0');
    if negative && !zero {
      out.push(b'-');
    }
    if int_len == 0 {
      out.push(b'0');
    } else {
      let start = int_buf[..int_len]
        .iter()
        .position(|digit| *digit != b'0')
        .unwrap_or(int_len - 1);
      out.extend_from_slice(&int_buf[start..int_len]);
    }
    if frac_len > 0 {
      out.push(b'.');
      out.extend_from_slice(&frac_buf[..frac_len]);
    }
    Ok(())
  }

  /// Returns the unscaled coefficient and scale when they fit `i128`.
  ///
  /// This is the allocation-free path for ordinary values; callers fall back
  /// to [`Self::write_text`] when a value exceeds its precision.
  pub fn small_coefficient(&self) -> Option<(i128, i16)> {
    if self.precision > 38 {
      return None;
    }
    let payload = self.payload();
    let mask = if payload[0] & 0x80 != 0 { 0 } else { u32::MAX };
    let negative = mask != 0;
    let int_cnt = usize::from(self.precision - self.fraction);
    let frac_cnt = usize::from(self.fraction);
    let (int_word, int_left) = split_word_cnt(int_cnt);
    let (frac_word, frac_left) = split_word_cnt(frac_cnt);
    let mut cursor = 0_usize;
    let mut first = true;
    let mut coef = 0_i128;
    let mut push_group = |value: u32, width: usize| -> Option<()> {
      coef = coef.checked_mul(i128::from(TEN_POW[width]))?;
      coef = coef.checked_add(i128::from(value))?;
      Some(())
    };
    if int_left > 0 {
      let value = read_word(payload, &mut cursor, DIG_2_BYTES[int_left], &mut first).ok()? ^ mask;
      if value >= TEN_POW[int_left + 1] {
        return None;
      }
      push_group(value, int_left)?;
    }
    for _ in 0..int_word {
      let value = read_word(payload, &mut cursor, WORD_SIZE, &mut first).ok()? ^ mask;
      if value > WORD_MAX {
        return None;
      }
      push_group(value, DIGITS_PER_WORD)?;
    }
    for _ in 0..frac_word {
      let value = read_word(payload, &mut cursor, WORD_SIZE, &mut first).ok()? ^ mask;
      if value > WORD_MAX {
        return None;
      }
      push_group(value, DIGITS_PER_WORD)?;
    }
    if frac_left > 0 {
      let value = read_word(payload, &mut cursor, DIG_2_BYTES[frac_left], &mut first).ok()? ^ mask;
      if value
        .checked_mul(TEN_POW[DIGITS_PER_WORD - frac_left])
        .is_none_or(|scaled| scaled > WORD_MAX)
      {
        return None;
      }
      push_group(value, frac_left)?;
    }
    if cursor != payload.len() {
      return None;
    }
    Some((
      if negative { -coef } else { coef },
      i16::from(self.fraction),
    ))
  }
}

/// Encodes canonical finite decimal text into a `MyDecimal` payload.
///
/// The text must be an optional `-` followed by ASCII digits and an optional
/// `.` with ASCII digits. The function validates and sizes the payload before
/// writing, so a rejected value leaves `out` untouched.
pub fn encode_decimal<B: TupleBuf>(text: &[u8], out: &mut B) -> Result<()> {
  let (negative, body) = match text.split_first() {
    Some((b'-', rest)) => (true, rest),
    _ => (false, text),
  };
  let (int_raw, frac) = match body.iter().position(|byte| *byte == b'.') {
    Some(dot) => (&body[..dot], &body[dot + 1..]),
    None => (body, &body[body.len()..]),
  };
  if int_raw.is_empty()
    || !int_raw.iter().all(u8::is_ascii_digit)
    || !frac.iter().all(u8::is_ascii_digit)
  {
    return Err(Error::Decimal);
  }
  let int_start = int_raw
    .iter()
    .position(|byte| *byte != b'0')
    .unwrap_or(int_raw.len());
  let int_digit_li = &int_raw[int_start..];
  let frac_cnt = frac.len();
  let significant = int_digit_li
    .len()
    .checked_add(frac_cnt)
    .ok_or(Error::Decimal)?;
  // TiKV's `prec_and_frac` only forces precision to one when the value is the
  // zero digit, so `0.5` is `precision = 1, fraction = 1` rather than `2, 1`.
  let precision = significant.max(1);
  if precision > usize::from(DECIMAL_MAX_PRECISION) || frac_cnt > usize::from(DECIMAL_MAX_FRACTION)
  {
    return Err(Error::Decimal);
  }
  let precision = precision as u8;
  let fraction = frac_cnt as u8;
  let int_cnt = usize::from(precision - fraction);

  out.push(precision);
  out.push(fraction);
  let mask = if negative { u32::MAX } else { 0 };
  let mut written = 0_usize;
  let (int_word, int_left) = split_word_cnt(int_cnt);
  if int_left > 0 {
    let value = group_value(if int_digit_li.is_empty() {
      b"0"
    } else {
      &int_digit_li[..int_left]
    });
    write_word(out, value, DIG_2_BYTES[int_left], mask, &mut written);
  }
  let mut cursor = int_left;
  for _ in 0..int_word {
    let value = group_value(if int_digit_li.is_empty() {
      b"000000000"
    } else {
      &int_digit_li[cursor..cursor + DIGITS_PER_WORD]
    });
    write_word(out, value, WORD_SIZE, mask, &mut written);
    cursor += DIGITS_PER_WORD;
  }
  let (frac_word, frac_left) = split_word_cnt(frac_cnt);
  for index in 0..frac_word {
    let start = index * DIGITS_PER_WORD;
    let value = group_value(&frac[start..start + DIGITS_PER_WORD]);
    write_word(out, value, WORD_SIZE, mask, &mut written);
  }
  if frac_left > 0 {
    let start = frac_word * DIGITS_PER_WORD;
    let value = group_value(&frac[start..start + frac_left]);
    write_word(out, value, DIG_2_BYTES[frac_left], mask, &mut written);
  }
  Ok(())
}

/// Decodes a `MyDecimal` payload into canonical plain decimal text.
pub fn decode_decimal(raw: &[u8], out: &mut Vec<u8>) -> Result<()> {
  DecimalRef::new(raw)?.write_text(out)
}

/// Decodes a `MyDecimal` payload into a [`SqlDecimal`] without re-parsing text
/// for values whose unscaled coefficient fits `i128`.
pub fn decode_numeric(raw: &[u8]) -> Result<SqlDecimal> {
  let decimal = DecimalRef::new(raw)?;
  if let Some((coef, scale)) = decimal.small_coefficient() {
    return Ok(SqlDecimal::small(coef, scale));
  }
  let mut text = Vec::with_capacity(decimal.precision as usize + 2);
  decimal.write_text(&mut text)?;
  from_utf8(&text)
    .map_err(|_| Error::Decimal)?
    .parse()
    .map_err(|_| Error::Decimal)
}

/// Order-preserving key bytes for PostgreSQL `numeric`.
///
/// The key starts with a rank byte (`-Infinity < negative < zero < positive <
/// Infinity < NaN`), then an adjusted exponent and the normalized significant
/// digits. Negative bodies are bitwise complemented so larger magnitudes sort
/// first while equal values (`1.5` and `1.50`) share one key.
pub fn encode_numeric_key(value: &SqlDecimal) -> Vec<u8> {
  const NEG_INFINITY: u8 = 0x00;
  const NEGATIVE: u8 = 0x01;
  const ZERO: u8 = 0x02;
  const POSITIVE: u8 = 0x03;
  const INFINITY: u8 = 0x04;
  const NOT_A_NUMBER: u8 = 0x05;

  let mut out = Vec::with_capacity(24);
  if value.is_nan() {
    out.push(NOT_A_NUMBER);
    return out;
  }
  if value.is_infinite() {
    out.push(if value.is_negative() {
      NEG_INFINITY
    } else {
      INFINITY
    });
    return out;
  }
  let Some(decimal) = value.to_big_decimal() else {
    out.push(ZERO);
    return out;
  };
  let (coef, exp) = decimal.normalized().as_bigint_and_exponent();
  let coef_text = coef.to_string();
  let (negative, digit_str) = match coef_text.strip_prefix('-') {
    Some(rest) => (true, rest),
    None => (false, coef_text.as_str()),
  };
  if digit_str == "0" {
    out.push(ZERO);
    return out;
  }
  // Value = 0.<digits> * 10^exponent, where `exponent` is the decimal point
  // position after the first significant digit.
  let exponent = i128::try_from(digit_str.len()).unwrap_or(i128::MAX) - i128::from(exp);
  let exponent = i64::try_from(exponent).unwrap_or(if exponent < 0 { i64::MIN } else { i64::MAX });
  let mut body = Vec::with_capacity(9 + digit_str.len());
  body.extend_from_slice(&(exponent as u64 ^ (1_u64 << 63)).to_be_bytes());
  body.extend_from_slice(digit_str.as_bytes());
  body.push(0);
  if negative {
    for byte in &mut body {
      *byte = !*byte;
    }
    out.push(NEGATIVE);
  } else {
    out.push(POSITIVE);
  }
  out.extend_from_slice(&body);
  out
}

/// Returns the encoded payload length of one `MyDecimal` header.
///
/// The caller may use this to slice the first datum out of a larger frame.
pub(crate) fn encoded_len(raw: &[u8]) -> Result<usize> {
  header(raw).map(|(_, _, len)| len)
}

/// Parses and validates the header of one `MyDecimal` payload.
fn header(raw: &[u8]) -> Result<(u8, u8, usize)> {
  let (&precision, tail) = raw.split_first().ok_or(Error::Decimal)?;
  let (&fraction, _) = tail.split_first().ok_or(Error::Decimal)?;
  if precision == 0 || precision > DECIMAL_MAX_PRECISION || fraction > precision {
    return Err(Error::Decimal);
  }
  let (int_word, int_left) = split_word_cnt(usize::from(precision - fraction));
  let (frac_word, frac_left) = split_word_cnt(usize::from(fraction));
  let len = DECIMAL_HEAD_LEN
    + int_word
      .checked_mul(WORD_SIZE)
      .and_then(|size| size.checked_add(DIG_2_BYTES[int_left]))
      .ok_or(Error::Decimal)?
    + frac_word
      .checked_mul(WORD_SIZE)
      .and_then(|size| size.checked_add(DIG_2_BYTES[frac_left]))
      .ok_or(Error::Decimal)?;
  if len < 3 {
    return Err(Error::Decimal);
  }
  Ok((precision, fraction, len))
}

/// Splits a digit count into full nine-digit words and a leading remainder.
#[inline]
const fn split_word_cnt(cnt: usize) -> (usize, usize) {
  let word = cnt / DIGITS_PER_WORD;
  (word, cnt - word * DIGITS_PER_WORD)
}

/// Reads one word, sign-extending sub-word widths like TiKV `read_word`.
fn read_word(raw: &[u8], cursor: &mut usize, size: usize, first: &mut bool) -> Result<u32> {
  if size == 0 {
    return Err(Error::Decimal);
  }
  let end = cursor.checked_add(size).ok_or(Error::Decimal)?;
  let buf = raw.get(*cursor..end).ok_or(Error::Decimal)?;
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
    _ => return Err(Error::Decimal),
  };
  Ok(value)
}

/// Writes one word of `width` bytes, applying the complement mask and the
/// leading sign-bit flip.
fn write_word<B: TupleBuf>(out: &mut B, value: u32, width: usize, mask: u32, written: &mut usize) {
  let raw = (value ^ mask).to_be_bytes();
  let start = WORD_SIZE - width;
  if *written == 0 {
    out.push(raw[start] ^ 0x80);
    out.extend_from_slice(&raw[start + 1..]);
  } else {
    out.extend_from_slice(&raw[start..]);
  }
  *written += width;
}

/// Parses one group of at most nine ASCII digits.
fn group_value(digits: &[u8]) -> u32 {
  digits
    .iter()
    .fold(0_u32, |value, digit| value * 10 + u32::from(digit - b'0'))
}

/// Writes exactly `width` zero-padded digits of `value`.
fn push_digit_li(
  buf: &mut [u8; DECIMAL_MAX_PRECISION as usize],
  len: &mut usize,
  value: u32,
  width: usize,
) -> Result<()> {
  if *len + width > buf.len() {
    return Err(Error::Decimal);
  }
  let mut value = value;
  for index in (0..width).rev() {
    buf[*len + index] = b'0' + (value % 10) as u8;
    value /= 10;
  }
  *len += width;
  Ok(())
}
