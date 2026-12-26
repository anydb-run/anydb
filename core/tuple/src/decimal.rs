//! Compact nine-word decimal wire codec and PostgreSQL `numeric` key ordering.
//!
//! The compact binary payload is `precision(1) | fraction(1) | words`, with
//! nine digits per big-endian word and a sign bit in the first payload byte.

use core::str::from_utf8;

use anydb_base::SqlDecimal;
use icode::varint::{MAX_VARINT_LEN, decode_var_u64, encode_var_u64};

use crate::{
  error::{Error, Result},
  key_codec::TupleBuf,
};

/// Largest precision the compact nine-word buffer can represent.
const DECIMAL_MAX_PRECISION: u8 = 81;
/// Largest fractional digit count the compact nine-word payload accepts.
const DECIMAL_MAX_FRACTION: u8 = 30;
/// Marker byte for a lossless extended payload outside the compact nine-word domain.
const DECIMAL_EXTENDED: u8 = DECIMAL_MAX_PRECISION + 1;
/// Width of the `precision | fraction` header.
const DECIMAL_HEAD_LEN: usize = 2;
/// Decimal digits stored in one word.
const DIGIT_PER_WORD: usize = 9;
/// Words in the fixed nine-word decimal buffer.
const WORD_BUF_LEN: usize = 9;
/// Width of one word in bytes.
const WORD_SIZE: usize = 4;
/// Largest value one full word can carry.
const WORD_MAX: u32 = 999_999_999;
/// Base of each nine-digit decimal word.
const WORD_BASE_U128: u128 = 1_000_000_000;
/// Maximum `BigInt::bits()` whose decimal representation can stay within 81 digits (`10^81 < 2^270`).
const MAX_COMPACT_BITS: u64 = 270;

/// Bytes needed for `0..=9` leading digits.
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

/// Powers of ten `10^0..=10^30` used to split inline `i128` decimals without text formatting.
const TEN_POW_U128: [u128; 31] = build_ten_pow_u128();

const fn build_ten_pow_u128() -> [u128; 31] {
  let mut table = [1_u128; 31];
  let mut idx = 1;
  while idx < 31 {
    table[idx] = table[idx - 1] * 10;
    idx += 1;
  }
  table
}

/// A validated borrowed compact decimal payload.
#[derive(Debug, Clone, Copy)]
struct DecimalRef<'a> {
  raw: &'a [u8],
  precision: u8,
  fraction: u8,
}

impl<'a> DecimalRef<'a> {
  /// Validates one complete compact decimal payload.
  fn new(raw: &'a [u8]) -> Result<Self> {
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

  /// Borrowed payload after the header.
  #[inline]
  fn payload(&self) -> &'a [u8] {
    &self.raw[DECIMAL_HEAD_LEN..]
  }

  /// Writes the canonical plain decimal text without an exponent.
  fn write_text(&self, out: &mut Vec<u8>) -> Result<()> {
    let mut int_buf = [b'0'; DECIMAL_MAX_PRECISION as usize];
    let mut int_len = 0_usize;
    let mut frac_buf = [b'0'; DECIMAL_MAX_PRECISION as usize];
    let mut frac_len = 0_usize;
    let negative = self.visit_word(|value, width, frac| {
      if frac {
        push_digit_li(&mut frac_buf, &mut frac_len, value, width)
      } else {
        push_digit_li(&mut int_buf, &mut int_len, value, width)
      }
    })?;
    let zero = int_buf[..int_len].iter().all(|digit| *digit == b'0')
      && frac_buf[..frac_len].iter().all(|digit| *digit == b'0');
    if negative && !zero {
      out.push(b'-');
    }
    if int_len == 0 {
      out.push(b'0');
    } else {
      let start = match int_buf[..int_len].iter().position(|digit| *digit != b'0') {
        Some(idx) => idx,
        None => int_len - 1,
      };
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
  fn small_coefficient(&self) -> Option<(i128, i16)> {
    if self.precision > 38 {
      return None;
    }
    let mut coef = 0_i128;
    let negative = self
      .visit_word(|value, width, _| {
        coef = coef
          .checked_mul(i128::from(TEN_POW[width]))
          .and_then(|scaled| scaled.checked_add(i128::from(value)))
          .ok_or(Error::Decimal)?;
        Ok(())
      })
      .ok()?;
    Some((
      if negative { -coef } else { coef },
      i16::from(self.fraction),
    ))
  }

  /// Validates and visits every word group in payload order.
  ///
  /// `visit` receives the decoded value, its digit width and whether the group
  /// belongs to the fraction. Returns whether the value is negative.
  fn visit_word(&self, mut visit: impl FnMut(u32, usize, bool) -> Result<()>) -> Result<bool> {
    let payload = self.payload();
    let negative = payload[0] & 0x80 == 0;
    let mask = if negative { u32::MAX } else { 0 };
    let int_cnt = usize::from(self.precision - self.fraction);
    let (int_word, int_left) = split_word_cnt(int_cnt);
    let (frac_word, frac_left) = split_word_cnt(usize::from(self.fraction));
    let mut cursor = 0_usize;
    let mut first = true;
    if int_left > 0 {
      let value = read_word(payload, &mut cursor, DIG_TO_BYTE[int_left], &mut first)? ^ mask;
      if value >= TEN_POW[int_left] {
        return Err(Error::Decimal);
      }
      visit(value, int_left, false)?;
    }
    for _ in 0..int_word {
      let value = read_word(payload, &mut cursor, WORD_SIZE, &mut first)? ^ mask;
      if value > WORD_MAX {
        return Err(Error::Decimal);
      }
      visit(value, DIGIT_PER_WORD, false)?;
    }
    for _ in 0..frac_word {
      let value = read_word(payload, &mut cursor, WORD_SIZE, &mut first)? ^ mask;
      if value > WORD_MAX {
        return Err(Error::Decimal);
      }
      visit(value, DIGIT_PER_WORD, true)?;
    }
    if frac_left > 0 {
      let value = read_word(payload, &mut cursor, DIG_TO_BYTE[frac_left], &mut first)? ^ mask;
      if value
        .checked_mul(TEN_POW[DIGIT_PER_WORD - frac_left])
        .is_none_or(|scaled| scaled > WORD_MAX)
      {
        return Err(Error::Decimal);
      }
      visit(value, frac_left, true)?;
    }
    if cursor != payload.len() {
      return Err(Error::Decimal);
    }
    Ok(negative)
  }
}

/// Validated ASCII decimal slices ready to emit in the compact nine-word layout.
struct CompactLayout<'a> {
  negative: bool,
  int_digit_li: &'a [u8],
  frac: &'a [u8],
  precision: u8,
  fraction: u8,
  int_cnt: usize,
}

/// Parses and validates canonical finite decimal text for the compact nine-word layout.
fn parse_compact_layout(text: &[u8]) -> Result<CompactLayout<'_>> {
  let (mut negative, body) = match text.split_first() {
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
  let int_start = match int_raw.iter().position(|byte| *byte != b'0') {
    Some(idx) => idx,
    None => int_raw.len(),
  };
  let int_digit_li = &int_raw[int_start..];
  // Zero magnitudes always use the positive zero mask so `-0` and `0` share bytes.
  if int_digit_li.is_empty() && frac.iter().all(|byte| *byte == b'0') {
    negative = false;
  }
  let frac_cnt = frac.len();
  let significant = int_digit_li
    .len()
    .checked_add(frac_cnt)
    .ok_or(Error::Decimal)?;
  // Precision is forced to one only for zero; `0.5` encodes as `precision = 1, fraction = 1`.
  let precision = significant.max(1);
  if precision > usize::from(DECIMAL_MAX_PRECISION) || frac_cnt > usize::from(DECIMAL_MAX_FRACTION)
  {
    return Err(Error::Decimal);
  }
  let precision = precision as u8;
  let fraction = frac_cnt as u8;
  let int_cnt = usize::from(precision - fraction);
  if int_cnt.div_ceil(DIGIT_PER_WORD) + frac_cnt.div_ceil(DIGIT_PER_WORD) > WORD_BUF_LEN {
    return Err(Error::Decimal);
  }
  Ok(CompactLayout {
    negative,
    int_digit_li,
    frac,
    precision,
    fraction,
    int_cnt,
  })
}

/// Writes a validated [`CompactLayout`] directly into `out`.
fn write_compact_layout<B: TupleBuf>(layout: &CompactLayout<'_>, out: &mut B) {
  out.push(layout.precision);
  out.push(layout.fraction);
  let mask = if layout.negative { u32::MAX } else { 0 };
  let mut written = 0_usize;
  let (int_word, int_left) = split_word_cnt(layout.int_cnt);
  if int_left > 0 {
    let value = group_value(if layout.int_digit_li.is_empty() {
      b"0"
    } else {
      &layout.int_digit_li[..int_left]
    });
    write_word(out, value, DIG_TO_BYTE[int_left], mask, &mut written);
  }
  let mut cursor = int_left;
  for _ in 0..int_word {
    // `int_word > 0` implies at least one full nine-digit integer group.
    let value = group_value(&layout.int_digit_li[cursor..cursor + DIGIT_PER_WORD]);
    write_word(out, value, WORD_SIZE, mask, &mut written);
    cursor += DIGIT_PER_WORD;
  }
  let frac_cnt = layout.frac.len();
  let (frac_word, frac_left) = split_word_cnt(frac_cnt);
  for index in 0..frac_word {
    let start = index * DIGIT_PER_WORD;
    let value = group_value(&layout.frac[start..start + DIGIT_PER_WORD]);
    write_word(out, value, WORD_SIZE, mask, &mut written);
  }
  if frac_left > 0 {
    let start = frac_word * DIGIT_PER_WORD;
    let value = group_value(&layout.frac[start..start + frac_left]);
    write_word(out, value, DIG_TO_BYTE[frac_left], mask, &mut written);
  }
}

/// Encodes an inline `i128` decimal with `0 <= frac_cnt <= DECIMAL_MAX_FRACTION`
/// directly into the compact nine-word payload without formatting ASCII text.
fn encode_small_decimal<B: TupleBuf>(coef: i128, frac_cnt: usize, out: &mut B) {
  let abs = coef.unsigned_abs();
  if abs == 0 {
    if frac_cnt == 0 {
      out.push(1);
      out.push(0);
      out.push(0x80);
      return;
    }
    let count = frac_cnt as u8;
    out.push(count);
    out.push(count);
    let (frac_word, frac_left) = split_word_cnt(frac_cnt);
    let mut written = 0_usize;
    for _ in 0..frac_word {
      write_word(out, 0, WORD_SIZE, 0, &mut written);
    }
    if frac_left > 0 {
      write_word(out, 0, DIG_TO_BYTE[frac_left], 0, &mut written);
    }
    return;
  }
  let pow_scale = TEN_POW_U128[frac_cnt];
  let int_part = abs / pow_scale;
  let frac_part = abs % pow_scale;
  let mut int_words = [0_u32; 5];
  let mut int_words_len = 0_usize;
  let int_cnt = if int_part == 0 {
    0
  } else {
    let mut rem = int_part;
    while rem > 0 {
      int_words[int_words_len] = (rem % WORD_BASE_U128) as u32;
      rem /= WORD_BASE_U128;
      int_words_len += 1;
    }
    let lead_digits = int_words[int_words_len - 1].ilog10() as usize + 1;
    (int_words_len - 1) * DIGIT_PER_WORD + lead_digits
  };
  let precision = (int_cnt + frac_cnt) as u8;
  let fraction = frac_cnt as u8;
  out.push(precision);
  out.push(fraction);
  let mask = if coef < 0 { u32::MAX } else { 0 };
  let mut written = 0_usize;
  if int_cnt > 0 {
    let (int_word, int_left) = split_word_cnt(int_cnt);
    if int_left > 0 {
      write_word(
        out,
        int_words[int_words_len - 1],
        DIG_TO_BYTE[int_left],
        mask,
        &mut written,
      );
    }
    for idx in (0..int_word).rev() {
      write_word(out, int_words[idx], WORD_SIZE, mask, &mut written);
    }
  }
  if frac_cnt > 0 {
    let (frac_word, frac_left) = split_word_cnt(frac_cnt);
    let mut frac_rem = frac_part;
    let frac_tail = if frac_left > 0 {
      let div = u128::from(TEN_POW[frac_left]);
      let tail = (frac_rem % div) as u32;
      frac_rem /= div;
      tail
    } else {
      0
    };
    let mut frac_words = [0_u32; 4];
    for slot in &mut frac_words[..frac_word] {
      *slot = (frac_rem % WORD_BASE_U128) as u32;
      frac_rem /= WORD_BASE_U128;
    }
    for idx in (0..frac_word).rev() {
      write_word(out, frac_words[idx], WORD_SIZE, mask, &mut written);
    }
    if frac_left > 0 {
      write_word(out, frac_tail, DIG_TO_BYTE[frac_left], mask, &mut written);
    }
  }
}

/// Writes an extended numeric payload (`DECIMAL_EXTENDED` + LEB128 length + text).
fn encode_extended_text<B: TupleBuf>(text: &[u8], out: &mut B) -> Result<()> {
  out.push(DECIMAL_EXTENDED);
  let len = u64::try_from(text.len()).map_err(|_| Error::Decimal)?;
  let mut len_buf = [0_u8; MAX_VARINT_LEN];
  out.extend_from_slice(encode_var_u64(len, &mut len_buf));
  out.extend_from_slice(text);
  Ok(())
}

/// Encodes canonical finite decimal text into a compact nine-word payload.
///
/// The text must be an optional `-` followed by ASCII digits and an optional
/// `.` with ASCII digits. The function validates and sizes the payload before
/// writing, so a rejected value leaves `out` untouched.
pub fn encode_decimal<B: TupleBuf>(text: &[u8], out: &mut B) -> Result<()> {
  let layout = parse_compact_layout(text)?;
  write_compact_layout(&layout, out);
  Ok(())
}

/// Marker byte for negative infinity in a stored datum payload.
pub const DECIMAL_NEG_INFINITY: u8 = 0x00;
/// Marker byte for positive infinity in a stored datum payload.
pub const DECIMAL_INFINITY: u8 = 0xFE;
/// Marker byte for `NaN` in a stored datum payload.
pub const DECIMAL_NAN: u8 = 0xFF;

/// Encodes every `numeric` value into one self-describing datum payload.
///
/// A finite value uses the compact nine-word layout whenever it fits the
/// `precision <= 81, fraction <= 30, words <= 9` domain (encoded directly in
/// binary from `i128` on the inline `Small` path). Values outside that domain
/// use marker `82`, a LEB128 byte length and canonical plain text, so any
/// PostgreSQL `numeric` survives unchanged. The three non-finite values use
/// marker bytes outside that precision range, so a decoder classifies the
/// payload from its first byte alone and no side tag is needed. The marker
/// order preserves `-Infinity < finite < Infinity < NaN`.
pub fn encode_decimal_value<B: TupleBuf>(value: &SqlDecimal, out: &mut B) -> Result<()> {
  out.clear();
  match value {
    SqlDecimal::NaN => {
      out.push(DECIMAL_NAN);
      Ok(())
    }
    SqlDecimal::Infinity => {
      out.push(DECIMAL_INFINITY);
      Ok(())
    }
    SqlDecimal::NegInfinity => {
      out.push(DECIMAL_NEG_INFINITY);
      Ok(())
    }
    SqlDecimal::Small(small) => {
      if let Ok(frac_cnt) = usize::try_from(small.scale())
        && frac_cnt <= usize::from(DECIMAL_MAX_FRACTION)
      {
        encode_small_decimal(small.coef(), frac_cnt, out);
        Ok(())
      } else {
        let mut text = Vec::with_capacity(64);
        value.write_text_bytes(&mut text);
        encode_extended_text(&text, out)
      }
    }
    SqlDecimal::Big(big) => {
      let (bigint, exp) = big.as_bigint_and_exponent();
      let may_fit_compact = bigint.bits() == 0
        || (exp <= i64::from(DECIMAL_MAX_FRACTION)
          && exp >= -i64::from(DECIMAL_MAX_PRECISION)
          && bigint.bits() <= MAX_COMPACT_BITS);
      let mut text = Vec::with_capacity(96);
      value.write_text_bytes(&mut text);
      if may_fit_compact && let Ok(layout) = parse_compact_layout(&text) {
        write_compact_layout(&layout, out);
        Ok(())
      } else {
        encode_extended_text(&text, out)
      }
    }
  }
}

/// Decodes one self-describing datum payload produced by [`encode_decimal_value`].
///
/// The three non-finite markers must be the complete payload. A compact or
/// extended finite payload must consume the whole slice, so a truncated or
/// trailing byte is rejected instead of being silently ignored.
pub fn decode_decimal(raw: &[u8]) -> Result<SqlDecimal> {
  match raw {
    [DECIMAL_NEG_INFINITY] => Ok(SqlDecimal::NegInfinity),
    [DECIMAL_INFINITY] => Ok(SqlDecimal::Infinity),
    [DECIMAL_NAN] => Ok(SqlDecimal::NaN),
    [DECIMAL_EXTENDED, rest @ ..] => decode_extended(rest),
    _ => decode_numeric(raw),
  }
}

/// Decodes the length-prefixed canonical text of an extended numeric payload.
fn decode_extended(raw: &[u8]) -> Result<SqlDecimal> {
  let (len, used) = decode_var_u64(raw).map_err(|_| Error::Decimal)?;
  let len = usize::try_from(len).map_err(|_| Error::Decimal)?;
  let end = used.checked_add(len).ok_or(Error::Decimal)?;
  if end != raw.len() {
    return Err(Error::Decimal);
  }
  let text = raw.get(used..end).ok_or(Error::Decimal)?;
  let value = from_utf8(text)
    .map_err(|_| Error::Decimal)?
    .parse::<SqlDecimal>()
    .map_err(|_| Error::Decimal)?;
  if !value.is_finite() {
    return Err(Error::Decimal);
  }
  Ok(value)
}

/// Decodes a compact nine-word decimal payload into a [`SqlDecimal`] without
/// re-parsing text for values whose unscaled coefficient fits `i128`.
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

/// Borrows the first complete decimal from a sequence of encoded datums.
pub(crate) fn encoded(raw: &[u8]) -> Result<&[u8]> {
  let (_, _, len) = header(raw)?;
  raw.get(..len).ok_or(Error::UnexpectedEof("decimal datum"))
}

/// Parses and validates the header of one compact nine-word decimal payload.
fn header(raw: &[u8]) -> Result<(u8, u8, usize)> {
  let (&precision, tail) = raw.split_first().ok_or(Error::Decimal)?;
  let (&fraction, _) = tail.split_first().ok_or(Error::Decimal)?;
  if precision == 0 || precision > DECIMAL_MAX_PRECISION || fraction > precision {
    return Err(Error::Decimal);
  }
  let int_cnt = usize::from(precision - fraction);
  if int_cnt.div_ceil(DIGIT_PER_WORD) + usize::from(fraction).div_ceil(DIGIT_PER_WORD)
    > WORD_BUF_LEN
  {
    return Err(Error::Decimal);
  }
  let (int_word, int_left) = split_word_cnt(int_cnt);
  let (frac_word, frac_left) = split_word_cnt(usize::from(fraction));
  let len = DECIMAL_HEAD_LEN
    + int_word
      .checked_mul(WORD_SIZE)
      .and_then(|size| size.checked_add(DIG_TO_BYTE[int_left]))
      .ok_or(Error::Decimal)?
    + frac_word
      .checked_mul(WORD_SIZE)
      .and_then(|size| size.checked_add(DIG_TO_BYTE[frac_left]))
      .ok_or(Error::Decimal)?;
  if len < 3 {
    return Err(Error::Decimal);
  }
  Ok((precision, fraction, len))
}

/// Splits a digit count into full nine-digit words and a leading remainder.
#[inline]
const fn split_word_cnt(cnt: usize) -> (usize, usize) {
  let word = cnt / DIGIT_PER_WORD;
  (word, cnt - word * DIGIT_PER_WORD)
}

/// Reads one big-endian word, sign-extending sub-word widths.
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
fn group_value(digit_li: &[u8]) -> u32 {
  digit_li
    .iter()
    .fold(0_u32, |value, digit| value * 10 + u32::from(digit - b'0'))
}

/// Writes exactly `width` zero-padded digits of `value`.
fn push_digit_li(buf: &mut [u8], len: &mut usize, value: u32, width: usize) -> Result<()> {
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
