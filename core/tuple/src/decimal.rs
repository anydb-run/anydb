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

use core::{mem::size_of, str::from_utf8};

use anydb_base::SqlDecimal;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::little_endian::U32,
};

use crate::{
  error::{Error, Result},
  key_codec::TupleBuf,
  varint::{decode_var_u64, encode_var_u64},
};

/// Largest precision the TiKV nine-word buffer can represent.
const DECIMAL_MAX_PRECISION: u8 = 81;
/// Largest fractional digit count a MySQL `DECIMAL` column accepts.
const DECIMAL_MAX_FRACTION: u8 = 30;
/// Marker byte for a lossless extended payload outside the TiKV 9 domain.
const DECIMAL_EXTENDED: u8 = DECIMAL_MAX_PRECISION + 1;
/// Width of the `precision | fraction` header.
const DECIMAL_HEAD_LEN: usize = 2;
/// Decimal digits stored in one word.
const DIGIT_PER_WORD: usize = 9;
/// Words in the fixed TiKV decimal buffer.
const WORD_BUF_LEN: usize = 9;
/// Width of one word.
const WORD_SIZE: usize = 4;
/// Largest value one full word can carry.
const WORD_MAX: u32 = 999_999_999;
/// Stack buffer large enough for one unsigned 128-bit coefficient.
const I128_DIGIT_LEN: usize = 40;
/// Bytes in one TiKV chunk `#[repr(C)]` decimal struct.
const CHUNK_DECIMAL_LEN: usize = 40;
/// Stack buffer for one chunk decimal's canonical text.
const CHUNK_TEXT_LEN: usize = 84;

/// The fixed 40-byte TiKV 9 chunk `Decimal` struct.
///
/// `int_cnt | frac_cnt | result_frac_cnt | negative | word_buf[9]`, with every
/// word in little-endian byte order. Reading through this view removes the
/// hand-maintained word offset.
#[derive(Debug, Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct ChunkDecimal {
  int_cnt: u8,
  frac_cnt: u8,
  result_frac_cnt: u8,
  negative: u8,
  word_buf: [U32; WORD_BUF_LEN],
}

// The chunk view must cover the exact TiKV 9 wire width.
const _: () = assert!(size_of::<ChunkDecimal>() == CHUNK_DECIMAL_LEN);

/// Bytes needed for `0..=9` leading digits.
const DIG_TO_BYTE: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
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
#[derive(Debug, Clone, Copy)]
struct DecimalRef<'a> {
  raw: &'a [u8],
  precision: u8,
  fraction: u8,
}

impl<'a> DecimalRef<'a> {
  /// Validates one complete `MyDecimal` payload.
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

/// Encodes canonical finite decimal text into a `MyDecimal` payload.
///
/// The text must be an optional `-` followed by ASCII digits and an optional
/// `.` with ASCII digits. The function validates and sizes the payload before
/// writing, so a rejected value leaves `out` untouched.
pub fn encode_decimal<B: TupleBuf>(text: &[u8], out: &mut B) -> Result<()> {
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
  let int_start = int_raw
    .iter()
    .position(|byte| *byte != b'0')
    .unwrap_or(int_raw.len());
  let int_digit_li = &int_raw[int_start..];
  // TiKV `write_decimal` clears the sign of a zero magnitude, so `-0` and
  // `-0.00` carry the positive zero mask and sort with `0`.
  if int_digit_li.is_empty() && frac.iter().all(|byte| *byte == b'0') {
    negative = false;
  }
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
  if int_cnt.div_ceil(DIGIT_PER_WORD) + frac_cnt.div_ceil(DIGIT_PER_WORD) > WORD_BUF_LEN {
    return Err(Error::Decimal);
  }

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
    write_word(out, value, DIG_TO_BYTE[int_left], mask, &mut written);
  }
  let mut cursor = int_left;
  for _ in 0..int_word {
    // `int_word > 0` implies at least one full nine-digit integer group.
    let value = group_value(&int_digit_li[cursor..cursor + DIGIT_PER_WORD]);
    write_word(out, value, WORD_SIZE, mask, &mut written);
    cursor += DIGIT_PER_WORD;
  }
  let (frac_word, frac_left) = split_word_cnt(frac_cnt);
  for index in 0..frac_word {
    let start = index * DIGIT_PER_WORD;
    let value = group_value(&frac[start..start + DIGIT_PER_WORD]);
    write_word(out, value, WORD_SIZE, mask, &mut written);
  }
  if frac_left > 0 {
    let start = frac_word * DIGIT_PER_WORD;
    let value = group_value(&frac[start..start + frac_left]);
    write_word(out, value, DIG_TO_BYTE[frac_left], mask, &mut written);
  }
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
/// A finite value keeps the exact TiKV `MyDecimal` bytes, whose first byte is
/// always a precision in `1..=81`, whenever it fits the TiKV nine-word domain.
/// Values outside that domain use marker `82`, a LEB128 byte length and the
/// canonical plain text, so any PostgreSQL `numeric` survives unchanged. The
/// three non-finite values use marker bytes outside that precision range, so a
/// decoder classifies the payload from its first byte alone and no side tag is
/// needed. The marker order preserves `-Infinity < finite < Infinity < NaN`.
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
    SqlDecimal::Small(_) | SqlDecimal::Big(_) => {
      let mut text = Vec::with_capacity(96);
      value.write_text_bytes(&mut text);
      if encode_decimal(&text, out).is_ok() {
        return Ok(());
      }
      out.clear();
      out.push(DECIMAL_EXTENDED);
      let len = u64::try_from(text.len()).map_err(|_| Error::Decimal)?;
      encode_var_u64(len, out);
      out.extend_from_slice(&text);
      Ok(())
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

/// Decodes one 40-byte TiKV 9 chunk `Decimal` struct into a [`SqlDecimal`].
///
/// The struct is `int_cnt | frac_cnt | _result_frac_cnt | negative |
/// word_buf[9]`, and each word is stored in little-endian byte order. Integer
/// words hold up to nine digits, the first one carrying `int_cnt % 9` digits
/// when that remainder is non-zero. Fraction words are left-aligned, and the
/// last one is truncated to `frac_cnt` digits. Every zero magnitude collapses
/// to positive zero.
pub fn decode_chunk_decimal(raw: &[u8]) -> Result<SqlDecimal> {
  let chunk = ChunkDecimal::ref_from_bytes(raw).map_err(|_| Error::Decimal)?;
  let int_cnt = usize::from(chunk.int_cnt);
  let frac_cnt = usize::from(chunk.frac_cnt);
  let negative = chunk.negative;
  // Common fast path: at most 9 integer digits and 9 fractional digits fit in
  // at most two words and a single `i64` multiply-add, skipping the 9-word
  // zero-init buffer, loops, and `i128` math while keeping every bound check.
  if negative <= 1 && int_cnt <= DIGIT_PER_WORD && frac_cnt <= DIGIT_PER_WORD {
    let mut mag = 0_i64;
    let mut frac_idx = 0_usize;
    if int_cnt > 0 {
      let w0 = chunk.word_buf[0].get();
      if w0 >= TEN_POW[int_cnt] {
        return Err(Error::Decimal);
      }
      mag = i64::from(w0);
      frac_idx = 1;
    }
    if frac_cnt > 0 {
      let wf = chunk.word_buf[frac_idx].get();
      if wf > WORD_MAX {
        return Err(Error::Decimal);
      }
      let frac_val = match DIGIT_PER_WORD - frac_cnt {
        0 => wf,
        1 => wf / 10,
        2 => wf / 100,
        3 => wf / 1_000,
        4 => wf / 10_000,
        5 => wf / 100_000,
        6 => wf / 1_000_000,
        7 => wf / 10_000_000,
        8 => wf / 100_000_000,
        _ => return Err(Error::Decimal),
      };
      mag = mag * i64::from(TEN_POW[frac_cnt]) + i64::from(frac_val);
    }
    let coef = if negative == 1 { -mag } else { mag };
    return Ok(SqlDecimal::small(
      i128::from(coef),
      i16::from(chunk.frac_cnt),
    ));
  }
  if negative > 1
    || int_cnt > usize::from(DECIMAL_MAX_PRECISION)
    || frac_cnt > usize::from(DECIMAL_MAX_PRECISION)
    || int_cnt + frac_cnt > usize::from(DECIMAL_MAX_PRECISION)
  {
    return Err(Error::Decimal);
  }
  let (int_word_cnt, lead) = split_word_cnt(int_cnt);
  let (frac_word_cnt, frac_left) = split_word_cnt(frac_cnt);
  let int_word_total = int_word_cnt + usize::from(lead > 0);
  let frac_word_total = frac_word_cnt + usize::from(frac_left > 0);
  let used = int_word_total + frac_word_total;
  if used > WORD_BUF_LEN {
    return Err(Error::Decimal);
  }
  let mut word_li = [0_u32; WORD_BUF_LEN];
  for (index, word) in word_li[..used].iter_mut().enumerate() {
    let value = chunk.word_buf[index].get();
    if value > WORD_MAX {
      return Err(Error::Decimal);
    }
    *word = value;
  }
  if lead > 0 && word_li[0] >= TEN_POW[lead] {
    return Err(Error::Decimal);
  }
  // A coefficient of at most 38 digits fits `i128`, so the common chunk skips
  // the canonical text round trip entirely.
  if let Some(value) = small_chunk_value(
    &word_li[..used],
    int_word_total,
    int_cnt,
    frac_cnt,
    lead,
    negative,
  ) {
    return Ok(value);
  }
  let zero = word_li[..used].iter().all(|word| *word == 0);
  let mut text = [0_u8; CHUNK_TEXT_LEN];
  let mut len = 0_usize;
  if negative == 1 && !zero {
    text[0] = b'-';
    len = 1;
  }
  if int_cnt == 0 {
    push_digit_li(&mut text, &mut len, 0, 1)?;
  } else {
    for (index, word) in word_li[..int_word_total].iter().enumerate() {
      let width = if index == 0 && lead > 0 {
        lead
      } else {
        DIGIT_PER_WORD
      };
      push_digit_li(&mut text, &mut len, *word, width)?;
    }
  }
  if frac_cnt > 0 {
    if len >= CHUNK_TEXT_LEN {
      return Err(Error::Decimal);
    }
    text[len] = b'.';
    len += 1;
    let frac_start = len;
    for word in &word_li[int_word_total..] {
      push_digit_li(&mut text, &mut len, *word, DIGIT_PER_WORD)?;
    }
    len = frac_start + frac_cnt;
  }
  from_utf8(&text[..len])
    .map_err(|_| Error::Decimal)?
    .parse()
    .map_err(|_| Error::Decimal)
}

/// Builds the exact `i128` coefficient of a chunk decimal when it fits.
///
/// Every chunk word holds nine digits except the leading integer word, so the
/// digit count is known without formatting text.
fn small_chunk_value(
  word_li: &[u32],
  int_word_total: usize,
  int_cnt: usize,
  frac_cnt: usize,
  lead: usize,
  negative: u8,
) -> Option<SqlDecimal> {
  if int_cnt + frac_cnt > 38 {
    return None;
  }
  let mut coef = 0_u128;
  for (index, word) in word_li[..int_word_total].iter().enumerate() {
    let width = if index == 0 && lead > 0 {
      lead
    } else {
      DIGIT_PER_WORD
    };
    coef = coef
      .checked_mul(u128::from(TEN_POW[width]))?
      .checked_add(u128::from(*word))?;
  }
  for word in &word_li[int_word_total..] {
    coef = coef
      .checked_mul(u128::from(TEN_POW[DIGIT_PER_WORD]))?
      .checked_add(u128::from(*word))?;
  }
  // The final fraction word may hold digits past `frac_cnt`; they are dropped.
  let frac_words = word_li.len() - int_word_total;
  let extra = frac_words * DIGIT_PER_WORD - frac_cnt;
  if extra > 0 {
    coef /= u128::from(TEN_POW[extra]);
  }
  let coef = i128::try_from(coef).ok()?;
  let coef = if negative == 1 {
    coef.checked_neg()?
  } else {
    coef
  };
  Some(SqlDecimal::small(coef, i16::try_from(frac_cnt).ok()?))
}

/// Rank byte for negative infinity in a numeric sort key.
const KEY_NEG_INFINITY: u8 = 0x00;
/// Rank byte for a negative finite value.
const KEY_NEGATIVE: u8 = 0x01;
/// Rank byte for zero.
const KEY_ZERO: u8 = 0x02;
/// Rank byte for a positive finite value.
const KEY_POSITIVE: u8 = 0x03;
/// Rank byte for positive infinity.
const KEY_INFINITY: u8 = 0x04;
/// Rank byte for `NaN`.
const KEY_NAN: u8 = 0x05;

/// Order-preserving key bytes for PostgreSQL `numeric`.
///
/// The key starts with a rank byte (`-Infinity < negative < zero < positive <
/// Infinity < NaN`), then an adjusted exponent and the normalized significant
/// digits. Negative bodies are bitwise complemented so larger magnitudes sort
/// first while equal values (`1.5` and `1.50`) share one key.
pub fn encode_numeric_key_into<B: TupleBuf>(value: &SqlDecimal, out: &mut B) -> Result<()> {
  let (coef, scale) = match value {
    SqlDecimal::NaN => {
      out.clear();
      out.push(KEY_NAN);
      return Ok(());
    }
    SqlDecimal::Infinity => {
      out.clear();
      out.push(KEY_INFINITY);
      return Ok(());
    }
    SqlDecimal::NegInfinity => {
      out.clear();
      out.push(KEY_NEG_INFINITY);
      return Ok(());
    }
    // Zero and negative zero share the positive zero rank.
    _ if value.is_zero() => {
      out.clear();
      out.push(KEY_ZERO);
      return Ok(());
    }
    SqlDecimal::Small(small) => (small.coef(), small.scale()),
    SqlDecimal::Big(decimal) => {
      let (coef, exp) = decimal.normalized().as_bigint_and_exponent();
      let coef_text = coef.to_string();
      let (negative, digit_str) = match coef_text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, coef_text.as_str()),
      };
      // Value = 0.<digits> * 10^exponent, where `exponent` is the decimal point
      // position after the first significant digit. An exponent outside `i64`
      // cannot be keyed unambiguously, so it is an explicit error.
      let digit_cnt = i64::try_from(digit_str.len()).map_err(|_| Error::NumericKeyExponent)?;
      let exponent = digit_cnt
        .checked_sub(exp)
        .ok_or(Error::NumericKeyExponent)?;
      out.clear();
      out.reserve(10 + digit_str.len());
      out.push(if negative { KEY_NEGATIVE } else { KEY_POSITIVE });
      let body_start = out.as_mut_slice().len();
      out.extend_from_slice(&(exponent as u64 ^ (1_u64 << 63)).to_be_bytes());
      out.extend_from_slice(digit_str.as_bytes());
      out.push(0);
      if negative {
        complement_from(out, body_start);
      }
      return Ok(());
    }
  };

  // Format `|coef|` on the stack; trimming the coefficient's trailing zeros
  // mirrors `BigDecimal::normalized` without any heap allocation.
  let mut buf = [0_u8; I128_DIGIT_LEN];
  let mut pos = I128_DIGIT_LEN;
  let mut magnitude = coef.unsigned_abs();
  loop {
    pos -= 1;
    buf[pos] = b'0' + (magnitude % 10) as u8;
    magnitude /= 10;
    if magnitude == 0 {
      break;
    }
  }
  let digit_cnt = I128_DIGIT_LEN - pos;
  // Value = 0.<digits> * 10^exponent, where `exponent` is the decimal point
  // position after the first significant digit.
  let exponent = digit_cnt as i64 - i64::from(scale);
  let mut end = pos + digit_cnt;
  while end > pos + 1 && buf[end - 1] == b'0' {
    end -= 1;
  }
  let negative = coef < 0;
  out.clear();
  out.reserve(1 + 8 + I128_DIGIT_LEN + 1);
  out.push(if negative { KEY_NEGATIVE } else { KEY_POSITIVE });
  let body_start = out.as_mut_slice().len();
  out.extend_from_slice(&(exponent as u64 ^ (1_u64 << 63)).to_be_bytes());
  out.extend_from_slice(&buf[pos..end]);
  out.push(0);
  if negative {
    complement_from(out, body_start);
  }
  Ok(())
}

/// Bitwise-complements the key body so negative magnitudes sort first.
fn complement_from<B: TupleBuf>(out: &mut B, start: usize) {
  for byte in &mut out.as_mut_slice()[start..] {
    *byte = !*byte;
  }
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
