//! Order-preserving key codec for PostgreSQL `numeric` values.

use anydb_base::SqlDecimal;
use ordkey::encode_i64_arr;

use crate::{
  error::{Error, Result},
  key_codec::TupleBuf,
};

/// Stack buffer large enough for one unsigned 128-bit coefficient.
const I128_DIGIT_LEN: usize = 40;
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
      out.extend_from_slice(&encode_i64_arr(exponent));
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
  out.extend_from_slice(&encode_i64_arr(exponent));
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
