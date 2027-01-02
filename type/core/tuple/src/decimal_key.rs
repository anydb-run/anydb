//! Order-preserving Base-100 BCD key codec for PostgreSQL `numeric` values.

use anydb_base::SqlDecimal;
use ordkey::{
  NUMERIC_KEY_INFINITY, NUMERIC_KEY_NAN, NUMERIC_KEY_NEG_INFINITY, NUMERIC_KEY_ZERO,
  emit_base100_pairs, encode_decimal_i128_base100,
};

use crate::{
  error::{Error, Result},
  key_codec::{TupleBuf, TupleKeySink},
};

/// Encodes `(mantissa, scale)` directly into Base-100 BCD order-preserving
/// bytes matching [`encode_numeric_key_into`], without heap allocation.
pub fn encode_small_numeric_key_into<B: TupleBuf>(
  mantissa: i128,
  scale: u32,
  out: &mut B,
) -> Result<()> {
  encode_decimal_i128_base100(mantissa, i64::from(scale), &mut TupleKeySink(out))
    .map_err(|_| Error::NumericKeyExponent)
}

/// Order-preserving key bytes for PostgreSQL `numeric`, appended to `out`.
///
/// The key starts with a rank byte (`-Infinity < negative < zero < positive <
/// Infinity < NaN`), then an adjusted Base-100 exponent and Base-100 BCD digits
/// (`0x01..=0x64`) terminated by `0x00`. Negative bodies are bitwise complemented
/// so larger magnitudes sort first while equal values (`1.5` and `1.50`) share
/// one key.
pub fn encode_numeric_key_into<B: TupleBuf>(value: &SqlDecimal, out: &mut B) -> Result<()> {
  match value {
    SqlDecimal::NaN => {
      out.push(NUMERIC_KEY_NAN);
      Ok(())
    }
    SqlDecimal::Infinity => {
      out.push(NUMERIC_KEY_INFINITY);
      Ok(())
    }
    SqlDecimal::NegInfinity => {
      out.push(NUMERIC_KEY_NEG_INFINITY);
      Ok(())
    }
    // Zero and negative zero share the positive zero rank.
    _ if value.is_zero() => {
      out.push(NUMERIC_KEY_ZERO);
      Ok(())
    }
    SqlDecimal::Small(small) => encode_decimal_i128_base100(
      small.coef(),
      i64::from(small.scale()),
      &mut TupleKeySink(out),
    )
    .map_err(|_| Error::NumericKeyExponent),
    SqlDecimal::Big(decimal) => {
      let negative = value.is_negative();
      let (coef, exp) = decimal.as_bigint_and_exponent();
      let e10 = exp.checked_neg().ok_or(Error::NumericKeyExponent)?;
      let (lsb_100, pairs) = if e10.rem_euclid(2) != 0 {
        let e10_even = e10.checked_sub(1).ok_or(Error::NumericKeyExponent)?;
        let mag = coef.magnitude() * 10_u8;
        (e10_even.div_euclid(2), mag.to_radix_be(100))
      } else {
        (e10.div_euclid(2), coef.magnitude().to_radix_be(100))
      };
      let pair_len = i64::try_from(pairs.len()).map_err(|_| Error::NumericKeyExponent)?;
      let exp100 = lsb_100
        .checked_add(pair_len)
        .ok_or(Error::NumericKeyExponent)?;
      emit_base100_pairs(negative, exp100, &pairs, &mut TupleKeySink(out))
        .map_err(|_| Error::NumericKeyExponent)
    }
  }
}
