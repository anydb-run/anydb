//! Fory `DECIMAL` encoding bridged to [`SqlDecimal`].

use anydb_base::SqlDecimal;
use bigdecimal::{
  BigDecimal,
  num_bigint::{BigInt, Sign},
};

use crate::{
  error::{Error, Result},
  wire::{Reader, put_var_i32, put_var_u64, zigzag_i64},
};

/// Scale value marking a PostgreSQL numeric special value.
const SPECIAL_SCALE: i32 = 20_000;
/// Largest accepted finite decimal scale.
const SCALE_MAX: i32 = 10_000;
/// Largest accepted decimal magnitude in bytes.
const MAGNITUDE_MAX: usize = 10_000;

/// Encodes a PostgreSQL numeric as a Fory decimal.
///
/// `NaN` and both infinities use a scale outside the official range so the
/// finite path stays byte-identical to Apache Fory.
pub(crate) fn put_numeric(out: &mut Vec<u8>, value: &SqlDecimal) -> Result<()> {
  match value {
    SqlDecimal::NaN => put_special(out, 1)?,
    SqlDecimal::Infinity => put_special(out, 2)?,
    SqlDecimal::NegInfinity => put_special(out, 3)?,
    SqlDecimal::Small(small) => {
      let scale = i32::from(small.scale());
      if !(-SCALE_MAX..=SCALE_MAX).contains(&scale) {
        return Err(Error::Value("decimal scale exceeds the Fory range"));
      }
      put_var_i32(out, scale);
      put_i128_unscaled(out, small.coef())?;
    }
    SqlDecimal::Big(decimal) => {
      let (unscaled, scale) = decimal.as_bigint_and_exponent();
      let scale =
        i32::try_from(scale).map_err(|_| Error::Value("decimal scale is out of range"))?;
      if !(-SCALE_MAX..=SCALE_MAX).contains(&scale) {
        return Err(Error::Value("decimal scale exceeds the Fory range"));
      }
      put_var_i32(out, scale);
      put_unscaled(out, &unscaled)?;
    }
  }
  Ok(())
}

fn put_special(out: &mut Vec<u8>, code: i32) -> Result<()> {
  put_var_i32(out, SPECIAL_SCALE + code);
  Ok(())
}

/// Writes the inline small form, returning whether the coefficient fits it.
fn put_small_unscaled(out: &mut Vec<u8>, value: i64) -> bool {
  let zigzag = zigzag_i64(value);
  if zigzag & (1u64 << 63) != 0 {
    return false;
  }
  put_var_u64(out, zigzag << 1);
  true
}

/// Writes a sign and little-endian magnitude in the explicit-length form.
fn put_large_unscaled(out: &mut Vec<u8>, negative: bool, magnitude: &[u8]) -> Result<()> {
  if magnitude.len() > MAGNITUDE_MAX {
    return Err(Error::Value("decimal magnitude is too large"));
  }
  let meta = ((magnitude.len() as u64) << 1) | u64::from(negative);
  put_var_u64(out, (meta << 1) | 1);
  out.extend_from_slice(magnitude);
  Ok(())
}

fn put_i128_unscaled(out: &mut Vec<u8>, coef: i128) -> Result<()> {
  if let Ok(small) = i64::try_from(coef)
    && put_small_unscaled(out, small)
  {
    return Ok(());
  }
  // Encode the magnitude directly from the i128 bit pattern on the stack;
  // only the `Big` variant with a real arbitrary-precision coefficient needs
  // a heap allocation. A zero coefficient always fits the small form.
  let raw = coef.unsigned_abs().to_le_bytes();
  let len = raw
    .iter()
    .rposition(|&byte| byte != 0)
    .map_or(0, |index| index + 1);
  put_large_unscaled(out, coef < 0, &raw[..len])
}

fn put_unscaled(out: &mut Vec<u8>, value: &BigInt) -> Result<()> {
  if let Ok(small) = i64::try_from(value)
    && put_small_unscaled(out, small)
  {
    return Ok(());
  }
  let (sign, magnitude) = value.to_bytes_le();
  put_large_unscaled(out, matches!(sign, Sign::Minus), &magnitude)
}

/// Decodes a PostgreSQL numeric.
pub(crate) fn read_numeric(reader: &mut Reader<'_>) -> Result<SqlDecimal> {
  let scale = reader.read_var_i32()?;
  if scale > SPECIAL_SCALE {
    return match scale - SPECIAL_SCALE {
      1 => Ok(SqlDecimal::NaN),
      2 => Ok(SqlDecimal::Infinity),
      3 => Ok(SqlDecimal::NegInfinity),
      _ => Err(Error::Corrupt("decimal special scale is unknown")),
    };
  }
  if !(-SCALE_MAX..=SCALE_MAX).contains(&scale) {
    return Err(Error::Corrupt("decimal scale exceeds the Fory range"));
  }
  match read_unscaled(reader)? {
    // The scale was range-checked above, so it always fits the small form.
    Unscaled::Inline(coef) => Ok(SqlDecimal::small(coef, scale as i16)),
    Unscaled::Big(unscaled) => Ok(SqlDecimal::finite(BigDecimal::new(
      unscaled,
      i64::from(scale),
    ))),
  }
}

/// Skips a PostgreSQL numeric without allocating its magnitude.
pub(crate) fn skip_numeric(reader: &mut Reader<'_>) -> Result<()> {
  let scale = reader.read_var_i32()?;
  if scale > SPECIAL_SCALE {
    return match scale - SPECIAL_SCALE {
      1..=3 => Ok(()),
      _ => Err(Error::Corrupt("decimal special scale is unknown")),
    };
  }
  if !(-SCALE_MAX..=SCALE_MAX).contains(&scale) {
    return Err(Error::Corrupt("decimal scale exceeds the Fory range"));
  }
  let header = reader.read_var_u64()?;
  if header & 1 == 0 {
    return Ok(());
  }
  let len =
    usize::try_from((header >> 1) >> 1).map_err(|_| Error::Corrupt("decimal length overflows"))?;
  if len == 0 || len > MAGNITUDE_MAX {
    return Err(Error::Corrupt("decimal magnitude length is invalid"));
  }
  reader.skip(len)
}

enum Unscaled {
  Inline(i128),
  Big(BigInt),
}

fn read_unscaled(reader: &mut Reader<'_>) -> Result<Unscaled> {
  let header = reader.read_var_u64()?;
  if header & 1 == 0 {
    let zigzag = header >> 1;
    let value = ((zigzag >> 1) as i64) ^ -((zigzag & 1) as i64);
    return Ok(Unscaled::Inline(i128::from(value)));
  }
  let meta = header >> 1;
  let negative = meta & 1 != 0;
  let len = usize::try_from(meta >> 1).map_err(|_| Error::Corrupt("decimal length overflows"))?;
  if len == 0 || len > MAGNITUDE_MAX {
    return Err(Error::Corrupt("decimal magnitude length is invalid"));
  }
  let magnitude = reader.take(len)?;
  if magnitude.last() == Some(&0) {
    return Err(Error::Corrupt("decimal magnitude is not canonical"));
  }
  if len <= 16 {
    let mut raw = [0u8; 16];
    raw[..len].copy_from_slice(magnitude);
    let value = u128::from_le_bytes(raw);
    if value == 0 {
      return Err(Error::Corrupt("large decimal encoding represents zero"));
    }
    if negative {
      const I128_MIN_MAGNITUDE: u128 = 1u128 << 127;
      if value <= I128_MIN_MAGNITUDE {
        let signed = if value == I128_MIN_MAGNITUDE {
          i128::MIN
        } else {
          -(value as i128)
        };
        return Ok(Unscaled::Inline(signed));
      }
    } else if let Ok(signed) = i128::try_from(value) {
      return Ok(Unscaled::Inline(signed));
    }
  }
  let value = BigInt::from_bytes_le(Sign::Plus, magnitude);
  Ok(Unscaled::Big(if negative { -value } else { value }))
}
