//! Fory `DECIMAL` encoding bridged to [`PgNumeric`].

use anydb_base::PgNumeric;
use bigdecimal::{
  BigDecimal,
  num_bigint::{BigInt, Sign},
};

use crate::{
  error::{Error, Result},
  wire::{Reader, put_var_i32, put_var_u64},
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
pub fn put_numeric(out: &mut Vec<u8>, value: &PgNumeric) -> Result<()> {
  match value {
    PgNumeric::NaN => put_special(out, 1)?,
    PgNumeric::Infinity => put_special(out, 2)?,
    PgNumeric::NegInfinity => put_special(out, 3)?,
    PgNumeric::Small { coef, scale } => {
      let scale = i32::from(*scale);
      if !(-SCALE_MAX..=SCALE_MAX).contains(&scale) {
        return Err(Error::Value("decimal scale exceeds the Fory range"));
      }
      put_var_i32(out, scale);
      put_i128_unscaled(out, coef.get())?;
    }
    PgNumeric::Big(decimal) => {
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

fn put_i128_unscaled(out: &mut Vec<u8>, coef: i128) -> Result<()> {
  if let Ok(small) = i64::try_from(coef) {
    let zigzag = ((small << 1) ^ (small >> 63)) as u64;
    if zigzag & (1u64 << 63) == 0 {
      put_var_u64(out, zigzag << 1);
      return Ok(());
    }
  }
  put_unscaled(out, &BigInt::from(coef))
}

fn put_unscaled(out: &mut Vec<u8>, value: &BigInt) -> Result<()> {
  if let Ok(small) = i64::try_from(value) {
    let zigzag = ((small << 1) ^ (small >> 63)) as u64;
    if zigzag & (1u64 << 63) == 0 {
      put_var_u64(out, zigzag << 1);
      return Ok(());
    }
  }
  let (sign, magnitude) = value.to_bytes_le();
  if magnitude.is_empty() {
    return Err(Error::Value("decimal magnitude is empty"));
  }
  if magnitude.len() > MAGNITUDE_MAX {
    return Err(Error::Value("decimal magnitude is too large"));
  }
  let meta = ((magnitude.len() as u64) << 1) | u64::from(matches!(sign, Sign::Minus));
  put_var_u64(out, (meta << 1) | 1);
  out.extend_from_slice(&magnitude);
  Ok(())
}

/// Decodes a PostgreSQL numeric.
pub fn read_numeric(reader: &mut Reader<'_>) -> Result<PgNumeric> {
  let scale = reader.read_var_i32()?;
  if scale > SPECIAL_SCALE {
    return match scale - SPECIAL_SCALE {
      1 => Ok(PgNumeric::NaN),
      2 => Ok(PgNumeric::Infinity),
      3 => Ok(PgNumeric::NegInfinity),
      _ => Err(Error::Corrupt("decimal special scale is unknown")),
    };
  }
  if !(-SCALE_MAX..=SCALE_MAX).contains(&scale) {
    return Err(Error::Corrupt("decimal scale exceeds the Fory range"));
  }
  let unscaled = read_unscaled(reader)?;
  if let (Ok(coef), Ok(small_scale)) = (i128::try_from(&unscaled), i16::try_from(scale)) {
    return Ok(PgNumeric::small(coef, small_scale));
  }
  Ok(PgNumeric::finite(BigDecimal::new(
    unscaled,
    i64::from(scale),
  )))
}

/// Skips a PostgreSQL numeric without allocating its magnitude.
pub fn skip_numeric(reader: &mut Reader<'_>) -> Result<()> {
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

fn read_unscaled(reader: &mut Reader<'_>) -> Result<BigInt> {
  let header = reader.read_var_u64()?;
  if header & 1 == 0 {
    let zigzag = header >> 1;
    let value = ((zigzag >> 1) as i64) ^ -((zigzag & 1) as i64);
    return Ok(BigInt::from(value));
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
  let value = BigInt::from_bytes_le(Sign::Plus, magnitude);
  if value == BigInt::from(0) {
    return Err(Error::Corrupt("large decimal encoding represents zero"));
  }
  Ok(if negative { -value } else { value })
}
