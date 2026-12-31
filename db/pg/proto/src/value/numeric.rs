//! Adapt the PostgreSQL NUMERIC wire format to the engine decimal type.

use anydb_base::SqlDecimal;
use pg_numeric_wire::{Numeric, Special, error::Error};

use crate::{
  error::{ProtoError, Result},
  limit::MAX_FRAME_LEN,
};

fn numeric_error(error: Error) -> ProtoError {
  match error {
    Error::Length { need, got } if got > need => ProtoError::Trailing(got - need),
    Error::Length { need, got } => ProtoError::Eof { need, got },
    Error::Scale(scale) => ProtoError::LengthLimit {
      what: "numeric scale",
      len: usize::try_from(scale).unwrap_or(usize::MAX),
    },
    Error::Weight => ProtoError::BadValue("numeric weight"),
    Error::Count(count) => ProtoError::BadNumber("numeric digits", count),
    Error::Sign => ProtoError::BadValue("numeric sign"),
    Error::Digit => ProtoError::BadValue("numeric digit"),
    Error::Precision => ProtoError::BadValue("numeric"),
    Error::TextLimit(len) => ProtoError::LengthLimit {
      what: "numeric array bytes",
      len,
    },
  }
}

pub(crate) fn write_numeric_binary(out: &mut Vec<u8>, value: &SqlDecimal) -> Result<()> {
  match value {
    SqlDecimal::NaN => Special::NaN.write(out),
    SqlDecimal::Infinity => Special::Infinity.write(out),
    SqlDecimal::NegInfinity => Special::NegInfinity.write(out),
    SqlDecimal::Small(small) => {
      Numeric::write_i128(out, small.coef(), small.scale()).map_err(numeric_error)?;
    }
    SqlDecimal::Big(big) => {
      let (coef, scale) = big.as_bigint_and_scale();
      // The engine also promotes small coefficients when the scale exceeds 38.
      if scale >= 0
        && let Ok(scale) = i16::try_from(scale)
        && let Ok(coef) = i128::try_from(coef.as_ref())
      {
        Numeric::write_i128(out, coef, scale).map_err(numeric_error)?;
      } else {
        Numeric::write_coefficient(out, &coef.to_string(), scale).map_err(numeric_error)?;
      }
    }
  }
  Ok(())
}

pub(crate) fn read_numeric_binary(raw: &[u8]) -> Result<SqlDecimal> {
  to_decimal(Numeric::decode(raw).map_err(numeric_error)?)
}

fn to_decimal(value: Numeric) -> Result<SqlDecimal> {
  Ok(match value {
    Numeric::Special(Special::NaN) => SqlDecimal::NaN,
    Numeric::Special(Special::Infinity) => SqlDecimal::Infinity,
    Numeric::Special(Special::NegInfinity) => SqlDecimal::NegInfinity,
    Numeric::Small(coef, scale) => SqlDecimal::small(coef, scale),
    Numeric::Decimal(text) => text.parse().map_err(|_| ProtoError::BadValue("numeric"))?,
  })
}

/// Cumulative expanded NUMERIC text quota for one binary Bind message.
pub struct NumericBudget {
  limit: usize,
  remaining: usize,
  text: String,
}

impl Default for NumericBudget {
  fn default() -> Self {
    Self::new(MAX_FRAME_LEN)
  }
}

impl NumericBudget {
  /// Restricts a message to at most `limit` expanded bytes, capped at the frame limit.
  pub fn new(limit: usize) -> Self {
    let limit = limit.min(MAX_FRAME_LEN);
    Self {
      limit,
      remaining: limit,
      text: String::new(),
    }
  }

  fn error(&self, error: Error, what: &'static str) -> ProtoError {
    match error {
      Error::TextLimit(need) => ProtoError::LengthLimit {
        what,
        len: self.limit - self.remaining + need,
      },
      other => numeric_error(other),
    }
  }

  /// Decodes a binary NUMERIC scalar against the same quota as all array elements.
  pub fn decode_scalar(&mut self, raw: &[u8]) -> Result<SqlDecimal> {
    let value = Numeric::decode_with_budget(raw, &mut self.remaining)
      .map_err(|e| self.error(e, "numeric bytes"))?;
    to_decimal(value)
  }

  pub(super) fn element(&mut self, raw: &[u8]) -> Result<&[u8]> {
    Numeric::decode_text_into(raw, &mut self.text, &mut self.remaining)
      .map_err(|e| self.error(e, "numeric array bytes"))?;
    Ok(self.text.as_bytes())
  }
}
