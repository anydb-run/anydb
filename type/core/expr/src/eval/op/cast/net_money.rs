//! Network address (`inet`/`cidr`) and fixed-precision `money` cast helpers.

use core::str::FromStr;
use std::borrow::Cow;

use anydb_base::{Datum, SqlDecimal, parse_inet};

use super::{to_numeric, type_name};
use crate::error::{Error, InvalidTextData, Result, TypeMismatchData};

/// Casts to `inet` or `cidr`.
pub(super) fn cast_to_inet(value: Datum<'_>) -> Result<Datum<'static>> {
  match value {
    Datum::Inet(value) => Ok(Datum::Inet(value)),
    Datum::Text(raw) => parse_inet(raw).map(Datum::Inet).ok_or_else(|| {
      Error::InvalidText(Box::new(InvalidTextData {
        ty: "inet",
        value: String::from(raw.trim()),
      }))
    }),
    other => Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "inet",
      actual: type_name(other),
    }))),
  }
}

/// Converts a datum to the numeric payload that backs `money`.
///
/// Money values are modelled as fixed-precision numerics, so integer, float
/// and numeric inputs convert exactly like `numeric`, while text accepts the
/// PostgreSQL money spellings (`$1,234.56`, `(1,234.56)`, `-$1.00`).
pub(super) fn to_money(datum: Datum<'_>) -> Result<SqlDecimal> {
  match datum {
    Datum::Text(raw) => parse_money_text(raw),
    other => to_numeric(other).map(Cow::into_owned),
  }
}

/// Parses one PostgreSQL `money` input literal.
pub(super) fn parse_money_text(raw: &str) -> Result<SqlDecimal> {
  let mut text = raw.trim_ascii();
  let mut negative = false;
  if let Some(inner) = text
    .strip_prefix('(')
    .and_then(|rest| rest.strip_suffix(')'))
  {
    negative = true;
    text = inner.trim_ascii();
  }
  let mut digit_text = String::with_capacity(text.len() + 1);
  let mut seen_digit = false;
  let mut seen_sign = false;
  for ch in text.chars() {
    match ch {
      '$' | ',' | '_' | ' ' => {}
      '-' | '+' if !seen_digit && !seen_sign => {
        seen_sign = true;
        if ch == '-' {
          negative = !negative;
        }
      }
      // A second sign or an interior sign is not a money literal.
      '-' | '+' => {
        return Err(Error::InvalidText(Box::new(InvalidTextData {
          ty: "money",
          value: String::from(raw.trim()),
        })));
      }
      other => {
        seen_digit = true;
        digit_text.push(other);
      }
    }
  }
  if negative {
    digit_text.insert(0, '-');
  }
  SqlDecimal::from_str(&digit_text).map_err(|_| {
    Error::InvalidText(Box::new(InvalidTextData {
      ty: "money",
      value: String::from(raw.trim()),
    }))
  })
}
