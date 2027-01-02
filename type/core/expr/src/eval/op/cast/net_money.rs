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
  let invalid = || {
    Error::InvalidText(Box::new(InvalidTextData {
      ty: "money",
      value: String::from(raw.trim()),
    }))
  };
  let mut text = raw.trim_ascii();
  let mut negative = false;
  let mut paren = false;
  if let Some(inner) = text
    .strip_prefix('(')
    .and_then(|rest| rest.strip_suffix(')'))
  {
    negative = true;
    paren = true;
    text = inner.trim_ascii();
  }
  let mut seen_currency = false;
  let mut seen_sign = false;
  loop {
    text = text.trim_ascii_start();
    if !seen_currency && let Some(rest) = text.strip_prefix('$') {
      seen_currency = true;
      text = rest;
      continue;
    }
    if !paren && !seen_sign {
      if let Some(rest) = text.strip_prefix('-') {
        seen_sign = true;
        negative = true;
        text = rest;
        continue;
      }
      if let Some(rest) = text.strip_prefix('+') {
        seen_sign = true;
        text = rest;
        continue;
      }
    }
    break;
  }
  text = text.trim_ascii();
  let mut digit_text = String::with_capacity(text.len() + 1);
  if negative {
    digit_text.push('-');
  }
  let mut seen_digit = false;
  let mut seen_dot = false;
  let mut last_was_group = false;
  for ch in text.chars() {
    if ch.is_ascii_digit() {
      seen_digit = true;
      last_was_group = false;
      digit_text.push(ch);
    } else if ch == '.' && !seen_dot && !last_was_group {
      seen_dot = true;
      digit_text.push('.');
    } else if (ch == ',' || ch == '_') && seen_digit && !seen_dot && !last_was_group {
      last_was_group = true;
    } else {
      return Err(invalid());
    }
  }
  if !seen_digit || last_was_group {
    return Err(invalid());
  }
  SqlDecimal::from_str(&digit_text).map_err(|_| invalid())
}
