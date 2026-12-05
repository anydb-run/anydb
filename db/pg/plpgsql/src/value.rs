//! Scalar evaluation shared by assignments, conditions and `RAISE`.
//!
//! Only operators the language itself defines are evaluated here. Anything
//! owned by the executor (type I/O, built-in functions, casts) is compiled
//! into a host expression instead, so this module stays small and free of
//! catalog lookups.

use core::cmp::Ordering;

use anydb_base::{
  JsonbRef, OwnedDatum, SQLSTATE_NUMERIC_OUT_OF_RANGE, write_date, write_time, write_time_tz,
};

use crate::error::{Error, Result};

/// Binary operators the interpreter evaluates directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
  /// `+`.
  Add,
  /// `-`.
  Sub,
  /// `*`.
  Mul,
  /// `/`.
  Div,
  /// `%`.
  Rem,
  /// `^`.
  Pow,
  /// `||`.
  Concat,
  /// `=`.
  Eq,
  /// `<>` or `!=`.
  Ne,
  /// `<`.
  Lt,
  /// `<=`.
  Le,
  /// `>`.
  Gt,
  /// `>=`.
  Ge,
  /// SQL `AND`.
  And,
  /// SQL `OR`.
  Or,
}

impl BinOp {
  /// SQL spelling used when an operator is delegated to the host.
  pub const fn sql_text(self) -> &'static str {
    match self {
      Self::Add => "+",
      Self::Sub => "-",
      Self::Mul => "*",
      Self::Div => "/",
      Self::Rem => "%",
      Self::Pow => "^",
      Self::Concat => "||",
      Self::Eq => "=",
      Self::Ne => "<>",
      Self::Lt => "<",
      Self::Le => "<=",
      Self::Gt => ">",
      Self::Ge => ">=",
      Self::And => "AND",
      Self::Or => "OR",
    }
  }
}

/// Unary operators the interpreter evaluates directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnOp {
  /// Unary `+`.
  Plus,
  /// Unary `-`.
  Neg,
  /// Boolean `NOT`.
  Not,
}

impl UnOp {
  /// SQL spelling used when an operator is delegated to the host.
  pub const fn sql_text(self) -> &'static str {
    match self {
      Self::Plus => "+",
      Self::Neg => "-",
      Self::Not => "NOT",
    }
  }
}

/// A numeric view of a datum.
#[derive(Debug, Clone, Copy)]
enum Num {
  /// Signed integer widened to `i128`.
  Int(i128),
  /// Floating point.
  Float(f64),
}

impl Num {
  fn as_float(self) -> f64 {
    match self {
      Self::Int(value) => value as f64,
      Self::Float(value) => value,
    }
  }
}

/// Borrows a datum as a number.
fn number(value: &OwnedDatum) -> Option<Num> {
  Some(match value {
    OwnedDatum::Int1(v) => Num::Int(i128::from(*v)),
    OwnedDatum::Uint1(v) => Num::Int(i128::from(*v)),
    OwnedDatum::Int2(v) => Num::Int(i128::from(*v)),
    OwnedDatum::Uint2(v) => Num::Int(i128::from(*v)),
    OwnedDatum::Int4(v) => Num::Int(i128::from(*v)),
    OwnedDatum::Uint4(v) => Num::Int(i128::from(*v)),
    OwnedDatum::Int8(v) => Num::Int(i128::from(*v)),
    OwnedDatum::Uint8(v) => Num::Int(i128::from(*v)),
    OwnedDatum::Int128(v) => Num::Int(*v),
    OwnedDatum::Uint128(v) => Num::Int(i128::try_from(*v).ok()?),
    OwnedDatum::Float4(v) => Num::Float(f64::from(*v)),
    OwnedDatum::Float8(v) => Num::Float(*v),
    OwnedDatum::Oid(v) => Num::Int(i128::from(*v)),
    _ => return None,
  })
}

/// Narrows an `i128` result to the smallest owning integer variant.
fn int_datum(value: i128) -> Result<OwnedDatum> {
  if let Ok(value) = i32::try_from(value) {
    Ok(OwnedDatum::Int4(value))
  } else if let Ok(value) = i64::try_from(value) {
    Ok(OwnedDatum::Int8(value))
  } else {
    Ok(OwnedDatum::Int128(value))
  }
}

/// Reports integer overflow in the PostgreSQL class.
fn overflow() -> Error {
  Error::raise(SQLSTATE_NUMERIC_OUT_OF_RANGE, "integer out of range")
}

/// Formats a datum as PostgreSQL text for messages and dynamic SQL.
pub fn format_datum(value: &OwnedDatum) -> String {
  match value {
    OwnedDatum::Null => String::new(),
    OwnedDatum::Bool(value) => (if *value { "true" } else { "false" }).to_owned(),
    OwnedDatum::Int1(value) => value.to_string(),
    OwnedDatum::Uint1(value) => value.to_string(),
    OwnedDatum::Int2(value) => value.to_string(),
    OwnedDatum::Uint2(value) => value.to_string(),
    OwnedDatum::Int4(value) => value.to_string(),
    OwnedDatum::Uint4(value) => value.to_string(),
    OwnedDatum::Int8(value) => value.to_string(),
    OwnedDatum::Uint8(value) => value.to_string(),
    OwnedDatum::Int128(value) => value.to_string(),
    OwnedDatum::Uint128(value) => value.to_string(),
    OwnedDatum::Float4(value) => value.to_string(),
    OwnedDatum::Float8(value) => value.to_string(),
    OwnedDatum::Text(value) => value.to_string(),
    OwnedDatum::Bytea(value) => {
      let mut out = String::with_capacity(value.len() * 2 + 2);
      out.push_str("\\x");
      for byte in value.as_slice() {
        out.push(char::from_digit(u32::from(*byte >> 4), 16).unwrap_or('0'));
        out.push(char::from_digit(u32::from(*byte & 0xf), 16).unwrap_or('0'));
      }
      out
    }
    OwnedDatum::Uuid(value) => value.to_string(),
    OwnedDatum::Timestamp(value) => value.to_string(),
    OwnedDatum::Date(value) => {
      let mut out = String::new();
      let _ = write_date(&mut out, *value);
      out
    }
    OwnedDatum::Time(value) => {
      let mut out = String::new();
      let _ = write_time(&mut out, *value);
      out
    }
    OwnedDatum::TimeTz(value, offset) => {
      let mut out = String::new();
      let _ = write_time_tz(&mut out, *value, *offset);
      out
    }
    OwnedDatum::Interval(value) => value.to_string(),
    OwnedDatum::Vector(value) => {
      let mut out = String::from("[");
      for (idx, item) in value.iter().enumerate() {
        if idx != 0 {
          out.push(',');
        }
        out.push_str(&item.to_string());
      }
      out.push(']');
      out
    }
    OwnedDatum::Oid(value) => value.to_string(),
    OwnedDatum::Jsonb(value) => {
      if let Some(jb) = JsonbRef::from_bytes(value.as_slice()) {
        let mut raw = Vec::with_capacity(value.len());
        jb.write_json(&mut raw);
        String::from_utf8(raw).unwrap_or_default()
      } else {
        String::from_utf8_lossy(value).into_owned()
      }
    }
    OwnedDatum::Inet(value) => value.to_string(),
    OwnedDatum::Numeric(value) => value.to_string(),
    OwnedDatum::Array(value) => value.to_string(),
  }
}

/// Borrows a text value.
pub fn as_text(value: &OwnedDatum) -> Result<&str> {
  match value {
    OwnedDatum::Text(text) => Ok(text.as_str()),
    _ => Err(Error::TypeMismatch(format!(
      "expected text, found {}",
      type_name(value)
    ))),
  }
}

/// Human-readable type name for diagnostics.
pub fn type_name(value: &OwnedDatum) -> &'static str {
  value
    .sql_type()
    .map_or("unknown", |sql_type| sql_type.name())
}

/// Converts a datum to `i64`, rejecting fractional or out-of-range values.
pub fn to_i64(value: &OwnedDatum) -> Result<i64> {
  match number(value) {
    Some(Num::Int(raw)) => i64::try_from(raw).map_err(|_| overflow()),
    Some(Num::Float(raw)) if raw.fract() == 0.0 && raw.is_finite() => {
      i64::try_from(raw as i128).map_err(|_| overflow())
    }
    _ => Err(Error::TypeMismatch(format!(
      "expected integer, found {}",
      type_name(value)
    ))),
  }
}

/// Evaluates a datum as a boolean, treating `NULL` as false.
pub fn truth(value: &OwnedDatum) -> Result<bool> {
  match value {
    OwnedDatum::Null => Ok(false),
    OwnedDatum::Bool(value) => Ok(*value),
    _ => Err(Error::TypeMismatch(format!(
      "expected boolean, found {}",
      type_name(value)
    ))),
  }
}

/// Three-valued boolean view: `None` is SQL `NULL`.
pub fn bool3(value: &OwnedDatum) -> Result<Option<bool>> {
  match value {
    OwnedDatum::Null => Ok(None),
    OwnedDatum::Bool(value) => Ok(Some(*value)),
    _ => Err(Error::TypeMismatch(format!(
      "expected boolean, found {}",
      type_name(value)
    ))),
  }
}

/// SQL `AND` over two values.
pub fn bool_and(lhs: &OwnedDatum, rhs: &OwnedDatum) -> Result<OwnedDatum> {
  Ok(match (bool3(lhs)?, bool3(rhs)?) {
    (Some(false), _) | (_, Some(false)) => OwnedDatum::Bool(false),
    (Some(true), Some(true)) => OwnedDatum::Bool(true),
    _ => OwnedDatum::Null,
  })
}

/// SQL `OR` over two values.
pub fn bool_or(lhs: &OwnedDatum, rhs: &OwnedDatum) -> Result<OwnedDatum> {
  Ok(match (bool3(lhs)?, bool3(rhs)?) {
    (Some(true), _) | (_, Some(true)) => OwnedDatum::Bool(true),
    (Some(false), Some(false)) => OwnedDatum::Bool(false),
    _ => OwnedDatum::Null,
  })
}

/// SQL `NOT`.
pub fn bool_not(value: &OwnedDatum) -> Result<OwnedDatum> {
  Ok(match bool3(value)? {
    Some(value) => OwnedDatum::Bool(!value),
    None => OwnedDatum::Null,
  })
}

/// Compares two datums, returning `None` when either side is `NULL`.
pub fn compare(lhs: &OwnedDatum, rhs: &OwnedDatum) -> Result<Option<Ordering>> {
  if lhs.is_null() || rhs.is_null() {
    return Ok(None);
  }
  if let (Some(left), Some(right)) = (number(lhs), number(rhs)) {
    return Ok(match (left, right) {
      (Num::Int(left), Num::Int(right)) => Some(left.cmp(&right)),
      _ => Some(cmp_float(left.as_float(), right.as_float())),
    });
  }
  let ordering = match (lhs, rhs) {
    (OwnedDatum::Bool(left), OwnedDatum::Bool(right)) => left.cmp(right),
    (OwnedDatum::Text(left), OwnedDatum::Text(right)) => left.as_str().cmp(right.as_str()),
    (OwnedDatum::Bytea(left), OwnedDatum::Bytea(right)) => left.as_slice().cmp(right.as_slice()),
    (OwnedDatum::Uuid(left), OwnedDatum::Uuid(right)) => left.cmp(right),
    (OwnedDatum::Timestamp(left), OwnedDatum::Timestamp(right)) => left.cmp(right),
    (OwnedDatum::Date(left), OwnedDatum::Date(right)) => left.cmp(right),
    (OwnedDatum::Time(left), OwnedDatum::Time(right)) => left.cmp(right),
    _ => {
      return Err(Error::TypeMismatch(format!(
        "cannot compare {} with {}",
        type_name(lhs),
        type_name(rhs)
      )));
    }
  };
  Ok(Some(ordering))
}

/// Applies a comparison operator.
pub fn compare_op(op: BinOp, lhs: &OwnedDatum, rhs: &OwnedDatum) -> Result<OwnedDatum> {
  let Some(ordering) = compare(lhs, rhs)? else {
    return Ok(OwnedDatum::Null);
  };
  let value = match op {
    BinOp::Eq => ordering == Ordering::Equal,
    BinOp::Ne => ordering != Ordering::Equal,
    BinOp::Lt => ordering == Ordering::Less,
    BinOp::Le => ordering != Ordering::Greater,
    BinOp::Gt => ordering == Ordering::Greater,
    BinOp::Ge => ordering != Ordering::Less,
    _ => return Err(Error::Internal("non-comparison operator")),
  };
  Ok(OwnedDatum::Bool(value))
}

/// Evaluates a binary operator.
pub fn binary(op: BinOp, lhs: &OwnedDatum, rhs: &OwnedDatum) -> Result<OwnedDatum> {
  match op {
    BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
      compare_op(op, lhs, rhs)
    }
    BinOp::And => bool_and(lhs, rhs),
    BinOp::Or => bool_or(lhs, rhs),
    BinOp::Concat => {
      if lhs.is_null() || rhs.is_null() {
        return Ok(OwnedDatum::Null);
      }
      // PostgreSQL resolves `text || anynonarray` through an implicit cast, so
      // accept the same shape here and format the non-text side.
      if (matches!(lhs, OwnedDatum::Text(_)) || matches!(rhs, OwnedDatum::Text(_)))
        && !matches!(lhs, OwnedDatum::Array(_))
        && !matches!(rhs, OwnedDatum::Array(_))
      {
        let left = format_datum(lhs);
        let right = format_datum(rhs);
        let mut out = String::with_capacity(left.len() + right.len());
        out.push_str(&left);
        out.push_str(&right);
        return Ok(OwnedDatum::Text(out.into()));
      }
      Err(Error::TypeMismatch(format!(
        "cannot concatenate {} with {}",
        type_name(lhs),
        type_name(rhs)
      )))
    }
    BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Rem | BinOp::Pow => {
      arithmetic(op, lhs, rhs)
    }
  }
}

/// Evaluates arithmetic with SQL `NULL` propagation.
fn arithmetic(op: BinOp, lhs: &OwnedDatum, rhs: &OwnedDatum) -> Result<OwnedDatum> {
  let (Some(left), Some(right)) = (number(lhs), number(rhs)) else {
    if lhs.is_null() || rhs.is_null() {
      return Ok(OwnedDatum::Null);
    }
    return Err(Error::TypeMismatch(format!(
      "cannot apply arithmetic to {} and {}",
      type_name(lhs),
      type_name(rhs)
    )));
  };
  if matches!(left, Num::Float(_)) || matches!(right, Num::Float(_)) {
    let left = left.as_float();
    let right = right.as_float();
    let value = match op {
      BinOp::Add => left + right,
      BinOp::Sub => left - right,
      BinOp::Mul => left * right,
      BinOp::Div => {
        if right == 0.0 {
          return Err(Error::DivisionByZero);
        }
        left / right
      }
      BinOp::Rem => {
        if right == 0.0 {
          return Err(Error::DivisionByZero);
        }
        left % right
      }
      BinOp::Pow => left.powf(right),
      _ => return Err(Error::Internal("non-arithmetic operator")),
    };
    return Ok(OwnedDatum::Float8(value));
  }
  let (Num::Int(left), Num::Int(right)) = (left, right) else {
    return Err(Error::Internal("mixed numeric view"));
  };
  let value = match op {
    BinOp::Add => left.checked_add(right).ok_or_else(overflow)?,
    BinOp::Sub => left.checked_sub(right).ok_or_else(overflow)?,
    BinOp::Mul => left.checked_mul(right).ok_or_else(overflow)?,
    BinOp::Div => {
      if right == 0 {
        return Err(Error::DivisionByZero);
      }
      left.checked_div(right).ok_or_else(overflow)?
    }
    BinOp::Rem => {
      if right == 0 {
        return Err(Error::DivisionByZero);
      }
      left.checked_rem(right).ok_or_else(overflow)?
    }
    BinOp::Pow => return Ok(OwnedDatum::Float8((left as f64).powf(right as f64))),
    _ => return Err(Error::Internal("non-arithmetic operator")),
  };
  if let Some((min, max)) = signed_bound(lhs, rhs)
    && (value < min || value > max)
  {
    return Err(overflow());
  }
  int_datum(value)
}

/// PostgreSQL's total float order: NaN equals NaN and sorts above `+inf`.
fn cmp_float(left: f64, right: f64) -> Ordering {
  match left.partial_cmp(&right) {
    Some(ordering) => ordering,
    None if left.is_nan() && right.is_nan() => Ordering::Equal,
    None if left.is_nan() => Ordering::Greater,
    None => Ordering::Less,
  }
}

/// The narrowing bound PostgreSQL applies to signed integer arithmetic.
fn signed_bound(lhs: &OwnedDatum, rhs: &OwnedDatum) -> Option<(i128, i128)> {
  let rank = |value: &OwnedDatum| match value {
    OwnedDatum::Int8(_) => Some(3_u8),
    OwnedDatum::Int4(_) => Some(2),
    OwnedDatum::Int2(_) | OwnedDatum::Int1(_) => Some(1),
    _ => None,
  };
  let (left, right) = (rank(lhs)?, rank(rhs)?);
  Some(match left.max(right) {
    3 => (i128::from(i64::MIN), i128::from(i64::MAX)),
    _ => (i128::from(i32::MIN), i128::from(i32::MAX)),
  })
}

/// Evaluates a unary operator.
pub fn unary(op: UnOp, value: &OwnedDatum) -> Result<OwnedDatum> {
  match op {
    UnOp::Not => bool_not(value),
    UnOp::Plus => match number(value) {
      Some(_) => Ok(value.clone()),
      None if value.is_null() => Ok(OwnedDatum::Null),
      None => Err(Error::TypeMismatch(format!(
        "expected number, found {}",
        type_name(value)
      ))),
    },
    UnOp::Neg => match number(value) {
      Some(Num::Int(raw)) => int_datum(raw.checked_neg().ok_or_else(overflow)?),
      Some(Num::Float(raw)) => Ok(OwnedDatum::Float8(-raw)),
      None if value.is_null() => Ok(OwnedDatum::Null),
      None => Err(Error::TypeMismatch(format!(
        "expected number, found {}",
        type_name(value)
      ))),
    },
  }
}

/// One decoded `LIKE` pattern element.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pat {
  /// `%`.
  Star,
  /// `_`.
  One,
  /// Literal character.
  Lit(char),
}

/// Decodes a pattern with the default backslash escape.
fn decode_pattern(pattern: &str) -> Vec<Pat> {
  let char_li: Vec<char> = pattern.chars().collect();
  let mut out = Vec::with_capacity(char_li.len());
  let mut idx = 0usize;
  while idx < char_li.len() {
    match char_li[idx] {
      '\\' if idx + 1 < char_li.len() => {
        out.push(Pat::Lit(char_li[idx + 1]));
        idx += 2;
      }
      '%' => {
        out.push(Pat::Star);
        idx += 1;
      }
      '_' => {
        out.push(Pat::One);
        idx += 1;
      }
      ch => {
        out.push(Pat::Lit(ch));
        idx += 1;
      }
    }
  }
  out
}

/// SQL `LIKE` / `ILIKE` matcher with greedy `%` backtracking.
///
/// Runs in `O(text + pattern)` time and space: no regular expression and no
/// recursive retry. A backslash escapes the next pattern character.
pub fn like(text: &str, pattern: &str, case_insensitive: bool) -> bool {
  let text_li: Vec<char> = text.chars().collect();
  let pattern_li = decode_pattern(pattern);
  let eq = |left: char, right: char| {
    left == right || (case_insensitive && left.eq_ignore_ascii_case(&right))
  };
  let (mut ti, mut pi) = (0usize, 0usize);
  let mut star: Option<usize> = None;
  let mut mark = 0usize;
  while ti < text_li.len() {
    match pattern_li.get(pi) {
      Some(Pat::Star) => {
        star = Some(pi);
        mark = ti;
        pi += 1;
      }
      Some(Pat::One) => {
        pi += 1;
        ti += 1;
      }
      Some(Pat::Lit(expected)) if eq(*expected, text_li[ti]) => {
        pi += 1;
        ti += 1;
      }
      _ => {
        let Some(star_pi) = star else {
          return false;
        };
        mark += 1;
        ti = mark;
        pi = star_pi + 1;
      }
    }
  }
  while pattern_li.get(pi) == Some(&Pat::Star) {
    pi += 1;
  }
  pi == pattern_li.len()
}
