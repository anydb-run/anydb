//! One synthesized catalog row and its scalar values.

use anydb_base::SqlType;

/// One value in a synthesized system row.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
  /// SQL `NULL`.
  Null,
  /// `bool`.
  Bool(bool),
  /// `int2`/`int4`/`int8`/`oid` value.
  Int(i64),
  /// `float4`/`float8` value.
  Float(f64),
  /// `text`, `name` or `"char"` value.
  Text(String),
  /// `numeric` value kept in PostgreSQL text notation.
  Numeric(String),
}

impl Value {
  /// `NULL`.
  pub const NULL: Self = Self::Null;

  /// Builds a text value.
  pub fn text(value: impl Into<String>) -> Self {
    Self::Text(value.into())
  }

  /// Builds an OID value.
  pub fn oid(value: u32) -> Self {
    Self::Int(i64::from(value))
  }

  /// Builds a boolean value.
  pub const fn bool(value: bool) -> Self {
    Self::Bool(value)
  }

  /// Builds an integer value.
  pub const fn int(value: i64) -> Self {
    Self::Int(value)
  }

  /// Builds a `numeric` value from an unsigned byte-second counter.
  pub fn numeric_u128(value: u128) -> Self {
    let mut digit = value.to_string();
    if digit.is_empty() {
      digit.push('0');
    }
    Self::Numeric(digit)
  }

  /// Whether this is `NULL`.
  pub const fn is_null(&self) -> bool {
    matches!(self, Self::Null)
  }

  /// Borrows text, if this holds text.
  pub fn as_text(&self) -> Option<&str> {
    match self {
      Self::Text(text) | Self::Numeric(text) => Some(text),
      _ => None,
    }
  }

  /// Converts to `i64`, if numeric.
  pub fn as_i64(&self) -> Option<i64> {
    match self {
      Self::Int(value) => Some(*value),
      Self::Float(value) => Some(*value as i64),
      Self::Bool(value) => Some(i64::from(*value)),
      Self::Text(text) | Self::Numeric(text) => text.parse().ok(),
      Self::Null => None,
    }
  }

  /// Converts to `bool`, if truthy.
  pub fn as_bool(&self) -> Option<bool> {
    match self {
      Self::Bool(value) => Some(*value),
      Self::Int(value) => Some(*value != 0),
      Self::Text(text) => match text.to_ascii_lowercase().as_str() {
        "t" | "true" | "on" | "yes" | "1" => Some(true),
        "f" | "false" | "off" | "no" | "0" => Some(false),
        _ => None,
      },
      _ => None,
    }
  }

  /// Declared SQL type.
  pub const fn sql_type(&self) -> Option<SqlType> {
    match self {
      Self::Null => None,
      Self::Bool(_) => Some(SqlType::Bool),
      Self::Int(_) => Some(SqlType::Int8),
      Self::Float(_) => Some(SqlType::Float8),
      Self::Text(_) => Some(SqlType::Text),
      Self::Numeric(_) => Some(SqlType::Numeric),
    }
  }
}

/// One synthesized system row, in relation column order.
pub type Row = Vec<Value>;

/// Converts a row into PostgreSQL text form for `COPY`/`psql` display.
pub fn row_text(row: &[Value]) -> String {
  let mut out = String::new();
  let mut first = true;
  for value in row {
    if !first {
      out.push('|');
    }
    first = false;
    match value {
      Value::Null => out.push_str("NULL"),
      Value::Bool(true) => out.push('t'),
      Value::Bool(false) => out.push('f'),
      Value::Int(value) => out.push_str(&value.to_string()),
      Value::Float(value) => out.push_str(&value.to_string()),
      Value::Text(text) | Value::Numeric(text) => out.push_str(text),
    }
  }
  out
}
