//! Static schema hints for column and parameter slots.
//!
//! Callers that already know the declared type of a scan column, or the value
//! bound to a parameter slot, hand those facts to planning code through these
//! plain data types so no catalog lookup is repeated per expression node.

use anydb_base::{SqlDecimal, SqlType};

/// Static schema facts for one column or parameter slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnHint {
  /// Declared SQL type.
  pub kind: SqlType,
  /// Declared `numeric` precision, or `None` for unbounded.
  pub numeric_prec: Option<u16>,
  /// Declared `numeric` scale, or `None` for unbounded.
  pub numeric_scale: Option<u16>,
  /// Whether the column rejects `NULL`.
  pub not_null: bool,
  /// Whether a `numeric` column is proven free of `NaN`/`±Infinity` sentinels.
  pub numeric_finite: bool,
}

impl ColumnHint {
  /// A hint for a type with no precision constraint.
  #[inline]
  pub const fn new(kind: SqlType) -> Self {
    Self {
      kind,
      numeric_prec: None,
      numeric_scale: None,
      not_null: false,
      numeric_finite: true,
    }
  }

  /// A bounded `numeric` hint.
  #[inline]
  pub const fn numeric(prec: u16, scale: u16) -> Self {
    Self {
      kind: SqlType::Numeric,
      numeric_prec: Some(prec),
      numeric_scale: Some(scale),
      not_null: false,
      numeric_finite: true,
    }
  }

  /// Marks a column that rejects `NULL`.
  #[inline]
  #[must_use]
  pub const fn with_not_null(mut self) -> Self {
    self.not_null = true;
    self
  }

  /// Marks a `numeric` column that may hold non-finite sentinel values.
  #[inline]
  #[must_use]
  pub const fn with_non_finite_numeric(mut self) -> Self {
    self.numeric_finite = false;
    self
  }
}

/// One literal value already bound into a parameter slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParamValue<'a> {
  /// A character string already bound to its parameter slot.
  Text(&'a str),
  /// A binary string already bound to its parameter slot.
  Bytea(&'a [u8]),
  /// A decimal literal in source notation.
  Numeric(&'a str),
  /// A decimal value already bound to its parameter slot.
  NumericDecimal(&'a SqlDecimal),
  /// A signed integer already bound to its parameter slot.
  Int(i64),
  /// An unsigned integer already bound to its parameter slot.
  Uint(u64),
  /// A floating-point value already bound to its parameter slot (bit pattern).
  Float(u64),
  /// A boolean already bound to its parameter slot.
  Bool(bool),
  /// A `date` already bound to its parameter slot (days since the Unix epoch).
  Date(i32),
  /// A `timestamp` already bound to its parameter slot (microseconds since the epoch).
  Timestamp(i64),
}
