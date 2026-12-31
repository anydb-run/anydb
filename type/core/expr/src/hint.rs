//! Static parameter slot values supplied to planning code.

use anydb_base::SqlDecimal;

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
