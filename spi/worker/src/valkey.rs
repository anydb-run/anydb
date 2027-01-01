//! In-process Valkey command and structured reply types for worker bindings.

/// Single Valkey command and its raw byte arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValkeyCmd {
  /// Command verb and arguments in wire order (e.g. `["SET", "k", "v"]`).
  pub arg_li: Vec<Vec<u8>>,
}

impl ValkeyCmd {
  /// Builds a command from owned argument byte vectors.
  #[must_use]
  pub fn new(arg_li: Vec<Vec<u8>>) -> Self {
    Self { arg_li }
  }

  /// Builds a command from string slices.
  #[must_use]
  pub fn from_strs(arg_li: &[&str]) -> Self {
    Self {
      arg_li: arg_li.iter().map(|s| s.as_bytes().to_vec()).collect(),
    }
  }
}

/// Structured reply value returned by [`crate::ValkeyHost`].
#[derive(Debug, Clone, PartialEq)]
pub enum ValkeyValue {
  /// Null bulk string or RESP3 null.
  Null,
  /// Null array (`*-1`).
  NullArray,
  /// RESP3 boolean.
  Bool(bool),
  /// Signed 64-bit integer.
  Integer(i64),
  /// IEEE-754 double.
  Double(f64),
  /// Simple status string (`+OK`).
  Simple(Vec<u8>),
  /// Bulk byte string.
  Bulk(Vec<u8>),
  /// Valkey command-level error (`-ERR ...`).
  Error(Vec<u8>),
  /// Ordered array.
  Array(Vec<Self>),
  /// RESP3 set.
  Set(Vec<Self>),
  /// RESP3 map.
  Map(Vec<(Self, Self)>),
}
