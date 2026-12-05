//! Dialect policy enumerations and protocol-neutral diagnostic carrier.

/// Quote character delimiting SQL identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuoteStyle {
  /// Standard SQL / PostgreSQL / Oracle double quotes (`"ident"`).
  DoubleQuote,
  /// MySQL / MariaDB backticks (`` `ident` ``).
  Backtick,
}

/// Case folding applied to unquoted SQL identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaseFold {
  /// Fold ASCII uppercase to lowercase (PostgreSQL).
  Lower,
  /// Fold ASCII lowercase to uppercase (Oracle).
  Upper,
  /// Keep caller case untouched (case-preserving).
  Preserve,
}

/// Default `NULL` ordering under `ORDER BY ... ASC` / `DESC`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullsOrder {
  /// Nulls sort before non-null values.
  First,
  /// Nulls sort after non-null values.
  Last,
}

/// Logical namespace depth below `TenantId`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamespaceModel {
  /// `Database -> Schema -> Relation` (PostgreSQL).
  ThreeLevel,
  /// `Database (== Schema) -> Relation` (MariaDB / MySQL).
  TwoLevel,
  /// `Database (PDB) -> User (== Schema) -> Relation` (Oracle).
  UserAsSchema,
}

/// How DDL interacts with an explicit transaction block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnDdlMode {
  /// DDL participates in transaction commit/rollback (PostgreSQL).
  Transactional,
  /// DDL triggers implicit commit before and after execution (MariaDB / Oracle).
  ImplicitCommitBeforeAfter,
}

/// Runtime behaviour on division or modulo by zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DivByZeroMode {
  /// Raise division-by-zero error immediately (PostgreSQL / Oracle).
  Error,
  /// Return `NULL` with warning in non-strict mode (MariaDB default).
  NullWarning,
}

/// Arithmetic overflow handling for integer/decimal expressions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverflowMode {
  /// Raise numeric-out-of-range error (PostgreSQL, Oracle and MariaDB).
  ///
  /// MariaDB raises `ER_DATA_OUT_OF_RANGE` (`1690`, SQLSTATE `22003`) for every
  /// overflowing expression; saturation only applies to column-store coercion.
  Error,
  /// Saturate and emit a warning instead of failing the statement.
  SaturateWarning,
}

/// Overflow handling when a value is stored into a column with a narrower type.
///
/// MariaDB non-strict `sql_mode` clamps the stored value and emits a warning,
/// while expression evaluation itself always raises `ER_DATA_OUT_OF_RANGE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DmlCoercion {
  /// Reject the assignment with an out-of-range diagnostic.
  Error,
  /// Clamp the stored value and emit a warning.
  SaturateWarning,
}

/// Expression or operator family checked before TiKV coprocessor DAG pushdown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushdownFeature {
  /// Division / modulo operators (`/`, `%`, `MOD`).
  DivExpr,
  /// String concatenation (`||`, `CONCAT`).
  ConcatExpr,
  /// Empty string literal or comparison (`''`, `IS NULL`).
  EmptyStringNull,
  /// Case-insensitive `LIKE` / `ILIKE` matching.
  CaseInsensitiveLike,
  /// Unsigned integer widths (`TINYINT..BIGINT UNSIGNED`).
  UnsignedInt,
}

/// Native SQL dialect diagnostic mapped from [`anydb_base::Error`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DialectDiag {
  /// Protocol code: SQLSTATE (PG/MariaDB) or `ORA-xxxxx` (Oracle).
  pub code: &'static str,
  /// Native numeric vendor error code (`errno` for MariaDB, `ORA` number for Oracle, `0` for PG).
  pub vendor_errno: u32,
  /// Short canonical English error message template.
  pub message: &'static str,
}
