//! Dialect policy enumerations and protocol-neutral diagnostic carrier.

use crate::mariadb_mode::MariaDbSqlMode;

/// Quote character delimiting SQL identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuoteStyle {
  /// Standard SQL / PostgreSQL / Oracle double quotes (`"ident"`).
  DoubleQuote,
  /// MySQL / MariaDB backticks (`` `ident` ``).
  Backtick,
}

impl QuoteStyle {
  /// Delimiter character of this style.
  #[inline]
  pub const fn quote_char(self) -> char {
    match self {
      Self::DoubleQuote => '"',
      Self::Backtick => '`',
    }
  }

  /// Appends `raw` as one identifier literal into `out`.
  ///
  /// A quoted identifier is wrapped in the style's delimiter and every
  /// embedded delimiter is doubled, so a decoded ``a`b`` renders as
  /// `` `a``b` `` again. An unquoted identifier is written verbatim; callers
  /// pass it through [`crate::SqlDialect::fold_ident`] first. The shared IR
  /// carries no rendering of its own, so this is the single owner of the
  /// quote-doubling mechanism.
  pub fn write_ident(self, raw: &str, quoted: bool, out: &mut String) {
    if !quoted {
      out.push_str(raw);
      return;
    }
    let quote = self.quote_char();
    out.push(quote);
    if raw.contains(quote) {
      for (index, part) in raw.split(quote).enumerate() {
        if index > 0 {
          out.push(quote);
          out.push(quote);
        }
        out.push_str(part);
      }
    } else {
      out.push_str(raw);
    }
    out.push(quote);
  }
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
pub enum DefaultNullOrder {
  /// Nulls sort before non-null values.
  First,
  /// Nulls sort after non-null values.
  Last,
}

/// How a string literal escapes an embedded quote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiteralEscape {
  /// SQL standard quote doubling only (`'it''s'`).
  Doubled,
  /// Backslash escape without a prefix (`'it\'s'`, MariaDB default `sql_mode`).
  Backslash,
  /// Backslash escape with an `E` prefix when a backslash appears (`E'it\\s'`).
  BackslashPrefixed,
}

/// Relative firing order of triggers on the same relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerOrder {
  /// Fire in creation order (MariaDB / Oracle).
  Creation,
  /// Fire in trigger-name order (PostgreSQL 19).
  Name,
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
  /// Floating-point `NaN` ordering relative to finite values.
  FloatOrderNaN,
  /// Non-binary collations (`COLLATE`, accent- and case-insensitive compare).
  NonBinaryCollation,
  /// Integer `/` semantics (`IntDivideInt` vs exact decimal division).
  IntDiv,
}

/// Session-scoped expression mode consulted before TiKV pushdown.
///
/// PostgreSQL and Oracle have no session-tunable expression semantics and
/// ignore the value; MariaDB projects its `sql_mode` bitset through
/// [`SessionMode::maria_sql`]. The default is the compiled-in default mode, so
/// `D::tikv_pushdown_safe(feature, SessionMode::default())` answers exactly
/// what the former static-only signature answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionMode {
  /// MariaDB `sql_mode` bitset in force for the statement.
  pub maria_sql: MariaDbSqlMode,
}

impl Default for SessionMode {
  fn default() -> Self {
    Self {
      maria_sql: MariaDbSqlMode::DEFAULT,
    }
  }
}

impl From<MariaDbSqlMode> for SessionMode {
  fn from(maria_sql: MariaDbSqlMode) -> Self {
    Self { maria_sql }
  }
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
