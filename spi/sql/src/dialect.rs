//! SQL dialect policy enumerations and diagnostic descriptor.

use crate::error::SqlState;

/// Quote character delimiting SQL identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QuoteStyle {
  /// Standard SQL / PostgreSQL / Oracle double quotes (`"ident"`).
  DoubleQuote,
  /// MySQL / MariaDB backticks (`` `ident` ``).
  Backtick,
}

impl QuoteStyle {
  /// Delimiter character of this quote style.
  #[inline]
  pub const fn quote_char(self) -> char {
    match self {
      Self::DoubleQuote => '"',
      Self::Backtick => '`',
    }
  }

  /// Appends `raw` as one identifier literal into `out`, doubling embedded delimiters when quoted.
  pub fn write_ident(self, raw: &str, quoted: bool, out: &mut String) {
    if !quoted {
      out.push_str(raw);
      return;
    }
    let quote = self.quote_char();
    out.push(quote);
    for (idx, part) in raw.split(quote).enumerate() {
      if idx > 0 {
        out.push(quote);
        out.push(quote);
      }
      out.push_str(part);
    }
    out.push(quote);
  }
}

/// Case folding applied to unquoted SQL identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CaseFold {
  /// Fold ASCII uppercase to lowercase.
  Lower,
  /// Fold ASCII lowercase to uppercase.
  Upper,
  /// Keep caller case unchanged.
  Preserve,
}

/// Default `NULL` ordering under `ORDER BY ... ASC` / `DESC`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DefaultNullOrder {
  /// Nulls sort before non-null values.
  First,
  /// Nulls sort after non-null values.
  Last,
}

/// How a string literal escapes an embedded quote.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LiteralEscape {
  /// SQL standard quote doubling only (`'it''s'`).
  Doubled,
  /// Backslash escape without a prefix (`'it\'s'`).
  Backslash,
  /// Backslash escape with an `E` prefix when a backslash appears (`E'it\\s'`).
  BackslashPrefixed,
}

/// Relative firing order of triggers on the same relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TriggerOrder {
  /// Fire in creation order.
  Creation,
  /// Fire in trigger-name order.
  Name,
}

/// Logical namespace depth below organization scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NamespaceModel {
  /// `Database -> Schema -> Relation`.
  ThreeLevel,
  /// `Database (== Schema) -> Relation`.
  TwoLevel,
  /// `Database -> User (== Schema) -> Relation`.
  UserAsSchema,
}

/// How DDL interacts with an explicit transaction block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TxnDdlMode {
  /// DDL participates in transaction commit and rollback.
  Transactional,
  /// DDL triggers implicit commit before and after execution.
  ImplicitCommitBeforeAfter,
}

/// Runtime behavior on division or modulo by zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DivByZeroMode {
  /// Raise division-by-zero error immediately.
  Error,
  /// Return `NULL` with a warning.
  NullWarning,
}

/// Arithmetic overflow handling for expression evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OverflowMode {
  /// Raise numeric-out-of-range error.
  Error,
  /// Saturate and emit a warning.
  SaturateWarning,
}

/// Overflow handling when storing a value into a narrower column type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DmlCoercion {
  /// Reject the assignment with an out-of-range diagnostic.
  Error,
  /// Clamp the stored value and emit a warning.
  SaturateWarning,
}

/// Expression or operator family checked before storage coprocessor pushdown.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PushdownFeature {
  /// Division / modulo operators (`/`, `%`, `MOD`).
  DivExpr,
  /// String concatenation (`||`, `CONCAT`).
  ConcatExpr,
  /// Empty string literal or comparison (`''`, `IS NULL`).
  EmptyStringNull,
  /// Case-insensitive `LIKE` / `ILIKE` matching.
  CaseInsensitiveLike,
  /// Unsigned integer widths.
  UnsignedInt,
  /// Floating-point `NaN` ordering relative to finite values.
  FloatOrderNaN,
  /// Non-binary collations.
  NonBinaryCollation,
  /// Integer division semantics.
  IntDiv,
}

/// Native SQL dialect diagnostic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DialectDiag {
  sqlstate: SqlState,
  /// Native numeric vendor error code (`0` when protocol-neutral).
  pub vendor_code: u32,
  /// Short canonical English error message template.
  pub msg: &'static str,
}

impl DialectDiag {
  /// Constructs a dialect diagnostic from a validated [`SqlState`].
  #[inline]
  #[must_use]
  pub const fn new(sqlstate: SqlState, vendor_code: u32, msg: &'static str) -> Self {
    Self {
      sqlstate,
      vendor_code,
      msg,
    }
  }

  /// Returns the validated SQLSTATE code.
  #[inline]
  #[must_use]
  pub const fn sqlstate(&self) -> SqlState {
    self.sqlstate
  }

  /// Returns the validated five-character SQLSTATE string.
  #[inline]
  #[must_use]
  pub const fn sqlstate_str(&self) -> &str {
    self.sqlstate.as_str()
  }
}
