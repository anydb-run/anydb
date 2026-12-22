//! Compile-time SQL dialect policy enumerations and [`SqlDialect`] trait.

use anydb_spi_type::{EngineId, SqlType};

use crate::error::SqlErr;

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

/// Native SQL dialect diagnostic mapped from [`SqlErr`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DialectDiag {
  /// Five-byte ASCII SQLSTATE code.
  pub sqlstate: [u8; 5],
  /// Native numeric vendor error code (`0` when protocol-neutral).
  pub vendor_code: u32,
  /// Short canonical English error message template.
  pub msg: &'static str,
}

/// Static-dispatch SQL dialect policy trait shared across planner, codegen, and executor.
pub trait SqlDialect: 'static {
  /// Target SQL engine identifier.
  const ENGINE: EngineId;
  /// Primary identifier quote delimiter.
  const QUOTE_STYLE: QuoteStyle;
  /// Normalization rule for unquoted identifiers.
  const UNQUOTED_FOLD: CaseFold;
  /// Whether table lookup is case-sensitive after folding.
  const TABLE_CASE_SENSITIVE: bool;
  /// Whether column lookup is case-sensitive after folding.
  const COLUMN_CASE_SENSITIVE: bool;
  /// Whether a keyless base relation exposes a hidden row identifier primary key.
  const HAS_HIDDEN_ROWID_PK: bool = false;
  /// Whether hierarchical `CONNECT BY` / pre-projection `ROWNUM` is supported.
  const SUPPORTS_HIERARCHICAL_ROWNUM: bool = false;
  /// Whether empty string `''` collapses to SQL `NULL`.
  const EMPTY_STR_IS_NULL: bool;
  /// Whether the `||` operator propagates `NULL`.
  const CONCAT_NULL_PROPAGATES: bool;
  /// Whether `concat(...)` returns `NULL` when any argument is `NULL`.
  const CONCAT_FN_NULL_PROPAGATES: bool;
  /// Implicit system column names exposed by every base relation, in row order.
  const IMPLICIT_SYS_COL_LI: &'static [&'static str];
  /// How a string literal escapes an embedded quote.
  const LITERAL_ESCAPE: LiteralEscape;
  /// Whether integers are accepted directly in boolean contexts.
  const INT_AS_BOOL: bool;
  /// Decimal scale attached to `avg` over an integer column.
  const AVG_INT_SCALE: u8;
  /// Text rendered for `(true, false)` when casting a boolean to text.
  const BOOL_TEXT: (&'static str, &'static str);
  /// Whether `NaN` sorts above every finite floating-point value.
  const FLOAT_NAN_HIGH: bool;
  /// Relative firing order of triggers on the same relation.
  const TRIGGER_ORDER: TriggerOrder;
  /// Default `NULL` placement for `ORDER BY col ASC`.
  const ASC_DEFAULT_NULL: DefaultNullOrder;
  /// Default `NULL` placement for `ORDER BY col DESC`.
  const DESC_DEFAULT_NULL: DefaultNullOrder;
  /// Namespace resolution hierarchy below organization scope.
  const NAMESPACE_MODEL: NamespaceModel;
  /// Whether DDL commands participate in explicit transactions.
  const TXN_DDL_MODE: TxnDdlMode;
  /// Division-by-zero policy.
  const DIV_BY_ZERO: DivByZeroMode;
  /// Numeric overflow policy for expression evaluation.
  const OVERFLOW_MODE: OverflowMode;
  /// Overflow policy when coercing a value into a narrower column.
  const DML_OVERFLOW_MODE: DmlCoercion = DmlCoercion::Error;

  /// Static type of an aggregate result in this dialect.
  fn agg_result_type(name: &str, arg_ty: SqlType, _arg_scale: u8) -> SqlType {
    match name {
      "count" => SqlType::Int8,
      "avg" | "var_pop" | "var_samp" | "stddev" | "stddev_pop" | "stddev_samp" => SqlType::Numeric,
      "sum" => match arg_ty {
        SqlType::Int1 | SqlType::Int2 | SqlType::Int4 => SqlType::Int8,
        SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 => SqlType::Uint8,
        SqlType::Int8 | SqlType::Uint8 | SqlType::Int128 | SqlType::Uint128 | SqlType::Numeric => {
          SqlType::Numeric
        }
        SqlType::Float4 => SqlType::Float4,
        SqlType::Float8 => SqlType::Float8,
        other => other,
      },
      _ => arg_ty,
    }
  }

  /// Default schema names searched by an unqualified object name.
  fn default_search_path() -> &'static [&'static str] {
    match Self::NAMESPACE_MODEL {
      NamespaceModel::ThreeLevel => &["$user", "public"],
      NamespaceModel::TwoLevel => &["public"],
      NamespaceModel::UserAsSchema => &["$user"],
    }
  }

  /// Appends normalized identifier characters into `out` without extra intermediate allocation.
  #[inline]
  fn fold_ident(raw: &str, quoted: bool, out: &mut String) {
    let start = out.len();
    out.push_str(raw);
    if quoted {
      return;
    }
    match Self::UNQUOTED_FOLD {
      CaseFold::Lower => out[start..].make_ascii_lowercase(),
      CaseFold::Upper => out[start..].make_ascii_uppercase(),
      CaseFold::Preserve => {}
    }
  }

  /// Evaluates dialect empty-string-as-null semantics.
  #[inline]
  #[must_use]
  fn is_empty_str_null(val: &str) -> bool {
    Self::EMPTY_STR_IS_NULL && val.is_empty()
  }

  /// Whether already-folded `word` must be quoted when used as a bare identifier.
  #[inline]
  fn is_reserved_keyword(_word: &str) -> bool {
    false
  }

  /// Returns `true` only when coprocessor pushdown evaluates `feature` identically to this dialect.
  ///
  /// `mode_flag` carries an opaque dialect-defined session mode bitset (`0` for default mode).
  fn pushdown_safe(feature: PushdownFeature, mode_flag: u64) -> bool;

  /// Maps an engine-neutral [`SqlErr`] into this dialect's wire diagnostic.
  fn map_error(err: &SqlErr) -> DialectDiag;
}
