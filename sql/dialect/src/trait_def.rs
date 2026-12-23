//! Shared compile-time [`SqlDialect`] strategy trait.

use anydb_base::{Error, SqlType};
use anydb_spi_type::EngineId;

use crate::policy::{
  CaseFold, DefaultNullOrder, DialectDiag, DivByZeroMode, DmlCoercion, LiteralEscape,
  NamespaceModel, OverflowMode, PushdownFeature, QuoteStyle, SessionMode, TriggerOrder, TxnDdlMode,
};

/// Static-dispatch dialect policy shared by `sql/plan`, `sql/gen`, and `sql/exec`.
pub trait SqlDialect: 'static {
  /// Target SQL engine identifier.
  const KIND: EngineId;
  /// Primary identifier quote delimiter.
  const QUOTE_STYLE: QuoteStyle;
  /// Normalization rule for unquoted identifiers.
  const UNQUOTED_FOLD: CaseFold;
  /// Whether table lookup is case-sensitive after folding.
  const TABLE_CASE_SENSITIVE: bool;
  /// Whether column lookup is case-sensitive after folding.
  const COLUMN_CASE_SENSITIVE: bool;
  /// Whether a base relation without a user `PRIMARY KEY` is stored under a
  /// hidden row identifier the binder must expose to data-modification plans.
  const HAS_HIDDEN_ROWID_PK: bool = false;
  /// Whether the dialect supports hierarchical `CONNECT BY` queries that
  /// expose the pre-projection `ROWNUM` pseudocolumn.
  const SUPPORTS_HIERARCHICAL_ROWNUM: bool = false;
  /// Whether empty string `''` collapses to SQL `NULL` (Oracle).
  const EMPTY_STR_IS_NULL: bool;
  /// Whether the `||` operator propagates `NULL` (`PG`: true, `Oracle`: `'a' || NULL == 'a'`).
  const CONCAT_NULL_PROPAGATES: bool;
  /// Whether `concat(...)` returns `NULL` when any argument is `NULL`
  /// (MariaDB; PostgreSQL skips `NULL` arguments).
  const CONCAT_FN_NULL_PROPAGATES: bool;
  /// Implicit system column names exposed by every base relation, in row order.
  const IMPLICIT_SYS_COL_LI: &'static [&'static str];
  /// How a string literal escapes an embedded quote.
  const LITERAL_ESCAPE: LiteralEscape;
  /// Whether an integer is accepted directly in a boolean context (MariaDB).
  const INT_AS_BOOL: bool;
  /// Decimal scale PostgreSQL and MariaDB attach to `avg` over an integer column.
  const AVG_INT_SCALE: u8;
  /// Text rendered for `true` and `false` when casting a boolean to text.
  const BOOL_TEXT: (&'static str, &'static str);
  /// Whether `NaN` sorts above every finite floating-point value.
  const FLOAT_NAN_HIGH: bool;
  /// Relative firing order of triggers on the same relation.
  const TRIGGER_ORDER: TriggerOrder;
  /// Default `NULL` placement for `ORDER BY col ASC`.
  const ASC_DEFAULT_NULL: DefaultNullOrder;
  /// Default `NULL` placement for `ORDER BY col DESC`.
  const DESC_DEFAULT_NULL: DefaultNullOrder;
  /// Namespace resolution hierarchy below org.
  const NAMESPACE_MODEL: NamespaceModel;
  /// Whether DDL commands auto-commit the active transaction.
  const TXN_DDL_MODE: TxnDdlMode;
  /// Division-by-zero policy.
  const DIV_BY_ZERO: DivByZeroMode;
  /// Numeric overflow policy for expression evaluation.
  const OVERFLOW_MODE: OverflowMode;
  /// Overflow policy when storing a value into a column with a narrower type.
  const DML_OVERFLOW_MODE: DmlCoercion = DmlCoercion::Error;

  /// Static type of an aggregate result in this dialect.
  ///
  /// `arg_scale` is the decimal scale of the argument when it is known, so a
  /// dialect can keep `avg(numeric(p,s))` exact. Names are the canonical
  /// lowercase aggregate names (`count`, `sum`, `avg`, ...).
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

  /// Default schema names searched by an unqualified name, without the
  /// implicit system schema.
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

  /// Evaluates dialect empty-string-as-null semantics cleanly.
  #[inline]
  #[must_use]
  fn is_empty_str_null(val: &str) -> bool {
    Self::EMPTY_STR_IS_NULL && val.is_empty()
  }

  /// Whether `word` must be quoted when it appears as a bare identifier.
  ///
  /// `word` is already folded by [`SqlDialect::fold_ident`], so an
  /// implementation never allocates on the common path.
  #[inline]
  fn is_reserved_keyword(_word: &str) -> bool {
    false
  }

  /// Returns `true` only when TiKV Coprocessor DAG evaluates `feature` identically to this dialect.
  ///
  /// `mode` carries the statement's session mode, so a dialect whose
  /// expression semantics move with a dynamic `sql_mode` (MariaDB) can enable
  /// or disable a feature per session. The static projection is
  /// `D::tikv_pushdown_safe(feature, SessionMode::default())`.
  fn tikv_pushdown_safe(feature: PushdownFeature, mode: SessionMode) -> bool;

  /// Maps an engine-neutral [`Error`] into this dialect's wire diagnostic code and message.
  fn map_error(err: &Error) -> DialectDiag;
}
