//! Shared compile-time [`SqlDialect`] strategy trait.

use anydb_base::{EngineKind, Error};

use crate::policy::{
  CaseFold, DialectDiag, DivByZeroMode, NamespaceModel, NullsOrder, OverflowMode, PushdownFeature,
  QuoteStyle, TxnDdlMode,
};

/// Static-dispatch dialect policy shared by `sql/plan`, `sql/gen`, and `sql/exec`.
pub trait SqlDialect: 'static {
  /// Target SQL engine kind.
  const KIND: EngineKind;
  /// Primary identifier quote delimiter.
  const QUOTE_STYLE: QuoteStyle;
  /// Normalization rule for unquoted identifiers.
  const UNQUOTED_FOLD: CaseFold;
  /// Whether table lookup is case-sensitive after folding.
  const TABLE_CASE_SENSITIVE: bool;
  /// Whether column lookup is case-sensitive after folding.
  const COLUMN_CASE_SENSITIVE: bool;
  /// Whether empty string `''` collapses to SQL `NULL` (Oracle).
  const EMPTY_STR_IS_NULL: bool;
  /// Whether concatenating `NULL` propagates `NULL` (`PG`: true for `||`, `Oracle`: `'a' || NULL == 'a'`).
  const CONCAT_NULL_PROPAGATES: bool;
  /// Default `NULL` placement for `ORDER BY col ASC`.
  const ASC_DEFAULT_NULLS: NullsOrder;
  /// Default `NULL` placement for `ORDER BY col DESC`.
  const DESC_DEFAULT_NULLS: NullsOrder;
  /// Namespace resolution hierarchy below tenant.
  const NAMESPACE_MODEL: NamespaceModel;
  /// Whether DDL commands auto-commit the active transaction.
  const TXN_DDL_MODE: TxnDdlMode;
  /// Division-by-zero policy.
  const DIV_BY_ZERO: DivByZeroMode;
  /// Numeric overflow policy.
  const OVERFLOW_MODE: OverflowMode;

  /// Appends normalized identifier characters into `out` without extra intermediate allocation.
  #[inline]
  fn fold_ident(raw: &str, quoted: bool, out: &mut String) {
    if quoted || Self::UNQUOTED_FOLD == CaseFold::Preserve {
      out.push_str(raw);
      return;
    }
    out.reserve(raw.len());
    match Self::UNQUOTED_FOLD {
      CaseFold::Lower => {
        for ch in raw.chars() {
          out.push(ch.to_ascii_lowercase());
        }
      }
      CaseFold::Upper => {
        for ch in raw.chars() {
          out.push(ch.to_ascii_uppercase());
        }
      }
      CaseFold::Preserve => out.push_str(raw),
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
  fn tikv_pushdown_safe(feature: PushdownFeature) -> bool;

  /// Maps an engine-neutral [`Error`] into this dialect's wire diagnostic code and message.
  fn map_error(err: &Error) -> DialectDiag;
}
