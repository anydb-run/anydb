//! PostgreSQL 19 compile-time SQL dialect policy.

use anydb_base::Error;
use anydb_spi_type::EngineId;

use crate::{
  keyword::is_pg_reserved,
  policy::{
    CaseFold, DefaultNullOrder, DialectDiag, DivByZeroMode, LiteralEscape, NamespaceModel,
    OverflowMode, PushdownFeature, QuoteStyle, SessionMode, TriggerOrder, TxnDdlMode,
  },
  trait_def::SqlDialect,
};

/// Zero-sized marker selecting PostgreSQL dialect semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PgDialect;

impl SqlDialect for PgDialect {
  const KIND: EngineId = EngineId::PG;
  const QUOTE_STYLE: QuoteStyle = QuoteStyle::DoubleQuote;
  const UNQUOTED_FOLD: CaseFold = CaseFold::Lower;
  const TABLE_CASE_SENSITIVE: bool = true;
  const COLUMN_CASE_SENSITIVE: bool = true;
  const EMPTY_STR_IS_NULL: bool = false;
  const CONCAT_NULL_PROPAGATES: bool = true;
  const CONCAT_FN_NULL_PROPAGATES: bool = false;
  const IMPLICIT_SYS_COL_LI: &'static [&'static str] =
    &["tableoid", "xmin", "xmax", "cmin", "cmax", "ctid"];
  const LITERAL_ESCAPE: LiteralEscape = LiteralEscape::BackslashPrefixed;
  const INT_AS_BOOL: bool = false;
  const AVG_INT_SCALE: u8 = 16;
  const BOOL_TEXT: (&'static str, &'static str) = ("t", "f");
  const FLOAT_NAN_HIGH: bool = true;
  const TRIGGER_ORDER: TriggerOrder = TriggerOrder::Name;
  const ASC_DEFAULT_NULL: DefaultNullOrder = DefaultNullOrder::Last;
  const DESC_DEFAULT_NULL: DefaultNullOrder = DefaultNullOrder::First;
  const NAMESPACE_MODEL: NamespaceModel = NamespaceModel::ThreeLevel;
  const TXN_DDL_MODE: TxnDdlMode = TxnDdlMode::Transactional;
  const DIV_BY_ZERO: DivByZeroMode = DivByZeroMode::Error;
  const OVERFLOW_MODE: OverflowMode = OverflowMode::Error;

  #[inline]
  fn is_reserved_keyword(word: &str) -> bool {
    is_pg_reserved(word)
  }

  #[inline]
  fn tikv_pushdown_safe(feature: PushdownFeature, _mode: SessionMode) -> bool {
    match feature {
      // Concatenation and empty-string semantics match TiKV: `''` is not NULL
      // and `||` propagates NULL. Division, case-insensitive LIKE and unsigned
      // widths stay host-evaluated until they align exactly.
      PushdownFeature::ConcatExpr
      | PushdownFeature::EmptyStringNull
      | PushdownFeature::FloatOrderNaN
      | PushdownFeature::IntDiv => true,
      PushdownFeature::DivExpr
      | PushdownFeature::CaseInsensitiveLike
      | PushdownFeature::UnsignedInt
      | PushdownFeature::NonBinaryCollation => false,
    }
  }

  fn map_error(err: &Error) -> DialectDiag {
    let code = err.sqlstate();
    let message = match err {
      Error::NumericOutOfRange(_) => "numeric value out of range",
      Error::DivisionByZero => "division by zero",
      Error::NumericInvalid(_) | Error::InvalidText(_) => "invalid input syntax",
      Error::NumericNotFinite => "value out of range: not finite",
      Error::Permission => "permission denied",
      Error::Conflict => "could not serialize access due to concurrent update",
      Error::LimitExceeded(_) => "program limit exceeded",
      Error::UndefinedTable(_) | Error::Catalog(_) => "relation does not exist",
      Error::DuplicateTable(_) => "relation already exists",
      Error::KeyRange(_) | Error::Scope(_) | Error::InvalidParameter(_) => {
        "invalid parameter value"
      }
      Error::Tso(_) | Error::Codec(_) => "invalid data encoding",
      Error::DatumType => "datatype mismatch",
      Error::Batch(_) | Error::Protocol(_) => "protocol violation",
      Error::Sql(_) => "syntax error",
      Error::Auth => "authentication failed",
      Error::Timeout(kind) => kind.message(),
      Error::FailedTxn => {
        "current transaction is aborted, commands ignored until end of transaction block"
      }
      Error::Deadlock => "deadlock detected",
      Error::Unsupported(_) => "feature not supported",
      Error::ActiveTxn => "cannot run inside a transaction block",
      Error::CpuLimit => "query CPU time limit exceeded",
      Error::Canceled => "canceling statement due to user request",
      Error::Internal(_) => "internal error",
      Error::Io(_) => "input/output error",
    };
    DialectDiag {
      code,
      vendor_errno: 0,
      message,
    }
  }
}
