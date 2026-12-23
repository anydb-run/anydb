//! Oracle (IvorySQL semantics + TNS Thin) compile-time SQL dialect policy.

use anydb_base::{Error, TimeoutKind};
use anydb_spi_type::EngineId;

use crate::{
  keyword::is_oracle_reserved,
  policy::{
    CaseFold, DefaultNullOrder, DialectDiag, DivByZeroMode, LiteralEscape, NamespaceModel,
    OverflowMode, PushdownFeature, QuoteStyle, SessionMode, TriggerOrder, TxnDdlMode,
  },
  trait_def::SqlDialect,
};

/// Zero-sized marker selecting Oracle dialect semantics (`'' == NULL`, uppercase unquoted fold).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OracleDialect;

impl SqlDialect for OracleDialect {
  const KIND: EngineId = EngineId::ORACLE;
  const QUOTE_STYLE: QuoteStyle = QuoteStyle::DoubleQuote;
  const UNQUOTED_FOLD: CaseFold = CaseFold::Upper;
  const TABLE_CASE_SENSITIVE: bool = true;
  const COLUMN_CASE_SENSITIVE: bool = true;
  const SUPPORTS_HIERARCHICAL_ROWNUM: bool = true;
  const EMPTY_STR_IS_NULL: bool = true;
  const CONCAT_NULL_PROPAGATES: bool = false;
  const CONCAT_FN_NULL_PROPAGATES: bool = false;
  const IMPLICIT_SYS_COL_LI: &'static [&'static str] = &[];
  const LITERAL_ESCAPE: LiteralEscape = LiteralEscape::Doubled;
  const INT_AS_BOOL: bool = false;
  const AVG_INT_SCALE: u8 = 0;
  const BOOL_TEXT: (&'static str, &'static str) = ("TRUE", "FALSE");
  const FLOAT_NAN_HIGH: bool = true;
  const TRIGGER_ORDER: TriggerOrder = TriggerOrder::Creation;
  const ASC_DEFAULT_NULL: DefaultNullOrder = DefaultNullOrder::Last;
  const DESC_DEFAULT_NULL: DefaultNullOrder = DefaultNullOrder::First;
  const NAMESPACE_MODEL: NamespaceModel = NamespaceModel::UserAsSchema;
  const TXN_DDL_MODE: TxnDdlMode = TxnDdlMode::ImplicitCommitBeforeAfter;
  const DIV_BY_ZERO: DivByZeroMode = DivByZeroMode::Error;
  const OVERFLOW_MODE: OverflowMode = OverflowMode::Error;

  #[inline]
  fn is_reserved_keyword(word: &str) -> bool {
    is_oracle_reserved(word)
  }

  #[inline]
  fn tikv_pushdown_safe(feature: PushdownFeature, _mode: SessionMode) -> bool {
    match feature {
      // Oracle sorts `NaN` above every finite value, exactly like the ordering
      // the TiKV coprocessor reproduces for PostgreSQL.
      PushdownFeature::FloatOrderNaN => true,
      // TiKV treats '' as non-NULL, propagates NULL on concat and returns
      // NULL on division by zero, while Oracle folds '' into NULL, keeps the
      // non-NULL concat operand and raises ORA-01476. Integer `/` must produce
      // an exact NUMBER, case-insensitive `LIKE` is not the binary comparison
      // TiKV performs, a `NUMBER` literal beyond `i128` reaches TiKV as an
      // unsigned value, and non-binary collations have no TiKV analogue.
      PushdownFeature::DivExpr
      | PushdownFeature::ConcatExpr
      | PushdownFeature::EmptyStringNull
      | PushdownFeature::CaseInsensitiveLike
      | PushdownFeature::UnsignedInt
      | PushdownFeature::NonBinaryCollation
      | PushdownFeature::IntDiv => false,
    }
  }

  fn map_error(err: &Error) -> DialectDiag {
    match err {
      Error::NumericOutOfRange(_) | Error::NumericNotFinite => DialectDiag {
        code: "ORA-01426",
        vendor_errno: 1426,
        message: "numeric overflow",
      },
      Error::DivisionByZero => DialectDiag {
        code: "ORA-01476",
        vendor_errno: 1476,
        message: "divisor is equal to zero",
      },
      Error::NumericInvalid(_) | Error::InvalidText(_) => DialectDiag {
        code: "ORA-01722",
        vendor_errno: 1722,
        message: "invalid number",
      },
      Error::Permission => DialectDiag {
        code: "ORA-01031",
        vendor_errno: 1031,
        message: "insufficient privileges",
      },
      Error::Conflict => DialectDiag {
        code: "ORA-08177",
        vendor_errno: 8177,
        message: "can't serialize access for this transaction",
      },
      Error::LimitExceeded(_) => DialectDiag {
        code: "ORA-00018",
        vendor_errno: 18,
        message: "maximum session or resource limit exceeded",
      },
      Error::UndefinedTable(_) | Error::Catalog(_) => DialectDiag {
        code: "ORA-00942",
        vendor_errno: 942,
        message: "table or view does not exist",
      },
      Error::DuplicateTable(_) => DialectDiag {
        code: "ORA-00955",
        vendor_errno: 955,
        message: "name is already used by an existing object",
      },
      Error::KeyRange(_) | Error::Scope(_) | Error::InvalidParameter(_) => DialectDiag {
        code: "ORA-00900",
        vendor_errno: 900,
        message: "invalid parameter or scope",
      },
      Error::Tso(_) | Error::Codec(_) => DialectDiag {
        code: "ORA-00600",
        vendor_errno: 600,
        message: "internal storage codec error",
      },
      Error::DatumType => DialectDiag {
        code: "ORA-00932",
        vendor_errno: 932,
        message: "inconsistent datatypes",
      },
      Error::Batch(_) | Error::Protocol(_) => DialectDiag {
        code: "ORA-12592",
        vendor_errno: 12592,
        message: "TNS: bad packet",
      },
      Error::Sql(_) => DialectDiag {
        code: "ORA-00933",
        vendor_errno: 933,
        message: "SQL command not properly ended",
      },
      Error::Auth => DialectDiag {
        code: "ORA-01017",
        vendor_errno: 1017,
        message: "invalid username/password; logon denied",
      },
      Error::Timeout(TimeoutKind::Statement) => DialectDiag {
        code: "ORA-01013",
        vendor_errno: 1013,
        message: "user requested cancel of current operation",
      },
      Error::Timeout(TimeoutKind::Lock) => DialectDiag {
        code: "ORA-00054",
        vendor_errno: 54,
        message: "resource busy and acquire with NOWAIT specified or timeout expired",
      },
      Error::Timeout(
        TimeoutKind::Transaction | TimeoutKind::IdleInTransaction | TimeoutKind::IdleSession,
      ) => DialectDiag {
        code: "ORA-02396",
        vendor_errno: 2396,
        message: "exceeded maximum idle time, please connect again",
      },
      Error::FailedTxn => DialectDiag {
        code: "ORA-02091",
        vendor_errno: 2091,
        message: "transaction rolled back",
      },
      Error::Deadlock => DialectDiag {
        code: "ORA-00060",
        vendor_errno: 60,
        message: "deadlock detected while waiting for resource",
      },
      Error::Unsupported(_) => DialectDiag {
        code: "ORA-03001",
        vendor_errno: 3001,
        message: "unimplemented feature",
      },
      Error::ActiveTxn => DialectDiag {
        code: "ORA-01453",
        vendor_errno: 1453,
        message: "operation cannot run inside an active transaction",
      },
      Error::CpuLimit | Error::Canceled => DialectDiag {
        code: "ORA-01013",
        vendor_errno: 1013,
        message: "user requested cancel of current operation",
      },
      Error::Internal(_) => DialectDiag {
        code: "ORA-00600",
        vendor_errno: 600,
        message: "internal error code, arguments: [...]",
      },
      Error::Io(_) => DialectDiag {
        code: "ORA-03113",
        vendor_errno: 3113,
        message: "end-of-file on communication channel",
      },
    }
  }
}
