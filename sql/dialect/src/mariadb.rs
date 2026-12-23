//! MariaDB 13 compile-time SQL dialect policy.

use anydb_base::{Error, TimeoutKind};
use anydb_spi_type::EngineId;

use crate::{
  keyword::is_mariadb_reserved,
  mariadb_mode::MariaDbSqlMode,
  policy::{
    CaseFold, DefaultNullOrder, DialectDiag, DivByZeroMode, DmlCoercion, LiteralEscape,
    NamespaceModel, OverflowMode, PushdownFeature, QuoteStyle, SessionMode, TriggerOrder,
    TxnDdlMode,
  },
  trait_def::SqlDialect,
};

/// Zero-sized marker selecting MariaDB / MySQL dialect semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MariaDbDialect;

impl MariaDbDialect {
  /// TiKV pushdown safety under an explicit session `sql_mode`.
  ///
  /// [`SqlDialect::tikv_pushdown_safe`] keeps the same table for the default
  /// mode, while a session that changes `PIPES_AS_CONCAT` or strictness may
  /// enable or disable a feature through this entry point.
  #[inline]
  pub const fn pushdown_safe(mode: MariaDbSqlMode, feature: PushdownFeature) -> bool {
    mode.pushdown_safe(feature)
  }
}

impl SqlDialect for MariaDbDialect {
  const KIND: EngineId = EngineId::MARIADB;
  const QUOTE_STYLE: QuoteStyle = QuoteStyle::Backtick;
  const UNQUOTED_FOLD: CaseFold = CaseFold::Preserve;
  const TABLE_CASE_SENSITIVE: bool = true;
  const COLUMN_CASE_SENSITIVE: bool = false;
  const HAS_HIDDEN_ROWID_PK: bool = true;
  const EMPTY_STR_IS_NULL: bool = false;
  const CONCAT_NULL_PROPAGATES: bool = true;
  const CONCAT_FN_NULL_PROPAGATES: bool = true;
  const IMPLICIT_SYS_COL_LI: &'static [&'static str] = &[];
  const LITERAL_ESCAPE: LiteralEscape = LiteralEscape::Backslash;
  const INT_AS_BOOL: bool = true;
  const AVG_INT_SCALE: u8 = 4;
  const BOOL_TEXT: (&'static str, &'static str) = ("1", "0");
  const FLOAT_NAN_HIGH: bool = true;
  const TRIGGER_ORDER: TriggerOrder = TriggerOrder::Creation;
  const ASC_DEFAULT_NULL: DefaultNullOrder = DefaultNullOrder::First;
  const DESC_DEFAULT_NULL: DefaultNullOrder = DefaultNullOrder::Last;
  const NAMESPACE_MODEL: NamespaceModel = NamespaceModel::TwoLevel;
  const TXN_DDL_MODE: TxnDdlMode = TxnDdlMode::ImplicitCommitBeforeAfter;
  const DIV_BY_ZERO: DivByZeroMode = DivByZeroMode::NullWarning;
  const OVERFLOW_MODE: OverflowMode = OverflowMode::Error;
  const DML_OVERFLOW_MODE: DmlCoercion = DmlCoercion::SaturateWarning;

  #[inline]
  fn is_reserved_keyword(word: &str) -> bool {
    is_mariadb_reserved(word)
  }

  #[inline]
  fn tikv_pushdown_safe(feature: PushdownFeature, mode: SessionMode) -> bool {
    // MariaDB `/` performs DECIMAL division on integers, but the TiKV
    // Coprocessor lowers integer `/` to `IntDivideInt`; `||` is logical `OR`
    // unless `PIPES_AS_CONCAT` is set. Both stay on the host by default and
    // follow the session's live `sql_mode`.
    Self::pushdown_safe(mode.maria_sql, feature)
  }

  fn map_error(err: &Error) -> DialectDiag {
    match err {
      Error::NumericOutOfRange(_) | Error::NumericNotFinite => DialectDiag {
        // ER_DATA_OUT_OF_RANGE: expression overflow always errors, while
        // non-strict column-store clamping is a separate DML coercion policy.
        code: "22003",
        vendor_errno: 1690,
        message: "Out of range value",
      },
      Error::DivisionByZero => DialectDiag {
        code: "22012",
        vendor_errno: 1365,
        message: "Division by 0",
      },
      Error::NumericInvalid(_) => DialectDiag {
        code: "22007",
        vendor_errno: 1366,
        message: "Incorrect decimal or numeric value",
      },
      Error::InvalidText(_) => DialectDiag {
        code: "22007",
        vendor_errno: 1292,
        message: "Truncated incorrect value",
      },
      Error::Permission => DialectDiag {
        code: "42000",
        vendor_errno: 1142,
        message: "Access denied for command",
      },
      Error::Conflict => DialectDiag {
        code: "40001",
        vendor_errno: 1213,
        message: "Deadlock or lock conflict found when trying to get lock; try restarting transaction",
      },
      Error::LimitExceeded(_) => DialectDiag {
        code: "42000",
        vendor_errno: 1104,
        message: "Resource or limit exceeded",
      },
      Error::UndefinedTable(_) | Error::Catalog(_) => DialectDiag {
        code: "42S02",
        vendor_errno: 1146,
        message: "Table doesn't exist",
      },
      Error::DuplicateTable(_) => DialectDiag {
        code: "42S01",
        vendor_errno: 1050,
        message: "Table already exists",
      },
      Error::KeyRange(_) | Error::Scope(_) | Error::InvalidParameter(_) => DialectDiag {
        code: "HY000",
        vendor_errno: 1210,
        message: "Incorrect arguments",
      },
      Error::Tso(_) | Error::Codec(_) => DialectDiag {
        code: "HY000",
        vendor_errno: 1030,
        message: "Got error from storage engine",
      },
      Error::DatumType => DialectDiag {
        code: "22007",
        vendor_errno: 1366,
        message: "Incorrect value for column",
      },
      Error::Batch(_) | Error::Protocol(_) => DialectDiag {
        code: "08S01",
        vendor_errno: 1156,
        message: "Got packets out of order",
      },
      Error::Sql(_) => DialectDiag {
        code: "42000",
        vendor_errno: 1064,
        message: "You have an error in your SQL syntax",
      },
      Error::Auth => DialectDiag {
        code: "28000",
        vendor_errno: 1045,
        message: "Access denied for user",
      },
      Error::Timeout(TimeoutKind::Statement) => DialectDiag {
        code: "70100",
        vendor_errno: 1969,
        message: "Query execution was interrupted, maximum statement execution time exceeded",
      },
      Error::Timeout(TimeoutKind::Lock) => DialectDiag {
        code: "HY000",
        vendor_errno: 1205,
        message: "Lock wait timeout exceeded; try restarting transaction",
      },
      Error::Timeout(TimeoutKind::Transaction) => DialectDiag {
        code: "70100",
        vendor_errno: 1969,
        message: "Query execution was interrupted, maximum statement execution time exceeded",
      },
      Error::Timeout(TimeoutKind::IdleInTransaction | TimeoutKind::IdleSession) => DialectDiag {
        // ER_NEW_ABORTING_CONNECTION; 4031 is a MySQL 8.0 code that collides
        // with MariaDB's ER_REFERENCED_TRG_DOES_NOT_EXIST.
        code: "08S01",
        vendor_errno: 1184,
        message: "Aborted connection because of inactivity or timeout",
      },
      Error::FailedTxn => DialectDiag {
        code: "HY000",
        vendor_errno: 1192,
        message: "Current transaction is aborted",
      },
      Error::Deadlock => DialectDiag {
        code: "40001",
        vendor_errno: 1213,
        message: "Deadlock found when trying to get lock; try restarting transaction",
      },
      Error::Unsupported(_) => DialectDiag {
        code: "42000",
        vendor_errno: 1235,
        message: "This version of MariaDB doesn't yet support requested feature",
      },
      Error::ActiveTxn => DialectDiag {
        code: "HY000",
        vendor_errno: 1192,
        message: "Operation cannot execute inside an active transaction",
      },
      Error::CpuLimit | Error::Canceled => DialectDiag {
        code: "70100",
        vendor_errno: 1317,
        message: "Query execution was interrupted",
      },
      Error::Internal(_) => DialectDiag {
        code: "HY000",
        vendor_errno: 1105,
        message: "Unknown error",
      },
      Error::Io(_) => DialectDiag {
        code: "08S01",
        vendor_errno: 1158,
        message: "Error reading from the server",
      },
    }
  }
}
