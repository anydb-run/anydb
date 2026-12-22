//! Configurable compile-time [`SqlDialect`] doubles for testing.

use anydb_spi_sql::{
  CaseFold, DefaultNullOrder, DialectDiag, DivByZeroMode, DmlCoercion, LiteralEscape,
  NamespaceModel, OverflowMode, PushdownFeature, QuoteStyle, SqlDialect, SqlErr, TriggerOrder,
  TxnDdlMode,
};
use anydb_spi_type::EngineId;

/// Use backtick identifier quoting instead of double quotes.
pub const FLAG_BACKTICK: u32 = 1 << 0;
/// Fold unquoted identifiers to ASCII uppercase.
pub const FLAG_FOLD_UPPER: u32 = 1 << 1;
/// Preserve unquoted identifier casing (takes precedence over [`FLAG_FOLD_UPPER`]).
pub const FLAG_FOLD_PRESERVE: u32 = 1 << 2;
/// Collapse empty string `''` to SQL `NULL`.
pub const FLAG_EMPTY_IS_NULL: u32 = 1 << 3;
/// Return `NULL` with a warning on division by zero.
pub const FLAG_DIV_NULL_WARN: u32 = 1 << 4;
/// Saturate with a warning on arithmetic expression overflow.
pub const FLAG_OVERFLOW_SATURATE: u32 = 1 << 5;
/// Saturate with a warning on narrowing DML column coercion.
pub const FLAG_DML_SATURATE: u32 = 1 << 6;
/// Implicitly commit before and after DDL statements.
pub const FLAG_DDL_IMPLICIT_COMMIT: u32 = 1 << 7;
/// Fire same-phase triggers in creation order instead of name order.
pub const FLAG_TRIGGER_CREATION_ORDER: u32 = 1 << 8;
/// Skip `NULL` arguments in `concat(...)` instead of propagating `NULL`.
pub const FLAG_CONCAT_SKIP_NULL: u32 = 1 << 9;

/// Default PostgreSQL-like mock dialect with no generics required at call sites.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct MockDialect;

/// Bit-flag configurable compile-time mock dialect.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct MockCfgDialect<const FLAGS: u32>;

const fn resolve_fold(flags: u32) -> CaseFold {
  if flags & FLAG_FOLD_PRESERVE != 0 {
    CaseFold::Preserve
  } else if flags & FLAG_FOLD_UPPER != 0 {
    CaseFold::Upper
  } else {
    CaseFold::Lower
  }
}

const fn resolve_pushdown(flags: u32, feature: PushdownFeature, mode_flag: u64) -> bool {
  match feature {
    PushdownFeature::EmptyStringNull => flags & FLAG_EMPTY_IS_NULL == 0,
    PushdownFeature::DivExpr => (flags & FLAG_DIV_NULL_WARN == 0) && (mode_flag & 1 == 0),
    PushdownFeature::ConcatExpr => flags & FLAG_CONCAT_SKIP_NULL == 0,
    PushdownFeature::CaseInsensitiveLike
    | PushdownFeature::UnsignedInt
    | PushdownFeature::FloatOrderNaN
    | PushdownFeature::NonBinaryCollation
    | PushdownFeature::IntDiv => true,
  }
}

const fn map_mock_error(err: &SqlErr) -> DialectDiag {
  match err {
    SqlErr::Syntax(_) => DialectDiag {
      sqlstate: *b"42601",
      vendor_code: 1064,
      msg: "mock syntax error",
    },
    SqlErr::Unsupported(_) => DialectDiag {
      sqlstate: *b"0A000",
      vendor_code: 1235,
      msg: "mock unsupported feature",
    },
    SqlErr::RoutineNotFound(_) => DialectDiag {
      sqlstate: *b"42883",
      vendor_code: 1305,
      msg: "mock routine not found",
    },
    SqlErr::TriggerDepth { .. } => DialectDiag {
      sqlstate: *b"54001",
      vendor_code: 1442,
      msg: "mock trigger depth exceeded",
    },
    SqlErr::InvalidReplicaTag(_) => DialectDiag {
      sqlstate: *b"22023",
      vendor_code: 1210,
      msg: "mock invalid replica tag",
    },
    _ => DialectDiag {
      sqlstate: *b"XX000",
      vendor_code: 1105,
      msg: "mock internal sql error",
    },
  }
}

impl SqlDialect for MockDialect {
  const ENGINE: EngineId = EngineId::PG;
  const QUOTE_STYLE: QuoteStyle = QuoteStyle::DoubleQuote;
  const UNQUOTED_FOLD: CaseFold = CaseFold::Lower;
  const TABLE_CASE_SENSITIVE: bool = true;
  const COLUMN_CASE_SENSITIVE: bool = true;
  const EMPTY_STR_IS_NULL: bool = false;
  const CONCAT_NULL_PROPAGATES: bool = true;
  const CONCAT_FN_NULL_PROPAGATES: bool = false;
  const IMPLICIT_SYS_COL_LI: &'static [&'static str] = &["ctid"];
  const LITERAL_ESCAPE: LiteralEscape = LiteralEscape::Doubled;
  const INT_AS_BOOL: bool = false;
  const AVG_INT_SCALE: u8 = 4;
  const BOOL_TEXT: (&'static str, &'static str) = ("t", "f");
  const FLOAT_NAN_HIGH: bool = true;
  const TRIGGER_ORDER: TriggerOrder = TriggerOrder::Name;
  const ASC_DEFAULT_NULL: DefaultNullOrder = DefaultNullOrder::Last;
  const DESC_DEFAULT_NULL: DefaultNullOrder = DefaultNullOrder::First;
  const NAMESPACE_MODEL: NamespaceModel = NamespaceModel::ThreeLevel;
  const TXN_DDL_MODE: TxnDdlMode = TxnDdlMode::Transactional;
  const DIV_BY_ZERO: DivByZeroMode = DivByZeroMode::Error;
  const OVERFLOW_MODE: OverflowMode = OverflowMode::Error;
  const DML_OVERFLOW_MODE: DmlCoercion = DmlCoercion::Error;

  fn is_reserved_keyword(word: &str) -> bool {
    matches!(word, "select" | "from" | "where" | "table" | "order")
  }

  fn pushdown_safe(feature: PushdownFeature, mode_flag: u64) -> bool {
    resolve_pushdown(FLAG_CONCAT_SKIP_NULL, feature, mode_flag)
  }

  fn map_error(err: &SqlErr) -> DialectDiag {
    map_mock_error(err)
  }
}

impl<const FLAGS: u32> SqlDialect for MockCfgDialect<FLAGS> {
  const ENGINE: EngineId = if FLAGS & FLAG_BACKTICK != 0 {
    EngineId::MARIADB
  } else if FLAGS & FLAG_EMPTY_IS_NULL != 0 {
    EngineId::ORACLE
  } else {
    EngineId::PG
  };
  const QUOTE_STYLE: QuoteStyle = if FLAGS & FLAG_BACKTICK != 0 {
    QuoteStyle::Backtick
  } else {
    QuoteStyle::DoubleQuote
  };
  const UNQUOTED_FOLD: CaseFold = resolve_fold(FLAGS);
  const TABLE_CASE_SENSITIVE: bool = FLAGS & FLAG_FOLD_PRESERVE == 0;
  const COLUMN_CASE_SENSITIVE: bool = true;
  const EMPTY_STR_IS_NULL: bool = FLAGS & FLAG_EMPTY_IS_NULL != 0;
  const CONCAT_NULL_PROPAGATES: bool = FLAGS & FLAG_EMPTY_IS_NULL == 0;
  const CONCAT_FN_NULL_PROPAGATES: bool = FLAGS & FLAG_CONCAT_SKIP_NULL == 0;
  const IMPLICIT_SYS_COL_LI: &'static [&'static str] = &[];
  const LITERAL_ESCAPE: LiteralEscape = if FLAGS & FLAG_BACKTICK != 0 {
    LiteralEscape::Backslash
  } else {
    LiteralEscape::Doubled
  };
  const INT_AS_BOOL: bool = FLAGS & FLAG_BACKTICK != 0;
  const AVG_INT_SCALE: u8 = 4;
  const BOOL_TEXT: (&'static str, &'static str) = if FLAGS & FLAG_BACKTICK != 0 {
    ("1", "0")
  } else {
    ("t", "f")
  };
  const FLOAT_NAN_HIGH: bool = true;
  const TRIGGER_ORDER: TriggerOrder = if FLAGS & FLAG_TRIGGER_CREATION_ORDER != 0 {
    TriggerOrder::Creation
  } else {
    TriggerOrder::Name
  };
  const ASC_DEFAULT_NULL: DefaultNullOrder = if FLAGS & FLAG_BACKTICK != 0 {
    DefaultNullOrder::First
  } else {
    DefaultNullOrder::Last
  };
  const DESC_DEFAULT_NULL: DefaultNullOrder = if FLAGS & FLAG_BACKTICK != 0 {
    DefaultNullOrder::Last
  } else {
    DefaultNullOrder::First
  };
  const NAMESPACE_MODEL: NamespaceModel = if FLAGS & FLAG_BACKTICK != 0 {
    NamespaceModel::TwoLevel
  } else if FLAGS & FLAG_EMPTY_IS_NULL != 0 {
    NamespaceModel::UserAsSchema
  } else {
    NamespaceModel::ThreeLevel
  };
  const TXN_DDL_MODE: TxnDdlMode = if FLAGS & FLAG_DDL_IMPLICIT_COMMIT != 0 {
    TxnDdlMode::ImplicitCommitBeforeAfter
  } else {
    TxnDdlMode::Transactional
  };
  const DIV_BY_ZERO: DivByZeroMode = if FLAGS & FLAG_DIV_NULL_WARN != 0 {
    DivByZeroMode::NullWarning
  } else {
    DivByZeroMode::Error
  };
  const OVERFLOW_MODE: OverflowMode = if FLAGS & FLAG_OVERFLOW_SATURATE != 0 {
    OverflowMode::SaturateWarning
  } else {
    OverflowMode::Error
  };
  const DML_OVERFLOW_MODE: DmlCoercion = if FLAGS & FLAG_DML_SATURATE != 0 {
    DmlCoercion::SaturateWarning
  } else {
    DmlCoercion::Error
  };

  fn pushdown_safe(feature: PushdownFeature, mode_flag: u64) -> bool {
    resolve_pushdown(FLAGS, feature, mode_flag)
  }

  fn map_error(err: &SqlErr) -> DialectDiag {
    map_mock_error(err)
  }
}
