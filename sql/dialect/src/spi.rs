//! Zero-cost adapters bridging [`crate::SqlDialect`] to [`anydb_spi_sql::SqlDialect`].

use core::marker::PhantomData;

use anydb_base::{EngineKind, Error as BaseError, SqlType as BaseSqlType};
use anydb_spi_sql::{
  CaseFold as SpiCaseFold, DefaultNullOrder as SpiDefaultNullOrder, DialectDiag as SpiDialectDiag,
  DivByZeroMode as SpiDivByZeroMode, DmlCoercion as SpiDmlCoercion,
  LiteralEscape as SpiLiteralEscape, NamespaceModel as SpiNamespaceModel,
  OverflowMode as SpiOverflowMode, PushdownFeature as SpiPushdownFeature,
  QuoteStyle as SpiQuoteStyle, SqlDialect as SpiSqlDialect, SqlErr,
  TriggerOrder as SpiTriggerOrder, TxnDdlMode as SpiTxnDdlMode,
};
use anydb_spi_type::{EngineId, SqlType as SpiSqlType};

use crate::{
  mariadb::MariaDbDialect,
  mariadb_mode::MariaDbSqlMode,
  oracle::OracleDialect,
  pg::PgDialect,
  policy::{
    CaseFold, DefaultNullOrder, DivByZeroMode, DmlCoercion, LiteralEscape, NamespaceModel,
    OverflowMode, PushdownFeature, QuoteStyle, SessionMode, TriggerOrder, TxnDdlMode,
  },
  trait_def::SqlDialect,
};

#[inline]
const fn to_engine_id(kind: EngineKind) -> EngineId {
  match kind {
    EngineKind::Pg => EngineId::PG,
    EngineKind::MariaDb => EngineId::MARIADB,
    EngineKind::Oracle => EngineId::ORACLE,
    EngineKind::Valkey => EngineId::VALKEY,
  }
}

#[inline]
const fn to_spi_quote_style(style: QuoteStyle) -> SpiQuoteStyle {
  match style {
    QuoteStyle::DoubleQuote => SpiQuoteStyle::DoubleQuote,
    QuoteStyle::Backtick => SpiQuoteStyle::Backtick,
  }
}

#[inline]
const fn to_spi_case_fold(fold: CaseFold) -> SpiCaseFold {
  match fold {
    CaseFold::Lower => SpiCaseFold::Lower,
    CaseFold::Upper => SpiCaseFold::Upper,
    CaseFold::Preserve => SpiCaseFold::Preserve,
  }
}

#[inline]
const fn to_spi_literal_escape(escape: LiteralEscape) -> SpiLiteralEscape {
  match escape {
    LiteralEscape::Doubled => SpiLiteralEscape::Doubled,
    LiteralEscape::Backslash => SpiLiteralEscape::Backslash,
    LiteralEscape::BackslashPrefixed => SpiLiteralEscape::BackslashPrefixed,
  }
}

#[inline]
const fn to_spi_trigger_order(order: TriggerOrder) -> SpiTriggerOrder {
  match order {
    TriggerOrder::Creation => SpiTriggerOrder::Creation,
    TriggerOrder::Name => SpiTriggerOrder::Name,
  }
}

#[inline]
const fn to_spi_null_order(order: DefaultNullOrder) -> SpiDefaultNullOrder {
  match order {
    DefaultNullOrder::First => SpiDefaultNullOrder::First,
    DefaultNullOrder::Last => SpiDefaultNullOrder::Last,
  }
}

#[inline]
const fn to_spi_namespace_model(model: NamespaceModel) -> SpiNamespaceModel {
  match model {
    NamespaceModel::ThreeLevel => SpiNamespaceModel::ThreeLevel,
    NamespaceModel::TwoLevel => SpiNamespaceModel::TwoLevel,
    NamespaceModel::UserAsSchema => SpiNamespaceModel::UserAsSchema,
  }
}

#[inline]
const fn to_spi_txn_ddl_mode(mode: TxnDdlMode) -> SpiTxnDdlMode {
  match mode {
    TxnDdlMode::Transactional => SpiTxnDdlMode::Transactional,
    TxnDdlMode::ImplicitCommitBeforeAfter => SpiTxnDdlMode::ImplicitCommitBeforeAfter,
  }
}

#[inline]
const fn to_spi_div_by_zero(mode: DivByZeroMode) -> SpiDivByZeroMode {
  match mode {
    DivByZeroMode::Error => SpiDivByZeroMode::Error,
    DivByZeroMode::NullWarning => SpiDivByZeroMode::NullWarning,
  }
}

#[inline]
const fn to_spi_overflow_mode(mode: OverflowMode) -> SpiOverflowMode {
  match mode {
    OverflowMode::Error => SpiOverflowMode::Error,
    OverflowMode::SaturateWarning => SpiOverflowMode::SaturateWarning,
  }
}

#[inline]
const fn to_spi_dml_coercion(mode: DmlCoercion) -> SpiDmlCoercion {
  match mode {
    DmlCoercion::Error => SpiDmlCoercion::Error,
    DmlCoercion::SaturateWarning => SpiDmlCoercion::SaturateWarning,
  }
}

#[inline]
const fn to_local_pushdown_feature(feature: SpiPushdownFeature) -> PushdownFeature {
  match feature {
    SpiPushdownFeature::DivExpr => PushdownFeature::DivExpr,
    SpiPushdownFeature::ConcatExpr => PushdownFeature::ConcatExpr,
    SpiPushdownFeature::EmptyStringNull => PushdownFeature::EmptyStringNull,
    SpiPushdownFeature::CaseInsensitiveLike => PushdownFeature::CaseInsensitiveLike,
    SpiPushdownFeature::UnsignedInt => PushdownFeature::UnsignedInt,
    SpiPushdownFeature::FloatOrderNaN => PushdownFeature::FloatOrderNaN,
    SpiPushdownFeature::NonBinaryCollation => PushdownFeature::NonBinaryCollation,
    SpiPushdownFeature::IntDiv => PushdownFeature::IntDiv,
  }
}

#[inline]
const fn to_base_sql_type(ty: SpiSqlType) -> BaseSqlType {
  match BaseSqlType::from_type_id(ty.type_id()) {
    Some(base) => base,
    None => BaseSqlType::Unknown,
  }
}

#[inline]
const fn to_spi_sql_type(ty: BaseSqlType) -> SpiSqlType {
  match SpiSqlType::from_type_id(ty.type_id()) {
    Some(spi) => spi,
    None => SpiSqlType::Unknown,
  }
}

#[inline]
fn to_session_mode(mode_flag: u64) -> SessionMode {
  let bits = (mode_flag & u64::from(u16::MAX)) as u16;
  SessionMode::from(MariaDbSqlMode::from_bits(bits))
}

#[inline]
const fn to_base_err(err: &SqlErr) -> BaseError {
  match err {
    SqlErr::Syntax(_) => BaseError::Sql("syntax error"),
    SqlErr::Unsupported(_) => BaseError::Unsupported("unsupported sql feature"),
    SqlErr::RoutineNotFound(_) => BaseError::Catalog("routine not found"),
    SqlErr::RoutineFail(_) => BaseError::Internal("routine error"),
    SqlErr::CursorExhausted => BaseError::Protocol("cursor exhausted"),
    SqlErr::TriggerDepth { .. } => BaseError::LimitExceeded("trigger recursion depth exceeded"),
    SqlErr::TriggerFail(_) => BaseError::Internal("trigger error"),
    SqlErr::InvalidReplicaTag(_) => BaseError::InvalidParameter("invalid replica tag"),
    SqlErr::ReplFail(_) => BaseError::Internal("replication error"),
    SqlErr::Type(_) => BaseError::DatumType,
    SqlErr::Rel(_) => BaseError::Catalog("relational error"),
    SqlErr::Diag(_) | SqlErr::Internal(_) | _ => BaseError::Internal("internal sql error"),
  }
}

#[inline]
fn parse_sqlstate5(raw: &[u8]) -> Option<[u8; 5]> {
  let state: [u8; 5] = raw.try_into().ok()?;
  state.iter().all(u8::is_ascii_alphanumeric).then_some(state)
}

fn map_spi_diag<D: SqlDialect>(err: &SqlErr) -> SpiDialectDiag {
  let base_err = to_base_err(err);
  let diag = D::map_error(&base_err);
  // Preserve explicit SQLSTATE on `SqlErr::Diag`; Oracle returns vendor codes
  // like "ORA-00933", so fall back to ISO SQLSTATE while keeping vendor_code.
  let sqlstate = match err {
    SqlErr::Diag(inner) => parse_sqlstate5(&inner.sqlstate),
    _ => None,
  }
  .or_else(|| parse_sqlstate5(diag.code.as_bytes()))
  .or_else(|| parse_sqlstate5(base_err.sqlstate().as_bytes()))
  .or_else(|| parse_sqlstate5(&err.sqlstate()))
  .unwrap_or(*b"XX000");
  let vendor_code = if diag.vendor_errno != 0 {
    diag.vendor_errno
  } else {
    err.diag().map_or(0, |inner| inner.vendor_code)
  };
  SpiDialectDiag {
    sqlstate,
    vendor_code,
    msg: diag.message,
  }
}

/// Zero-sized adapter exposing any [`crate::SqlDialect`] as [`anydb_spi_sql::SqlDialect`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SpiDialectAdapter<D>(PhantomData<D>);

impl<D: SqlDialect> SpiSqlDialect for SpiDialectAdapter<D> {
  const ENGINE: EngineId = to_engine_id(D::KIND);
  const QUOTE_STYLE: SpiQuoteStyle = to_spi_quote_style(D::QUOTE_STYLE);
  const UNQUOTED_FOLD: SpiCaseFold = to_spi_case_fold(D::UNQUOTED_FOLD);
  const TABLE_CASE_SENSITIVE: bool = D::TABLE_CASE_SENSITIVE;
  const COLUMN_CASE_SENSITIVE: bool = D::COLUMN_CASE_SENSITIVE;
  const HAS_HIDDEN_ROWID_PK: bool = D::HAS_HIDDEN_ROWID_PK;
  const SUPPORTS_HIERARCHICAL_ROWNUM: bool = D::SUPPORTS_HIERARCHICAL_ROWNUM;
  const EMPTY_STR_IS_NULL: bool = D::EMPTY_STR_IS_NULL;
  const CONCAT_NULL_PROPAGATES: bool = D::CONCAT_NULL_PROPAGATES;
  const CONCAT_FN_NULL_PROPAGATES: bool = D::CONCAT_FN_NULL_PROPAGATES;
  const IMPLICIT_SYS_COL_LI: &'static [&'static str] = D::IMPLICIT_SYS_COL_LI;
  const LITERAL_ESCAPE: SpiLiteralEscape = to_spi_literal_escape(D::LITERAL_ESCAPE);
  const INT_AS_BOOL: bool = D::INT_AS_BOOL;
  const AVG_INT_SCALE: u8 = D::AVG_INT_SCALE;
  const BOOL_TEXT: (&'static str, &'static str) = D::BOOL_TEXT;
  const FLOAT_NAN_HIGH: bool = D::FLOAT_NAN_HIGH;
  const TRIGGER_ORDER: SpiTriggerOrder = to_spi_trigger_order(D::TRIGGER_ORDER);
  const ASC_DEFAULT_NULL: SpiDefaultNullOrder = to_spi_null_order(D::ASC_DEFAULT_NULL);
  const DESC_DEFAULT_NULL: SpiDefaultNullOrder = to_spi_null_order(D::DESC_DEFAULT_NULL);
  const NAMESPACE_MODEL: SpiNamespaceModel = to_spi_namespace_model(D::NAMESPACE_MODEL);
  const TXN_DDL_MODE: SpiTxnDdlMode = to_spi_txn_ddl_mode(D::TXN_DDL_MODE);
  const DIV_BY_ZERO: SpiDivByZeroMode = to_spi_div_by_zero(D::DIV_BY_ZERO);
  const OVERFLOW_MODE: SpiOverflowMode = to_spi_overflow_mode(D::OVERFLOW_MODE);
  const DML_OVERFLOW_MODE: SpiDmlCoercion = to_spi_dml_coercion(D::DML_OVERFLOW_MODE);

  #[inline]
  fn agg_result_type(name: &str, arg_ty: SpiSqlType, arg_scale: u8) -> SpiSqlType {
    to_spi_sql_type(D::agg_result_type(name, to_base_sql_type(arg_ty), arg_scale))
  }

  #[inline]
  fn default_search_path() -> &'static [&'static str] {
    D::default_search_path()
  }

  #[inline]
  fn fold_ident(raw: &str, quoted: bool, out: &mut String) {
    D::fold_ident(raw, quoted, out);
  }

  #[inline]
  fn is_empty_str_null(val: &str) -> bool {
    D::is_empty_str_null(val)
  }

  #[inline]
  fn is_reserved_keyword(word: &str) -> bool {
    D::is_reserved_keyword(word)
  }

  #[inline]
  fn pushdown_safe(feature: SpiPushdownFeature, mode_flag: u64) -> bool {
    D::tikv_pushdown_safe(to_local_pushdown_feature(feature), to_session_mode(mode_flag))
  }

  #[inline]
  fn map_error(err: &SqlErr) -> SpiDialectDiag {
    map_spi_diag::<D>(err)
  }
}

macro_rules! impl_spi_dialect {
  ($($ty:ty),+ $(,)?) => {
    $(
      impl SpiSqlDialect for $ty {
        const ENGINE: EngineId = <SpiDialectAdapter<$ty> as SpiSqlDialect>::ENGINE;
        const QUOTE_STYLE: SpiQuoteStyle = <SpiDialectAdapter<$ty> as SpiSqlDialect>::QUOTE_STYLE;
        const UNQUOTED_FOLD: SpiCaseFold = <SpiDialectAdapter<$ty> as SpiSqlDialect>::UNQUOTED_FOLD;
        const TABLE_CASE_SENSITIVE: bool =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::TABLE_CASE_SENSITIVE;
        const COLUMN_CASE_SENSITIVE: bool =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::COLUMN_CASE_SENSITIVE;
        const HAS_HIDDEN_ROWID_PK: bool =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::HAS_HIDDEN_ROWID_PK;
        const SUPPORTS_HIERARCHICAL_ROWNUM: bool =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::SUPPORTS_HIERARCHICAL_ROWNUM;
        const EMPTY_STR_IS_NULL: bool =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::EMPTY_STR_IS_NULL;
        const CONCAT_NULL_PROPAGATES: bool =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::CONCAT_NULL_PROPAGATES;
        const CONCAT_FN_NULL_PROPAGATES: bool =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::CONCAT_FN_NULL_PROPAGATES;
        const IMPLICIT_SYS_COL_LI: &'static [&'static str] =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::IMPLICIT_SYS_COL_LI;
        const LITERAL_ESCAPE: SpiLiteralEscape =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::LITERAL_ESCAPE;
        const INT_AS_BOOL: bool = <SpiDialectAdapter<$ty> as SpiSqlDialect>::INT_AS_BOOL;
        const AVG_INT_SCALE: u8 = <SpiDialectAdapter<$ty> as SpiSqlDialect>::AVG_INT_SCALE;
        const BOOL_TEXT: (&'static str, &'static str) =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::BOOL_TEXT;
        const FLOAT_NAN_HIGH: bool = <SpiDialectAdapter<$ty> as SpiSqlDialect>::FLOAT_NAN_HIGH;
        const TRIGGER_ORDER: SpiTriggerOrder =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::TRIGGER_ORDER;
        const ASC_DEFAULT_NULL: SpiDefaultNullOrder =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::ASC_DEFAULT_NULL;
        const DESC_DEFAULT_NULL: SpiDefaultNullOrder =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::DESC_DEFAULT_NULL;
        const NAMESPACE_MODEL: SpiNamespaceModel =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::NAMESPACE_MODEL;
        const TXN_DDL_MODE: SpiTxnDdlMode = <SpiDialectAdapter<$ty> as SpiSqlDialect>::TXN_DDL_MODE;
        const DIV_BY_ZERO: SpiDivByZeroMode =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::DIV_BY_ZERO;
        const OVERFLOW_MODE: SpiOverflowMode =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::OVERFLOW_MODE;
        const DML_OVERFLOW_MODE: SpiDmlCoercion =
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::DML_OVERFLOW_MODE;

        #[inline]
        fn agg_result_type(name: &str, arg_ty: SpiSqlType, arg_scale: u8) -> SpiSqlType {
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::agg_result_type(name, arg_ty, arg_scale)
        }

        #[inline]
        fn default_search_path() -> &'static [&'static str] {
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::default_search_path()
        }

        #[inline]
        fn fold_ident(raw: &str, quoted: bool, out: &mut String) {
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::fold_ident(raw, quoted, out);
        }

        #[inline]
        fn is_empty_str_null(val: &str) -> bool {
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::is_empty_str_null(val)
        }

        #[inline]
        fn is_reserved_keyword(word: &str) -> bool {
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::is_reserved_keyword(word)
        }

        #[inline]
        fn pushdown_safe(feature: SpiPushdownFeature, mode_flag: u64) -> bool {
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::pushdown_safe(feature, mode_flag)
        }

        #[inline]
        fn map_error(err: &SqlErr) -> SpiDialectDiag {
          <SpiDialectAdapter<$ty> as SpiSqlDialect>::map_error(err)
        }
      }
    )+
  };
}

impl_spi_dialect!(PgDialect, MariaDbDialect, OracleDialect);
