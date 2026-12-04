//! Compile-time monomorphization tests across PostgreSQL, MariaDB and Oracle dialects.

use anydb_base::{DatabaseId, EngineKind, Error, TimeoutKind};
use anydb_sql_dialect::{
  MariaDbDialect, NamespaceModel, NoopSysViewProvider, NullsOrder, OracleDialect, PgDialect,
  PushdownFeature, QuoteStyle, SqlDialect, SysViewLookup, SysViewProviderSpi, TxnDdlMode,
};

fn normalize_ident<D: SqlDialect>(raw: &str, quoted: bool) -> String {
  let mut out = String::new();
  D::fold_ident(raw, quoted, &mut out);
  out
}

#[test]
fn identifier_folding_and_quotes_follow_each_dialect() {
  assert_eq!(PgDialect::QUOTE_STYLE, QuoteStyle::DoubleQuote);
  assert_eq!(MariaDbDialect::QUOTE_STYLE, QuoteStyle::Backtick);
  assert_eq!(OracleDialect::QUOTE_STYLE, QuoteStyle::DoubleQuote);

  assert_eq!(normalize_ident::<PgDialect>("MyTable", false), "mytable");
  assert_eq!(normalize_ident::<PgDialect>("MyTable", true), "MyTable");
  assert_eq!(normalize_ident::<OracleDialect>("emp_no", false), "EMP_NO");
  assert_eq!(normalize_ident::<OracleDialect>("emp_no", true), "emp_no");
  assert_eq!(normalize_ident::<MariaDbDialect>("Orders", false), "Orders");
}

#[test]
fn null_namespace_ddl_and_pushdown_policies() {
  const {
    assert!(!OracleDialect::CONCAT_NULL_PROPAGATES);
    assert!(PgDialect::CONCAT_NULL_PROPAGATES);
    assert!(MariaDbDialect::CONCAT_NULL_PROPAGATES);
    assert!(matches!(PgDialect::ASC_DEFAULT_NULLS, NullsOrder::Last));
    assert!(matches!(
      MariaDbDialect::ASC_DEFAULT_NULLS,
      NullsOrder::First
    ));
    assert!(matches!(OracleDialect::ASC_DEFAULT_NULLS, NullsOrder::Last));
    assert!(matches!(
      PgDialect::NAMESPACE_MODEL,
      NamespaceModel::ThreeLevel
    ));
    assert!(matches!(
      MariaDbDialect::NAMESPACE_MODEL,
      NamespaceModel::TwoLevel
    ));
    assert!(matches!(
      OracleDialect::NAMESPACE_MODEL,
      NamespaceModel::UserAsSchema
    ));
    assert!(matches!(PgDialect::TXN_DDL_MODE, TxnDdlMode::Transactional));
    assert!(matches!(
      MariaDbDialect::TXN_DDL_MODE,
      TxnDdlMode::ImplicitCommitBeforeAfter
    ));
    assert!(matches!(
      OracleDialect::TXN_DDL_MODE,
      TxnDdlMode::ImplicitCommitBeforeAfter
    ));
  }

  assert!(!PgDialect::is_empty_str_null(""));
  assert!(!MariaDbDialect::is_empty_str_null(""));
  assert!(OracleDialect::is_empty_str_null(""));
  assert!(!OracleDialect::is_empty_str_null("x"));

  assert!(!OracleDialect::tikv_pushdown_safe(
    PushdownFeature::EmptyStringNull
  ));
  assert!(PgDialect::tikv_pushdown_safe(
    PushdownFeature::EmptyStringNull
  ));
  assert!(MariaDbDialect::tikv_pushdown_safe(
    PushdownFeature::UnsignedInt
  ));
  assert!(!PgDialect::tikv_pushdown_safe(PushdownFeature::UnsignedInt));
}

#[test]
fn error_mapping_produces_native_codes_per_dialect() {
  const {
    assert!(matches!(PgDialect::KIND, EngineKind::Pg));
    assert!(matches!(MariaDbDialect::KIND, EngineKind::MariaDb));
    assert!(matches!(OracleDialect::KIND, EngineKind::Oracle));
  }
  let undef = Error::UndefinedTable("users");
  assert_eq!(PgDialect::map_error(&undef).code, "42P01");
  assert_eq!(MariaDbDialect::map_error(&undef).vendor_errno, 1146);
  assert_eq!(MariaDbDialect::map_error(&undef).code, "42S02");
  assert_eq!(OracleDialect::map_error(&undef).code, "ORA-00942");

  let div0 = Error::DivisionByZero;
  assert_eq!(PgDialect::map_error(&div0).code, "22012");
  assert_eq!(MariaDbDialect::map_error(&div0).vendor_errno, 1365);
  assert_eq!(OracleDialect::map_error(&div0).code, "ORA-01476");

  let stmt_to = Error::Timeout(TimeoutKind::Statement);
  assert_eq!(PgDialect::map_error(&stmt_to).code, "57014");
  assert_eq!(MariaDbDialect::map_error(&stmt_to).vendor_errno, 1969);
  assert_eq!(OracleDialect::map_error(&stmt_to).code, "ORA-01013");
}

#[test]
fn reserved_keyword_classification_matches_each_dialect() {
  assert!(PgDialect::is_reserved_keyword("select"));
  assert!(PgDialect::is_reserved_keyword("between"));
  assert!(!PgDialect::is_reserved_keyword("orders"));
  assert!(MariaDbDialect::is_reserved_keyword("SELECT"));
  assert!(MariaDbDialect::is_reserved_keyword("accessible"));
  assert!(!MariaDbDialect::is_reserved_keyword("orders"));
  assert!(OracleDialect::is_reserved_keyword("SELECT"));
  assert!(OracleDialect::is_reserved_keyword("ROWNUM"));
  assert!(!OracleDialect::is_reserved_keyword("ORDERS"));
}

#[test]
fn noop_system_view_provider_reports_every_lookup_as_missing() {
  let lookup = SysViewLookup::new(DatabaseId::new(1), "pg_catalog", "pg_class");
  assert!(!NoopSysViewProvider::is_billing_view(9_001));
  assert!(!NoopSysViewProvider::is_system_relation(
    "pg_catalog",
    "pg_class"
  ));
  assert!(NoopSysViewProvider::scan_relation(&lookup).is_none());
  assert!(NoopSysViewProvider::eval_builtin("current_database", &[]).is_none());
  assert!(NoopSysViewProvider::resolve_regclass("t").is_none());
  assert!(NoopSysViewProvider::get_setting("search_path").is_none());
}
