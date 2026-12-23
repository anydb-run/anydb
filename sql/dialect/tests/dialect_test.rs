//! Compile-time monomorphization tests across PostgreSQL, MariaDB and Oracle dialects.

use std::io::Error as IoError;

use anydb_base::{DatabaseId, Error, SchemaId, TimeoutKind};
use anydb_spi_type::EngineId;
use anydb_sql_dialect::{
  DefaultNullOrder, DmlCoercion, LiteralEscape, MariaDbDialect, NamespaceModel, NoSysView,
  OracleDialect, OverflowMode, PgDialect, PushdownFeature, QuoteStyle, SessionMode, SqlDialect,
  SysViewProviderSpi, TriggerOrder, TxnDdlMode,
};

fn normalize_ident<D: SqlDialect>(raw: &str, quoted: bool) -> String {
  let mut out = String::new();
  D::fold_ident(raw, quoted, &mut out);
  out
}

fn sample_error_li() -> Vec<Error> {
  vec![
    Error::NumericOutOfRange("int4"),
    Error::DivisionByZero,
    Error::NumericInvalid("decimal"),
    Error::InvalidText("integer"),
    Error::InvalidParameter("limit"),
    Error::NumericNotFinite,
    Error::Permission,
    Error::Conflict,
    Error::LimitExceeded("depth"),
    Error::UndefinedTable("users"),
    Error::DuplicateTable("users"),
    Error::KeyRange("bounds"),
    Error::Scope("keyspace"),
    Error::Tso("bytes"),
    Error::DatumType,
    Error::Batch("width"),
    Error::Protocol("frame"),
    Error::Codec("wire"),
    Error::Catalog("schema"),
    Error::Sql("select"),
    Error::Auth,
    Error::Timeout(TimeoutKind::Statement),
    Error::Timeout(TimeoutKind::Transaction),
    Error::Timeout(TimeoutKind::IdleInTransaction),
    Error::Timeout(TimeoutKind::IdleSession),
    Error::Timeout(TimeoutKind::Lock),
    Error::Canceled,
    Error::Internal("invariant"),
    Error::FailedTxn,
    Error::Deadlock,
    Error::Unsupported("merge"),
    Error::ActiveTxn,
    Error::Io(IoError::other("socket")),
  ]
}

#[test]
fn identifier_folding_and_quote_style() {
  assert_eq!(PgDialect::QUOTE_STYLE, QuoteStyle::DoubleQuote);
  assert_eq!(MariaDbDialect::QUOTE_STYLE, QuoteStyle::Backtick);
  assert_eq!(OracleDialect::QUOTE_STYLE, QuoteStyle::DoubleQuote);

  assert_eq!(normalize_ident::<PgDialect>("MyTable", false), "mytable");
  assert_eq!(normalize_ident::<PgDialect>("MyTable", true), "MyTable");
  assert_eq!(normalize_ident::<OracleDialect>("emp_no", false), "EMP_NO");
  assert_eq!(normalize_ident::<OracleDialect>("emp_no", true), "emp_no");
  assert_eq!(normalize_ident::<MariaDbDialect>("Orders", false), "Orders");

  // ASCII folding must preserve non-ASCII bytes and never re-encode them.
  assert_eq!(normalize_ident::<PgDialect>("École", false), "École");
  assert_eq!(normalize_ident::<OracleDialect>("École", false), "ÉCOLE");
  assert_eq!(normalize_ident::<PgDialect>("École", true), "École");
  assert_eq!(normalize_ident::<MariaDbDialect>("École", false), "École");
}

#[test]
fn null_namespace_ddl_and_pushdown_policy() {
  const {
    assert!(!OracleDialect::CONCAT_NULL_PROPAGATES);
    assert!(PgDialect::CONCAT_NULL_PROPAGATES);
    assert!(MariaDbDialect::CONCAT_NULL_PROPAGATES);
    assert!(matches!(
      PgDialect::ASC_DEFAULT_NULL,
      DefaultNullOrder::Last
    ));
    assert!(matches!(
      MariaDbDialect::ASC_DEFAULT_NULL,
      DefaultNullOrder::First
    ));
    assert!(matches!(
      OracleDialect::ASC_DEFAULT_NULL,
      DefaultNullOrder::Last
    ));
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
    assert!(!PgDialect::CONCAT_FN_NULL_PROPAGATES);
    assert!(MariaDbDialect::CONCAT_FN_NULL_PROPAGATES);
    assert!(!PgDialect::IMPLICIT_SYS_COL_LI.is_empty());
    assert!(MariaDbDialect::IMPLICIT_SYS_COL_LI.is_empty());
    assert!(matches!(
      PgDialect::LITERAL_ESCAPE,
      LiteralEscape::BackslashPrefixed
    ));
    assert!(matches!(PgDialect::TRIGGER_ORDER, TriggerOrder::Name));
    assert!(matches!(
      MariaDbDialect::TRIGGER_ORDER,
      TriggerOrder::Creation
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
    assert!(matches!(PgDialect::OVERFLOW_MODE, OverflowMode::Error));
    assert!(matches!(MariaDbDialect::OVERFLOW_MODE, OverflowMode::Error));
    assert!(matches!(
      MariaDbDialect::DML_OVERFLOW_MODE,
      DmlCoercion::SaturateWarning
    ));
    assert!(matches!(PgDialect::DML_OVERFLOW_MODE, DmlCoercion::Error));
  }

  assert_eq!(PgDialect::BOOL_TEXT, ("t", "f"));
  assert_eq!(MariaDbDialect::BOOL_TEXT, ("1", "0"));
  assert_eq!(PgDialect::default_search_path(), &["$user", "public"]);
  assert_eq!(MariaDbDialect::default_search_path(), &["public"]);
  assert!(!PgDialect::is_empty_str_null(""));
  assert!(!MariaDbDialect::is_empty_str_null(""));
  assert!(OracleDialect::is_empty_str_null(""));
  assert!(!OracleDialect::is_empty_str_null("x"));

  assert!(!OracleDialect::tikv_pushdown_safe(
    PushdownFeature::EmptyStringNull,
    SessionMode::default()
  ));
  // `NaN` orders above finite values in both dialects, so TiKV may evaluate
  // that ordering for Oracle.
  assert!(OracleDialect::tikv_pushdown_safe(
    PushdownFeature::FloatOrderNaN,
    SessionMode::default()
  ));
  for feature in [
    PushdownFeature::DivExpr,
    PushdownFeature::ConcatExpr,
    PushdownFeature::CaseInsensitiveLike,
    PushdownFeature::UnsignedInt,
    PushdownFeature::NonBinaryCollation,
    PushdownFeature::IntDiv,
  ] {
    assert!(
      !OracleDialect::tikv_pushdown_safe(feature, SessionMode::default()),
      "Oracle cannot push {feature:?} into TiKV"
    );
  }
  assert!(PgDialect::tikv_pushdown_safe(
    PushdownFeature::EmptyStringNull,
    SessionMode::default()
  ));
  assert!(MariaDbDialect::tikv_pushdown_safe(
    PushdownFeature::UnsignedInt,
    SessionMode::default()
  ));
  assert!(!MariaDbDialect::tikv_pushdown_safe(
    PushdownFeature::DivExpr,
    SessionMode::default()
  ));
  assert!(!PgDialect::tikv_pushdown_safe(
    PushdownFeature::UnsignedInt,
    SessionMode::default()
  ));
}

#[test]
fn error_mapping_native_code_per_dialect() {
  const {
    assert!(PgDialect::KIND.get() == EngineId::PG.get());
    assert!(MariaDbDialect::KIND.get() == EngineId::MARIADB.get());
    assert!(OracleDialect::KIND.get() == EngineId::ORACLE.get());
  }

  // Every engine-neutral variant must map to a complete dialect diagnostic.
  for err in sample_error_li() {
    for (code, message) in [
      {
        let diag = PgDialect::map_error(&err);
        (diag.code, diag.message)
      },
      {
        let diag = MariaDbDialect::map_error(&err);
        (diag.code, diag.message)
      },
      {
        let diag = OracleDialect::map_error(&err);
        (diag.code, diag.message)
      },
    ] {
      assert!(!code.is_empty());
      assert!(!message.is_empty());
    }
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

  // MariaDB 13 exact errno/SQLSTATE pairs.
  let overflow = Error::NumericOutOfRange("int8");
  assert_eq!(MariaDbDialect::map_error(&overflow).vendor_errno, 1690);
  assert_eq!(MariaDbDialect::map_error(&overflow).code, "22003");
  let bad_numeric = Error::NumericInvalid("decimal");
  assert_eq!(MariaDbDialect::map_error(&bad_numeric).code, "22007");
  let too_big = Error::LimitExceeded("join");
  assert_eq!(MariaDbDialect::map_error(&too_big).code, "42000");
  assert_eq!(MariaDbDialect::map_error(&too_big).vendor_errno, 1104);
  let active = Error::ActiveTxn;
  assert_eq!(MariaDbDialect::map_error(&active).vendor_errno, 1192);
  assert_eq!(MariaDbDialect::map_error(&active).code, "HY000");
  let io = Error::Io(IoError::other("socket"));
  assert_eq!(MariaDbDialect::map_error(&io).code, "08S01");
  assert_eq!(MariaDbDialect::map_error(&io).vendor_errno, 1158);
  let idle = Error::Timeout(TimeoutKind::IdleSession);
  assert_eq!(MariaDbDialect::map_error(&idle).vendor_errno, 1184);
  assert_eq!(MariaDbDialect::map_error(&idle).code, "08S01");
  let failed = Error::FailedTxn;
  assert_ne!(MariaDbDialect::map_error(&failed).vendor_errno, 1196);
}

#[test]
fn reserved_keyword_classification_is_case_insensitive() {
  for dialect in ["pg", "mariadb", "oracle"] {
    let probe = |word: &str| match dialect {
      "pg" => PgDialect::is_reserved_keyword(word),
      "mariadb" => MariaDbDialect::is_reserved_keyword(word),
      _ => OracleDialect::is_reserved_keyword(word),
    };
    assert!(probe("select"), "{dialect} must treat SELECT as reserved");
    assert!(probe("SELECT"), "{dialect} must match upper case");
    assert!(probe("Select"), "{dialect} must match mixed case");
    assert!(!probe("orders"), "{dialect} must accept a plain identifier");
    assert!(!probe("École"), "{dialect} must reject non-ASCII probes");
  }

  // MariaDB 13 keywords that MySQL 8.0 tables mistook for non-reserved.
  for word in [
    "returning",
    "offset",
    "current_role",
    "vector",
    "begin",
    "portion",
    "deny",
    "conversion",
    "current_path",
    "stats_persistent",
    "stats_auto_recalc",
    "stats_sample_pages",
  ] {
    assert!(
      MariaDbDialect::is_reserved_keyword(word),
      "MariaDB must quote {word}"
    );
  }
  // Keywords that do not exist in MariaDB lex.h must not be reported.
  for word in ["accessible", "optimizer_costs"] {
    assert!(
      !MariaDbDialect::is_reserved_keyword(word),
      "MariaDB must not quote {word}"
    );
  }

  // IvorySQL 6 reserved keywords missing from the Oracle table.
  for word in [
    "case",
    "cast",
    "constraint",
    "end",
    "false",
    "fetch",
    "foreign",
    "limit",
    "offset",
    "only",
    "primary",
    "references",
    "returning",
    "true",
    "using",
    "when",
    "window",
  ] {
    assert!(
      OracleDialect::is_reserved_keyword(word),
      "Oracle must quote {word}"
    );
  }
}

struct LocalProvider;

impl SysViewProviderSpi for LocalProvider {
  fn is_system_schema(schema: &str) -> bool {
    schema == "pg_catalog"
  }

  fn implicit_system_schema() -> Option<&'static str> {
    Some("pg_catalog")
  }

  fn system_schema_id() -> SchemaId {
    SchemaId::new(0)
  }

  fn system_schema_name() -> &'static str {
    "pg_catalog"
  }

  fn is_system_relation(schema: &str, name: &str) -> bool {
    schema == "pg_catalog" && name == "pg_class"
  }

  fn is_billing_view(view_id: u32) -> bool {
    view_id == 9_001
  }

  fn is_org_scope_view(view_id: u32) -> bool {
    view_id == 9_001
  }

  fn is_readonly_system_id(id: u32) -> bool {
    id < 16_384
  }
}

#[test]
fn no_sys_view_has_no_named_system_schema() {
  assert!(NoSysView::system_schema_name_of_id(SchemaId::new(0)).is_none());
  assert!(NoSysView::system_schema_name_of_id(SchemaId::new(1)).is_none());
}

#[test]
fn compile_time_provider_reports_context_free_fact() {
  assert!(LocalProvider::is_billing_view(9_001));
  assert!(!LocalProvider::is_billing_view(1));
  assert!(LocalProvider::is_system_relation("pg_catalog", "pg_class"));
  assert!(!LocalProvider::is_system_relation("public", "pg_class"));
  assert_eq!(DatabaseId::new(1).get(), 1);
}

fn strategy_flags<D: SqlDialect>() -> (bool, bool) {
  (D::HAS_HIDDEN_ROWID_PK, D::SUPPORTS_HIERARCHICAL_ROWNUM)
}

#[test]
fn dialect_strategy_constants_select_engine_specific_rules() {
  assert_eq!(strategy_flags::<PgDialect>(), (false, false));
  assert_eq!(strategy_flags::<MariaDbDialect>(), (true, false));
  assert_eq!(strategy_flags::<OracleDialect>(), (false, true));
}

#[test]
fn shared_system_view_ranges_classify_identifiers() {
  use anydb_sql_dialect::{
    BILLING_VIEW_BEGIN, BILLING_VIEW_END, ORG_VIEW_END, SYSTEM_ID_BEGIN, SYSTEM_ID_END,
    is_billing_view_id, is_org_scope_view_id, is_readonly_system_id,
  };
  assert!(is_readonly_system_id(SYSTEM_ID_BEGIN));
  assert!(is_readonly_system_id(SYSTEM_ID_END));
  assert!(!is_readonly_system_id(SYSTEM_ID_END + 1));
  assert!(is_billing_view_id(BILLING_VIEW_BEGIN));
  assert!(is_billing_view_id(BILLING_VIEW_END));
  assert!(!is_billing_view_id(BILLING_VIEW_END + 1));
  assert!(is_org_scope_view_id(ORG_VIEW_END));
  assert!(!is_org_scope_view_id(ORG_VIEW_END + 1));
  assert!(!is_org_scope_view_id(BILLING_VIEW_BEGIN - 1));
}
