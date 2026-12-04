//! Dialect-generic execution policy and static system-view provider dispatch.

use std::cmp::Ordering;

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  DataRow, Error, ExecContext, Result as ExecResult, SortKeySpec, SysEvalHost, SysScanExec,
  SysViewHostSpi, cmp_row, default_null_order, dialect_policy, txn_ddl_policy,
};
use anydb_sql_dialect::{
  MariaDbDialect, NoopSysViewProvider, NullsOrder, OracleDialect, PgDialect, SqlDialect,
  SysViewLookup, SysViewProviderSpi,
};
use anydb_sql_ir::{NullOrder, SortDir};
use anydb_store::TxnDdlPolicy;

/// Deterministic provider used to prove the executor never names PostgreSQL.
struct MockProvider;

impl SysViewProviderSpi for MockProvider {
  type Value = String;
  type Scan = ();
  type Row = Vec<String>;

  fn is_billing_view(oid: u32) -> bool {
    oid == 42
  }

  fn is_system_relation(schema: &str, name: &str) -> bool {
    schema == "pg_catalog" && name == "pg_class"
  }

  fn scan_relation(_lookup: &SysViewLookup) -> Option<Self::Scan> {
    None
  }

  fn eval_builtin(name: &str, _arg_li: &[Self::Value]) -> Option<Self::Value> {
    (name == "current_database").then(|| String::from("mockdb"))
  }

  fn resolve_regclass(text: &str) -> Option<u32> {
    (text == "mock_rel").then_some(7)
  }

  fn get_setting(name: &str) -> Option<String> {
    (name == "search_path").then(|| String::from("mock"))
  }
}

impl SysViewHostSpi for MockProvider {
  fn eval_builtin(&self, name: &str, _arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    match name {
      "current_database" => Ok(OwnedDatum::Text("mockdb".into())),
      _ => Err(Error::Invalid("unsupported mock builtin")),
    }
  }

  fn regclass_oid(&self, text: &str) -> ExecResult<u32> {
    Self::resolve_regclass(text).ok_or_else(|| Error::UnknownRelation(text.to_owned()))
  }

  fn setting(&self, name: &str) -> Option<String> {
    Self::get_setting(name)
  }

  fn scan_row_li(&self, oid: u32, _attrelid: Option<u32>) -> ExecResult<Vec<DataRow>> {
    if Self::is_billing_view(oid) {
      Ok(vec![vec![OwnedDatum::Text("billing".into())]])
    } else {
      Err(Error::UnknownRelation(oid.to_string()))
    }
  }
}

fn policy<D: SqlDialect>() -> anydb_exec::EvalPolicy {
  let ctx = ExecContext::<D, NoopSysViewProvider>::new_in(TimeoutBudget::empty());
  ctx.policy()
}

#[test]
fn dialect_policy_is_built_from_compile_time_constants() {
  assert_eq!(policy::<PgDialect>(), dialect_policy::<PgDialect>());
  assert!(policy::<OracleDialect>().empty_str_is_null);
  assert!(!policy::<OracleDialect>().concat_null_propagates);
  assert!(policy::<MariaDbDialect>().div_by_zero_null);
  assert!(policy::<MariaDbDialect>().overflow_saturate);
  assert!(!policy::<PgDialect>().div_by_zero_null);
}

#[test]
fn dialect_null_placement_defaults_match_each_engine() {
  assert_eq!(
    default_null_order::<PgDialect>(SortDir::Asc),
    NullOrder::Last
  );
  assert_eq!(
    default_null_order::<MariaDbDialect>(SortDir::Asc),
    NullOrder::First
  );
  assert_eq!(
    default_null_order::<OracleDialect>(SortDir::Desc),
    NullOrder::First
  );
}

#[test]
fn resolved_sort_key_uses_dialect_defaults() {
  let key = SortKeySpec {
    col: 0,
    dir: SortDir::Asc,
    null_order: NullOrder::Default,
  }
  .resolved::<MariaDbDialect>();
  assert_eq!(key.null_order, NullOrder::First);
  let null_row = [OwnedDatum::Null];
  let value_row = [OwnedDatum::Int8(1)];
  assert_eq!(cmp_row(&null_row, &value_row, &[key]), Ordering::Less);
}

#[test]
fn mock_provider_serves_host_services() {
  let host = SysEvalHost::new(MockProvider);
  let value = host.eval_builtin("current_database", &[]).expect("builtin");
  assert_eq!(value, OwnedDatum::Text("mockdb".into()));
  assert_eq!(host.regclass_oid("mock_rel").expect("regclass"), 7);
  assert_eq!(host.setting("search_path"), Some(String::from("mock")));
  assert!(!NoopSysViewProvider::is_billing_view(42));
}

#[test]
fn mock_provider_materializes_and_validates_billing_views() {
  assert!(MockProvider::is_system_relation("pg_catalog", "pg_class"));
  let rows = MockProvider.scan_row_li(42, None).expect("billing rows");
  assert_eq!(rows, vec![vec![OwnedDatum::Text("billing".into())]]);

  let exec = SysScanExec::billing::<MockProvider>(42, rows, Vec::new()).expect("billing scan");
  assert!(matches!(
    SysScanExec::billing::<MockProvider>(7, Vec::new(), Vec::new()),
    Err(Error::Unsupported(_))
  ));
  drop(exec);
  assert!(matches!(
    MockProvider.scan_row_li(7, None),
    Err(Error::UnknownRelation(_))
  ));
}

#[test]
fn ddl_policy_maps_to_the_protocol_neutral_store_hook() {
  assert_eq!(txn_ddl_policy::<PgDialect>(), TxnDdlPolicy::Transactional);
  assert_eq!(
    txn_ddl_policy::<OracleDialect>(),
    TxnDdlPolicy::ImplicitCommitBeforeAfter
  );
  assert!(txn_ddl_policy::<MariaDbDialect>().implicit_commit());
  assert!(!txn_ddl_policy::<PgDialect>().implicit_commit());
  assert_eq!(
    <PgDialect as SqlDialect>::ASC_DEFAULT_NULLS,
    NullsOrder::Last
  );
}
