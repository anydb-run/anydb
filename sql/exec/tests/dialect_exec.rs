//! Dialect-generic execution policy and static system-view provider dispatch.

use std::cmp::Ordering;

use anydb_base::{OwnedDatum, SchemaId, SqlType, TimeoutBudget};
use anydb_exec::{
  DataRow, Error, EvalEnv, ExecContext, NoSysViewProvider, Result as ExecResult, SlotValue,
  SortKeySpec, SysEvalHost, SysScanExec, SysViewHostSpi, cmp_row, default_null_order,
  dialect_policy, eval_expr_env, txn_ddl_policy,
};
use anydb_expr::{ExprNode, FuncId};
use anydb_plan::{ExprTy, PlanIr};
use anydb_sql_dialect::{
  DefaultNullOrder, MariaDbDialect, OracleDialect, PgDialect, SqlDialect, SysViewProviderSpi,
};
use anydb_sql_ir::{NullOrder, SortDir};
use anydb_store::TxnDdlPolicy;

/// Deterministic provider used to prove the executor never names PostgreSQL.
struct MockProvider;

impl SysViewProviderSpi for MockProvider {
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
    view_id == 42
  }

  fn is_tenant_scope_view(view_id: u32) -> bool {
    view_id == 42
  }

  fn is_readonly_system_id(id: u32) -> bool {
    id < 16_384
  }

  fn is_typeof_fn(name: &str) -> bool {
    name.eq_ignore_ascii_case("pg_typeof")
  }
}

impl SysViewHostSpi for MockProvider {
  fn eval_builtin(&self, name: &str, _arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    match name {
      "current_database" => Ok(OwnedDatum::Text("mockdb".into())),
      _ => Err(Error::Invalid("unsupported mock builtin")),
    }
  }

  fn resolve_relation_id(&self, text: &str) -> ExecResult<u32> {
    (text == "mock_rel")
      .then_some(7)
      .ok_or_else(|| Error::UnknownRelation(text.to_owned()))
  }

  fn setting(&self, name: &str) -> Option<String> {
    (name == "search_path").then(|| String::from("mock"))
  }

  fn scan_row_li(&self, oid: u32) -> ExecResult<Vec<DataRow>> {
    if Self::is_billing_view(oid) {
      Ok(vec![vec![OwnedDatum::Text("billing".into())]])
    } else {
      Err(Error::UnknownRelation(oid.to_string()))
    }
  }

  fn eval_typeof(&self, value: &OwnedDatum, fallback_ty: SqlType) -> ExecResult<OwnedDatum> {
    let ty = value.sql_type().unwrap_or(fallback_ty);
    Ok(OwnedDatum::Text(format!("mock_type({})", ty.name()).into()))
  }
}

fn policy<D: SqlDialect>() -> anydb_expr::EvalPolicy {
  let ctx = ExecContext::<D, NoSysViewProvider>::new_in(TimeoutBudget::empty());
  ctx.policy()
}

#[test]
fn dialect_policy_is_built_from_compile_time_constants() {
  assert_eq!(policy::<PgDialect>(), dialect_policy::<PgDialect>());
  assert!(policy::<OracleDialect>().empty_str_is_null);
  assert!(!policy::<OracleDialect>().concat_null_propagates);
  assert!(policy::<MariaDbDialect>().div_by_zero_null);
  assert!(!policy::<MariaDbDialect>().overflow_saturate);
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
  assert_eq!(host.resolve_relation_id("mock_rel").expect("regclass"), 7);
  assert_eq!(host.setting("search_path"), Some(String::from("mock")));
  assert!(!NoSysViewProvider::is_billing_view(42));
}

fn eval_typeof_of(host: &SysEvalHost<MockProvider>, node: ExprNode, ty: SqlType) -> OwnedDatum {
  let mut plan = PlanIr::new();
  let arg_id = plan
    .push_expr(
      node,
      ExprTy {
        sql_type: ty,
        nullable: true,
      },
    )
    .expect("argument");
  let start = u32::try_from(plan.expr_arg_li.len()).expect("start");
  plan.expr_arg_li.push(arg_id);
  let end = u32::try_from(plan.expr_arg_li.len()).expect("end");
  let call_id = plan
    .push_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li: start..end,
      },
      ExprTy {
        sql_type: SqlType::Text,
        nullable: true,
      },
    )
    .expect("typeof call");
  plan.set_func_name(call_id, "pg_typeof").expect("func name");
  let plan_ref = plan.as_ref();
  eval_expr_env(
    &plan_ref,
    call_id,
    &[],
    &SlotValue::default(),
    EvalEnv::pg().with_host(host),
  )
  .expect("typeof value")
}

#[test]
fn system_typeof_delegates_formatting_to_the_host() {
  let host = SysEvalHost::new(MockProvider);
  // A typed NULL has no runtime type, so the declared type is the fallback.
  assert_eq!(
    eval_typeof_of(&host, ExprNode::Null, SqlType::Int4),
    OwnedDatum::Text("mock_type(int4)".into())
  );
  // A runtime value is formatted by the host as well, not by the executor.
  assert_eq!(
    eval_typeof_of(&host, ExprNode::Int8(7), SqlType::Int8),
    OwnedDatum::Text("mock_type(int8)".into())
  );
}

#[test]
fn mock_provider_materializes_and_validates_billing_views() {
  assert!(MockProvider::is_system_relation("pg_catalog", "pg_class"));
  let rows = MockProvider.scan_row_li(42).expect("billing rows");
  assert_eq!(rows, vec![vec![OwnedDatum::Text("billing".into())]]);

  let exec = SysScanExec::billing::<MockProvider>(42, rows, Vec::new()).expect("billing scan");
  assert!(matches!(
    SysScanExec::billing::<MockProvider>(7, Vec::new(), Vec::new()),
    Err(Error::Unsupported(_))
  ));
  drop(exec);
  assert!(matches!(
    MockProvider.scan_row_li(7),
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
    <PgDialect as SqlDialect>::ASC_DEFAULT_NULL,
    DefaultNullOrder::Last
  );
}
