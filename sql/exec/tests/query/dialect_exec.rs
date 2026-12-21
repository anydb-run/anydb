//! Dialect-generic execution policy and static system-view provider dispatch.

use std::{cmp::Ordering, error::Error as StdError, rc::Rc, vec::IntoIter};

use anydb_base::{OwnedDatum, SchemaId, SqlType, TimeoutBudget};
use anydb_exec::{
  DataRow, Error, EvalEnv, ExecContext, LimitExec, PhysExec, Result as ExecResult, ScanExec,
  SlotValue, SortKeySpec, SysEvalHost, SysScanExec, SysViewHostSpi, cmp_row, default_null_order,
  dialect_policy, eval_expr_env, txn_ddl_policy,
};
use anydb_expr::{ExprNode, FuncId};
use anydb_plan::{ExprTy, PlanIr};
use anydb_sql_dialect::{
  DefaultNullOrder, MariaDbDialect, NoSysView, OracleDialect, PgDialect, SqlDialect,
  SysViewProviderSpi,
};
use anydb_sql_ir::{NullOrder, SortDir};
use anydb_store::TxnDdlPolicy;
use hio::MockRuntime;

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

  fn is_org_scope_view(view_id: u32) -> bool {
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
  type ScanCursor = IntoIter<DataRow>;

  fn encode_record(&self, _field_li: &[(SqlType, OwnedDatum)]) -> ExecResult<OwnedDatum> {
    Err(Error::Invalid("composite rows are unsupported"))
  }

  fn render_record_text(&self, _payload: &[u8]) -> ExecResult<String> {
    Err(Error::Invalid("composite rows are unsupported"))
  }

  fn eval_builtin(&self, name: &str, _arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    match name {
      "current_database" => Ok(OwnedDatum::Text("mockdb".into())),
      _ => Err(Error::Invalid("unsupported mock builtin")),
    }
  }

  fn resolve_relation_id(&self, text: &str) -> ExecResult<u32> {
    (text == "mock_rel")
      .then_some(7)
      .ok_or_else(|| Error::UnknownRelation(text.into()))
  }

  fn setting(&self, name: &str) -> Option<String> {
    (name == "search_path").then(|| String::from("mock"))
  }

  fn open_scan(&self, oid: u32, _key_opt: Option<u32>) -> ExecResult<Self::ScanCursor> {
    if Self::is_billing_view(oid) {
      Ok(vec![vec![OwnedDatum::Text("billing".into())]].into_iter())
    } else {
      Err(Error::UnknownRelation(oid.to_string().into_boxed_str()))
    }
  }

  fn exec_spi(
    &self,
    _sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> anydb_exec::PluginResult<anydb_exec::PluginSqlResult> {
    Err(anydb_exec::plugin_feature_not_supported(
      "mock provider has no SPI sink",
    ))
  }

  fn sync_plugin_guc(&self, _name: &str, _value: &str) {}

  fn eval_typeof(&self, value: &OwnedDatum, fallback_ty: SqlType) -> ExecResult<OwnedDatum> {
    let ty = value.sql_type().unwrap_or(fallback_ty);
    Ok(OwnedDatum::Text(format!("mock_type({})", ty.name()).into()))
  }

  fn resolve_namespace_id(&self, _text: &str) -> ExecResult<u32> {
    Err(Error::Invalid("regnamespace resolution is unavailable"))
  }

  fn resolve_reg_id(&self, _target: SqlType, _text: &str) -> ExecResult<u32> {
    Err(Error::Invalid("reg* name resolution is unavailable"))
  }

  fn render_reg_name(&self, _target: SqlType, _oid: u32) -> ExecResult<String> {
    Err(Error::Invalid("reg* name rendering is unavailable"))
  }

  async fn wait_advisory(&self) -> ExecResult<()> {
    Ok(())
  }

  async fn refill_sequence(&self) -> ExecResult<()> {
    Err(Error::SequenceRefill)
  }

  fn begin_eval(&self) {}

  fn reset_eval_cursor(&self) {}

  fn finish_eval(&self) {}
}

fn policy<D: SqlDialect>() -> anydb_expr::EvalPolicy {
  let ctx = ExecContext::<D, NoSysView>::new_in(TimeoutBudget::empty());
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
  assert!(!NoSysView::is_billing_view(42));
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
  assert_eq!(
    MockProvider
      .open_scan(42, None)
      .expect("billing rows")
      .collect::<Vec<_>>(),
    vec![vec![OwnedDatum::Text("billing".into())]]
  );

  let exec = SysScanExec::billing::<MockProvider>(42, Vec::new()).expect("billing scan");
  assert!(matches!(
    SysScanExec::billing::<MockProvider>(7, Vec::new()),
    Err(Error::Unsupported(_))
  ));
  drop(exec);
  assert!(matches!(
    MockProvider.open_scan(7, None),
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

/// Provider backing the live virtual-scan cursor test.
struct TrackingProvider;

impl SysViewProviderSpi for TrackingProvider {
  fn is_system_schema(_schema: &str) -> bool {
    false
  }

  fn implicit_system_schema() -> Option<&'static str> {
    None
  }

  fn system_schema_id() -> SchemaId {
    SchemaId::new(0)
  }

  fn system_schema_name() -> &'static str {
    ""
  }

  fn is_system_relation(_schema: &str, _name: &str) -> bool {
    false
  }

  fn is_billing_view(view_id: u32) -> bool {
    view_id == 42
  }

  fn is_org_scope_view(_view_id: u32) -> bool {
    false
  }

  fn is_readonly_system_id(_id: u32) -> bool {
    false
  }
}

impl SysViewHostSpi for TrackingProvider {
  type ScanCursor = IntoIter<DataRow>;

  fn encode_record(&self, _field_li: &[(SqlType, OwnedDatum)]) -> ExecResult<OwnedDatum> {
    Err(Error::Invalid("composite rows are unsupported"))
  }

  fn render_record_text(&self, _payload: &[u8]) -> ExecResult<String> {
    Err(Error::Invalid("composite rows are unsupported"))
  }

  fn eval_builtin(&self, _name: &str, _arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    Err(Error::Invalid("unsupported"))
  }

  fn resolve_relation_id(&self, text: &str) -> ExecResult<u32> {
    Err(Error::UnknownRelation(text.into()))
  }

  fn setting(&self, _name: &str) -> Option<String> {
    None
  }

  fn open_scan(&self, _view_id: u32, _key_opt: Option<u32>) -> ExecResult<Self::ScanCursor> {
    Ok((0..4).map(|value| vec![OwnedDatum::Int8(value)]).collect::<Vec<_>>().into_iter())
  }

  fn exec_spi(
    &self,
    _sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> anydb_exec::PluginResult<anydb_exec::PluginSqlResult> {
    Err(anydb_exec::plugin_feature_not_supported(
      "tracking provider has no SPI sink",
    ))
  }

  fn sync_plugin_guc(&self, _name: &str, _value: &str) {}

  fn eval_typeof(&self, _value: &OwnedDatum, fallback_ty: SqlType) -> ExecResult<OwnedDatum> {
    Ok(OwnedDatum::Text(fallback_ty.name().into()))
  }

  fn resolve_namespace_id(&self, _text: &str) -> ExecResult<u32> {
    Err(Error::Invalid("regnamespace resolution is unavailable"))
  }

  fn resolve_reg_id(&self, _target: SqlType, _text: &str) -> ExecResult<u32> {
    Err(Error::Invalid("reg* name resolution is unavailable"))
  }

  fn render_reg_name(&self, _target: SqlType, _oid: u32) -> ExecResult<String> {
    Err(Error::Invalid("reg* name rendering is unavailable"))
  }

  async fn wait_advisory(&self) -> ExecResult<()> {
    Ok(())
  }

  async fn refill_sequence(&self) -> ExecResult<()> {
    Err(Error::SequenceRefill)
  }

  fn begin_eval(&self) {}

  fn reset_eval_cursor(&self) {}

  fn finish_eval(&self) {}
}

#[test]
fn limit_drop_closes_the_unfinished_virtual_scan() -> Result<(), Box<dyn StdError>> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let host = Rc::new(SysEvalHost::new(TrackingProvider));
    let scan = SysScanExec::new(42, vec![SqlType::Int8])?;
    let mut exec = PhysExec::Limit(LimitExec::new(
      Box::new(PhysExec::Scan(Box::new(ScanExec::Virtual(scan)))),
      vec![SqlType::Int8],
      1,
      0,
    ));
    let mut ctx = ExecContext::<PgDialect, TrackingProvider>::new_in(TimeoutBudget::empty())
      .with_sys_host(Rc::clone(&host));
    let chunk = exec.next_chunk(&mut ctx).await?.expect("one row");
    assert_eq!(chunk.row_len(), 1);
    assert_eq!(host.open_scan_cnt(), 1);
    drop(exec);
    assert_eq!(
      host.open_scan_cnt(),
      0,
      "dropping the limit must close the scan"
    );
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}
