//! r5a2b: `ExecPluginCallCtx::scope()` reads the active `(org, database, db_gen)` scope from `plugin_reg`.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  vec::IntoIter,
};

use anydb_base::{OwnedDatum, SchemaId, SqlType, TimeoutBudget};
use anydb_exec::{
  DataRow, Error as ExecError, ExecContext, PhysExec, Result as ExecResult, SysEvalHost,
  SysViewHostSpi, compile, eval_plugin_srf,
};
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{ExprTy, PlanIr, PlanNode, PlanRef, ProjectItem, ValuesNode};
use anydb_spi_plugin::{
  PluginCatalogView, PluginFuncDef, PluginManifest, PluginOpDef, PluginRegistryView, PluginScope,
  PluginTypeDef,
};
use anydb_spi_type::{DatabaseId, SqlType as SpiSqlType, TenantId};
use anydb_sql_dialect::{PgDialect, SysViewProviderSpi};
use hio::MockRuntime;

use crate::plugin_reg::TestPluginRegistry;

struct ScopeTestProvider;

impl SysViewProviderSpi for ScopeTestProvider {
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

  fn is_billing_view(_view_id: u32) -> bool {
    false
  }

  fn is_org_scope_view(_view_id: u32) -> bool {
    false
  }

  fn is_readonly_system_id(_id: u32) -> bool {
    false
  }
}

impl SysViewHostSpi for ScopeTestProvider {
  type ScanCursor = IntoIter<DataRow>;

  fn eval_builtin(&self, name: &str, _arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    Err(ExecError::Invalid(if name.is_empty() {
      "empty builtin"
    } else {
      "unexpected builtin"
    }))
  }

  fn resolve_relation_id(&self, _text: &str) -> ExecResult<u32> {
    Err(ExecError::Invalid("no relation"))
  }

  fn resolve_namespace_id(&self, _text: &str) -> ExecResult<u32> {
    Err(ExecError::Invalid("no namespace"))
  }

  fn resolve_reg_id(&self, _target: SqlType, _text: &str) -> ExecResult<u32> {
    Err(ExecError::Invalid("no reg"))
  }

  fn render_reg_name(&self, _target: SqlType, _oid: u32) -> ExecResult<String> {
    Err(ExecError::Invalid("no reg"))
  }

  fn encode_record(&self, _field_li: &[(SqlType, OwnedDatum)]) -> ExecResult<OwnedDatum> {
    Err(ExecError::Invalid("no record"))
  }

  fn render_record_text(&self, _payload: &[u8]) -> ExecResult<String> {
    Err(ExecError::Invalid("no record"))
  }

  fn setting(&self, _name: &str) -> Option<String> {
    None
  }

  fn open_scan(&self, _view_id: u32, _key_opt: Option<u32>) -> ExecResult<Self::ScanCursor> {
    Ok(Vec::new().into_iter())
  }

  fn sync_plugin_guc(&self, _name: &str, _value: &str) {}

  fn eval_typeof(&self, value: &OwnedDatum, fallback_ty: SqlType) -> ExecResult<OwnedDatum> {
    let ty = value.sql_type().unwrap_or(fallback_ty);
    Ok(OwnedDatum::Text(ty.name().into()))
  }

  fn eval_plugin_scalar(
    &self,
    name: &str,
    _arg_li: &[OwnedDatum],
    _func_def: &PluginFuncDef,
    scope: PluginScope,
  ) -> ExecResult<OwnedDatum> {
    if name == "echo_scope" {
      Ok(OwnedDatum::Text(
        format!(
          "{}/{}/{}",
          scope.tenant_id.get(),
          scope.db_id.get(),
          scope.db_gen
        )
        .into(),
      ))
    } else if name == "if80_add_mul" {
      let a = match _arg_li.first() {
        Some(OwnedDatum::Int8(v)) => *v,
        _ => 0,
      };
      let b = match _arg_li.get(1) {
        Some(OwnedDatum::Int8(v)) => *v,
        _ => 0,
      };
      Ok(OwnedDatum::Int8((a + b) * 3))
    } else {
      Err(ExecError::Invalid("unexpected plugin scalar call"))
    }
  }

  fn eval_plugin_set(
    &self,
    name: &str,
    _arg_li: &[OwnedDatum],
    _func_def: &PluginFuncDef,
    scope: PluginScope,
  ) -> ExecResult<Vec<Vec<OwnedDatum>>> {
    if name == "echo_scope_srf" {
      Ok(vec![vec![OwnedDatum::Text(
        format!(
          "{}/{}/{}",
          scope.tenant_id.get(),
          scope.db_id.get(),
          scope.db_gen
        )
        .into(),
      )]])
    } else {
      Err(ExecError::Invalid("unexpected plugin set call"))
    }
  }

  async fn wait_advisory(&self) -> ExecResult<()> {
    Ok(())
  }

  async fn refill_sequence(&self) -> ExecResult<()> {
    Err(ExecError::SequenceRefill)
  }

  fn begin_eval(&self) {}

  fn reset_eval_cursor(&self) {}

  fn finish_eval(&self) {}
}

fn scoped_reg(scope: PluginScope) -> Rc<RefCell<TestPluginRegistry>> {
  Rc::new(RefCell::new(TestPluginRegistry::new(
    vec![
      PluginFuncDef::static_scalar("echo_scope", &[], SpiSqlType::Text),
      PluginFuncDef::static_set("echo_scope_srf", &[], SpiSqlType::Text, &[]),
    ],
    scope,
  )))
}

fn no_leaf(
  _plan: &PlanRef<'_>,
  _id: anydb_plan::PlanId,
) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
  Ok(None)
}

fn build_scalar_plan(name: &str) -> PlanIr {
  let mut plan = PlanIr::new();
  let call: ExprId = plan
    .push_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li: 0..0,
      },
      ExprTy {
        sql_type: SqlType::Text,
        nullable: false,
      },
    )
    .expect("push func");
  plan.set_func_name(call, name).expect("set func name");
  let single = plan.push_node(PlanNode::SingleRow).expect("single row");
  let start = plan.mark_project_item();
  let name_id = plan.push_name("c0").expect("push name");
  plan
    .push_project_item(ProjectItem {
      expr: call,
      name_id,
    })
    .expect("push item");
  let item_li = plan.project_range_tail(start).expect("range");
  let project = plan
    .push_node(PlanNode::Project {
      input: single,
      item_li,
    })
    .expect("project");
  plan.root = project;
  plan
}

#[test]
fn exec_plugin_call_ctx_reads_active_scope_with_gen() -> ExecResult<()> {
  let rt = MockRuntime::new().map_err(|_| ExecError::Invalid("runtime"))?;
  rt.block_on(async {
    let scope_a = PluginScope::with_gen(TenantId::new(11).expect("tenant"), DatabaseId::new(22), 7);
    let scope_b = PluginScope::with_gen(TenantId::new(11).expect("tenant"), DatabaseId::new(22), 9);

    let host_a = Rc::new(SysEvalHost::new(ScopeTestProvider).with_plugin_reg(scoped_reg(scope_a)));
    let host_b = Rc::new(SysEvalHost::new(ScopeTestProvider).with_plugin_reg(scoped_reg(scope_b)));

    let plan = build_scalar_plan("echo_scope");
    let leaf = Rc::new(RefCell::new(no_leaf as fn(&PlanRef<'_>, _) -> _));

    let mut exec_a =
      compile::<PgDialect, ScopeTestProvider, ScopedMemKvStore, _>(&plan, Rc::clone(&leaf))?;
    let mut ctx_a =
      ExecContext::<PgDialect, ScopeTestProvider, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_sys_host(Rc::clone(&host_a));
    let chunk_a = exec_a
      .next_chunk(&mut ctx_a)
      .await?
      .ok_or(ExecError::Invalid("missing row a"))?;
    let row_a: Vec<DataRow> = chunk_a.row_iter().collect();
    assert_eq!(row_a, vec![vec![OwnedDatum::Text("11/22/7".into())]]);

    let mut exec_b = compile::<PgDialect, ScopeTestProvider, ScopedMemKvStore, _>(&plan, leaf)?;
    let mut ctx_b =
      ExecContext::<PgDialect, ScopeTestProvider, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_sys_host(Rc::clone(&host_b));
    let chunk_b = exec_b
      .next_chunk(&mut ctx_b)
      .await?
      .ok_or(ExecError::Invalid("missing row b"))?;
    let row_b: Vec<DataRow> = chunk_b.row_iter().collect();
    assert_eq!(row_b, vec![vec![OwnedDatum::Text("11/22/9".into())]]);

    let (_, srf_row_li) = eval_plugin_srf(host_b.as_ref(), "echo_scope_srf", &[])?;
    assert_eq!(srf_row_li, vec![vec![OwnedDatum::Text("11/22/9".into())]]);
    Ok(())
  })
}

#[test]
fn if80_ten_thousand_row_scalar_exec_zero_repeated_lookup() -> ExecResult<()> {
  struct CountingPluginRegistry {
    inner: TestPluginRegistry,
    resolve_cnt: Cell<usize>,
  }

  impl PluginCatalogView for CountingPluginRegistry {
    fn manifest(&self, name: &str) -> Option<PluginManifest> {
      self.inner.manifest(name)
    }

    fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<PluginFuncDef> {
      self.resolve_cnt.set(self.resolve_cnt.get() + 1);
      self.inner.resolve_func(name, arg_cnt)
    }

    fn func_returns_set(&self, name: &str, arg_cnt: usize) -> bool {
      self.inner.func_returns_set(name, arg_cnt)
    }

    fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SpiSqlType]) -> Option<PluginFuncDef> {
      self.inner.resolve_func_typed(name, arg_ty_li)
    }

    fn resolve_op(
      &self,
      symbol: &str,
      left_ty: Option<SpiSqlType>,
      right_ty: SpiSqlType,
    ) -> Option<PluginOpDef> {
      self.inner.resolve_op(symbol, left_ty, right_ty)
    }

    fn resolve_type(&self, name: &str) -> Option<PluginTypeDef> {
      self.inner.resolve_type(name)
    }

    fn get_guc(&self, name: &str) -> Option<Box<str>> {
      self.inner.get_guc(name)
    }
  }

  impl PluginRegistryView for CountingPluginRegistry {
    fn set_guc(&mut self, name: &str, value: &str) {
      self.inner.set_guc(name, value);
    }

    fn active_scope(&self) -> PluginScope {
      self.inner.active_scope()
    }
  }

  let rt = MockRuntime::new().map_err(|_| ExecError::Invalid("runtime"))?;
  rt.block_on(async {
    let scope = PluginScope::with_gen(TenantId::new(11).expect("tenant"), DatabaseId::new(22), 7);
    let reg = Rc::new(RefCell::new(CountingPluginRegistry {
      inner: TestPluginRegistry::new(
        vec![PluginFuncDef::static_scalar(
          "if80_add_mul",
          &[SpiSqlType::Int8, SpiSqlType::Int8],
          SpiSqlType::Int8,
        )],
        scope,
      ),
      resolve_cnt: Cell::new(0),
    }));
    let host = Rc::new(SysEvalHost::new(ScopeTestProvider).with_plugin_reg(Rc::clone(&reg)));

    let mut plan = PlanIr::new();
    let val_start = plan.mark_expr_ref();
    for idx in 1_i64..=10_000 {
      let val_expr = plan
        .push_expr(
          ExprNode::Int8(idx),
          ExprTy {
            sql_type: SqlType::Int8,
            nullable: false,
          },
        )
        .expect("push val expr");
      plan.push_expr_ref(val_expr).expect("push val ref");
    }
    let item_li = plan.range_tail(val_start).expect("val range");
    let values = plan
      .push_node(PlanNode::Values(ValuesNode {
        item_li,
        col_len: 1,
      }))
      .expect("push values");
    let col_expr = plan
      .push_expr(
        ExprNode::Column(0),
        ExprTy {
          sql_type: SqlType::Int8,
          nullable: false,
        },
      )
      .expect("col expr");
    let const_expr = plan
      .push_expr(
        ExprNode::Int8(5),
        ExprTy {
          sql_type: SqlType::Int8,
          nullable: false,
        },
      )
      .expect("const expr");
    let arg_start = plan.mark_expr_arg();
    plan.push_expr_arg(col_expr).expect("arg 0");
    plan.push_expr_arg(const_expr).expect("arg 1");
    let arg_li = plan.expr_arg_range_tail(arg_start).expect("arg range");
    let call = plan
      .push_expr(
        ExprNode::FuncCall {
          id: FuncId::ExtFunc,
          arg_li,
        },
        ExprTy {
          sql_type: SqlType::Int8,
          nullable: false,
        },
      )
      .expect("func call");
    plan.set_func_name(call, "if80_add_mul").expect("func name");
    let proj_start = plan.mark_project_item();
    let c0 = plan.push_name("c0").expect("c0");
    plan
      .push_project_item(ProjectItem {
        expr: call,
        name_id: c0,
      })
      .expect("project item");
    let item_li = plan.project_range_tail(proj_start).expect("project range");
    plan.root = plan
      .push_node(PlanNode::Project {
        input: values,
        item_li,
      })
      .expect("project");

    let leaf = Rc::new(RefCell::new(no_leaf as fn(&PlanRef<'_>, _) -> _));
    let mut exec = compile::<PgDialect, ScopeTestProvider, ScopedMemKvStore, _>(&plan, leaf)?;
    let mut ctx =
      ExecContext::<PgDialect, ScopeTestProvider, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_sys_host(host);
    let mut got = Vec::with_capacity(10_000);
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      got.extend(chunk.row_iter());
    }
    assert_eq!(got.len(), 10_000);
    for (idx, row) in got.iter().enumerate() {
      let id = i64::try_from(idx + 1).expect("row id");
      assert_eq!(row, &[OwnedDatum::Int8((id + 5) * 3)]);
    }
    assert_eq!(reg.borrow().resolve_cnt.get(), 1);
    Ok(())
  })
}
