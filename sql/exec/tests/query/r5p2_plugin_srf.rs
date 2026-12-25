//! r5p2: plugin set-returning functions in projection vs scalar contexts.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  vec::IntoIter,
};

use anydb_base::{
  OwnedDatum, SQLSTATE_FEATURE_NOT_SUPPORTED, SchemaId, SqlDiag, SqlType, TimeoutBudget,
};
use anydb_exec::{
  DataRow, Error as ExecError, ExecContext, LimitExec, PhysExec, ProjectExec, Result as ExecResult,
  ScalarExpr, ScanExec, SysEvalHost, SysScanExec, SysViewHostSpi, compile,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{ExprTy, PlanIr, PlanNode, PlanRef, ProjectItem};
use anydb_spi_plugin::{PluginFuncDef, PluginOutCol, PluginScope};
use anydb_spi_type::SqlType as SpiSqlType;
use anydb_sql_dialect::{PgDialect, SysViewProviderSpi};
use hio::MockRuntime;

use crate::plugin_reg::TestPluginRegistry;

const SINGLE_SRF: &str = "mock_skeys";
const MULTI_SRF: &str = "mock_each";
const FAIL_SRF: &str = "mock_fail";
const ERR_SQLSTATE: &str = "22023";

struct MockPluginHost {
  encode_fail: bool,
  drop_count: Rc<Cell<usize>>,
}

impl MockPluginHost {
  fn new(drop_count: Rc<Cell<usize>>) -> Self {
    Self {
      encode_fail: false,
      drop_count,
    }
  }
}

impl SysViewProviderSpi for MockPluginHost {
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

impl SysViewHostSpi for MockPluginHost {
  type ScanCursor = IntoIter<DataRow>;

  fn eval_builtin(&self, name: &str, _arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    Err(ExecError::Invalid(if name.is_empty() {
      "empty builtin name"
    } else {
      "unexpected builtin call"
    }))
  }

  fn resolve_relation_id(&self, _text: &str) -> ExecResult<u32> {
    Err(ExecError::Invalid("no relations"))
  }

  fn resolve_namespace_id(&self, _text: &str) -> ExecResult<u32> {
    Err(ExecError::Invalid("no namespaces"))
  }

  fn resolve_reg_id(&self, _target: SqlType, _text: &str) -> ExecResult<u32> {
    Err(ExecError::Invalid("no reg* names"))
  }

  fn render_reg_name(&self, _target: SqlType, _oid: u32) -> ExecResult<String> {
    Err(ExecError::Invalid("no reg* names"))
  }

  fn encode_record(&self, field_li: &[(SqlType, OwnedDatum)]) -> ExecResult<OwnedDatum> {
    if self.encode_fail {
      return Err(ExecError::Invalid("mock encode_record failure"));
    }
    let mut out = Vec::new();
    for (ty, value) in field_li {
      out.push(u8::from(*ty == SqlType::Text));
      match value {
        OwnedDatum::Null => out.push(0),
        OwnedDatum::Text(text) => {
          out.push(1);
          out.extend_from_slice(text.as_bytes());
        }
        OwnedDatum::Int4(num) => {
          out.push(2);
          out.extend_from_slice(&num.to_le_bytes());
        }
        _ => out.push(3),
      }
      out.push(b'|');
    }
    Ok(OwnedDatum::Bytea(out.into()))
  }

  fn render_record_text(&self, _payload: &[u8]) -> ExecResult<String> {
    Err(ExecError::Invalid("render_record_text unused"))
  }

  fn setting(&self, _name: &str) -> Option<String> {
    None
  }

  fn open_scan(&self, view_id: u32, _key_opt: Option<u32>) -> ExecResult<Self::ScanCursor> {
    self.drop_count.set(self.drop_count.get().saturating_add(1));
    match view_id {
      1 => Ok(
        vec![
          vec![OwnedDatum::Text("row1".into())],
          vec![OwnedDatum::Text("row2".into())],
        ]
        .into_iter(),
      ),
      _ => Ok(Vec::new().into_iter()),
    }
  }

  fn sync_plugin_guc(&self, _name: &str, _value: &str) {}

  fn eval_typeof(&self, value: &OwnedDatum, fallback_ty: SqlType) -> ExecResult<OwnedDatum> {
    let ty = value.sql_type().unwrap_or(fallback_ty);
    Ok(OwnedDatum::Text(ty.name().into()))
  }

  fn eval_plugin_set(
    &self,
    name: &str,
    arg_li: &[OwnedDatum],
    _func_def: &PluginFuncDef,
    _scope: PluginScope,
  ) -> ExecResult<Vec<Vec<OwnedDatum>>> {
    match name {
      SINGLE_SRF => fn_mock_skeys(arg_li),
      MULTI_SRF => fn_mock_each(arg_li),
      FAIL_SRF => fn_mock_fail(arg_li),
      _ => Err(ExecError::Invalid("unexpected plugin SRF call")),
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

fn fn_mock_skeys(arg_li: &[OwnedDatum]) -> ExecResult<Vec<Vec<OwnedDatum>>> {
  let OwnedDatum::Text(raw) = &arg_li[0] else {
    return Ok(Vec::new());
  };
  if raw.is_empty() {
    return Ok(Vec::new());
  }
  Ok(
    raw
      .split(',')
      .map(|item| vec![OwnedDatum::Text(item)])
      .collect(),
  )
}

fn fn_mock_each(arg_li: &[OwnedDatum]) -> ExecResult<Vec<Vec<OwnedDatum>>> {
  let OwnedDatum::Text(raw) = &arg_li[0] else {
    return Ok(Vec::new());
  };
  if raw.is_empty() {
    return Ok(Vec::new());
  }
  Ok(
    raw
      .as_str()
      .split(',')
      .map(|item| {
        let (key, val) = item.split_once('=').unwrap_or((item, ""));
        let val_datum = if val == "NULL" {
          OwnedDatum::Null
        } else {
          OwnedDatum::Text(val.into())
        };
        vec![OwnedDatum::Text(key.into()), val_datum]
      })
      .collect(),
  )
}

fn fn_mock_fail(_arg_li: &[OwnedDatum]) -> ExecResult<Vec<Vec<OwnedDatum>>> {
  Err(ExecError::Diag(Box::new(SqlDiag::new(
    ERR_SQLSTATE,
    "mock plugin failure",
  ))))
}

fn build_registry() -> Rc<RefCell<TestPluginRegistry>> {
  const OUT_COLS: &[PluginOutCol] = &[
    PluginOutCol::static_def("key", SpiSqlType::Text),
    PluginOutCol::static_def("value", SpiSqlType::Text),
  ];
  Rc::new(RefCell::new(TestPluginRegistry::new(
    vec![
      PluginFuncDef::static_set("mock_skeys", &[SpiSqlType::Text], SpiSqlType::Text, &[]),
      PluginFuncDef::static_set(
        "mock_each",
        &[SpiSqlType::Text],
        SpiSqlType::Record,
        OUT_COLS,
      ),
      PluginFuncDef::static_set("mock_fail", &[SpiSqlType::Text], SpiSqlType::Text, &[]),
    ],
    PluginScope::default(),
  )))
}

fn push_text_arg(plan: &mut PlanIr, arg: Option<&'static str>) -> ExprId {
  match arg {
    Some(text) => plan
      .push_expr(
        ExprNode::Text(text),
        ExprTy {
          sql_type: SqlType::Text,
          nullable: false,
        },
      )
      .expect("text arg"),
    None => plan
      .push_expr(
        ExprNode::Null,
        ExprTy {
          sql_type: SqlType::Text,
          nullable: true,
        },
      )
      .expect("null arg"),
  }
}

fn push_plugin_call(
  plan: &mut PlanIr,
  name: &str,
  arg: Option<&'static str>,
  ret_ty: SqlType,
) -> ExprId {
  let arg_expr = push_text_arg(plan, arg);
  let start = u32::try_from(plan.expr_arg_li.len()).expect("start");
  plan.expr_arg_li.push(arg_expr);
  let end = u32::try_from(plan.expr_arg_li.len()).expect("end");
  let call = plan
    .push_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li: start..end,
      },
      ExprTy {
        sql_type: ret_ty,
        nullable: true,
      },
    )
    .expect("plugin call");
  plan.set_func_name(call, name).expect("func name");
  call
}

fn project_plan(item_expr_li: &[ExprId], mut plan: PlanIr) -> PlanIr {
  let single = plan.push_node(PlanNode::SingleRow).expect("single row");
  let start = plan.mark_project_item();
  for (idx, &expr) in item_expr_li.iter().enumerate() {
    let name_id = plan.push_name(&format!("c{idx}")).expect("name");
    plan
      .push_project_item(ProjectItem { expr, name_id })
      .expect("project item");
  }
  let item_li = plan.project_range_tail(start).expect("project range");
  let project = plan
    .push_node(PlanNode::Project {
      input: single,
      item_li,
    })
    .expect("project");
  plan.root = project;
  plan
}

fn no_leaf(
  _plan: &PlanRef<'_>,
  _id: anydb_plan::PlanId,
) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
  Ok(None)
}

async fn run_plan(plan: &PlanIr, host: MockPluginHost) -> ExecResult<Vec<DataRow>> {
  let leaf = Rc::new(RefCell::new(no_leaf as fn(&PlanRef<'_>, _) -> _));
  let mut exec = compile::<PgDialect, MockPluginHost, ScopedMemKvStore, _>(plan, leaf)?;
  let host = Rc::new(SysEvalHost::new(host).with_plugin_reg(build_registry()));
  let mut ctx =
    ExecContext::<PgDialect, MockPluginHost, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
      .with_sys_host(host);
  let mut row_li = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    row_li.extend(chunk.row_iter());
  }
  Ok(row_li)
}

#[test]
fn plugin_srf_single_and_multi_column_projection() -> ExecResult<()> {
  let rt = MockRuntime::new().map_err(|_| ExecError::Invalid("runtime"))?;
  rt.block_on(async {
    // Single-column SRF in projection
    let mut plan = PlanIr::new();
    let call = push_plugin_call(&mut plan, SINGLE_SRF, Some("a,b"), SqlType::Text);
    plan.mark_set_returning(call).expect("mark");
    let plan = project_plan(&[call], plan);
    let row_li = run_plan(&plan, MockPluginHost::new(Rc::new(Cell::new(0)))).await?;
    assert_eq!(
      row_li,
      vec![
        vec![OwnedDatum::Text("a".into())],
        vec![OwnedDatum::Text("b".into())],
      ]
    );

    // Multi-column SRF in projection encodes each row as Record
    let mut plan = PlanIr::new();
    let call = push_plugin_call(&mut plan, MULTI_SRF, Some("k1=v1,k2=NULL"), SqlType::Record);
    plan.mark_set_returning(call).expect("mark");
    let plan = project_plan(&[call], plan);
    let row_li = run_plan(&plan, MockPluginHost::new(Rc::new(Cell::new(0)))).await?;
    assert_eq!(row_li.len(), 2);
    assert!(
      matches!(&row_li[0][0], OwnedDatum::Bytea(b) if b.starts_with(b"\x01\x01k1|\x01\x01v1|"))
    );
    assert!(
      matches!(&row_li[1][0], OwnedDatum::Bytea(b) if b.starts_with(b"\x01\x01k2|\x01\x00|"))
    );
    Ok(())
  })
}

#[test]
fn plugin_srf_empty_null_and_unequal_alignment() -> ExecResult<()> {
  let rt = MockRuntime::new().map_err(|_| ExecError::Invalid("runtime"))?;
  rt.block_on(async {
    // Empty input
    let mut plan = PlanIr::new();
    let call = push_plugin_call(&mut plan, SINGLE_SRF, Some(""), SqlType::Text);
    plan.mark_set_returning(call).expect("mark");
    let plan = project_plan(&[call], plan);
    assert!(
      run_plan(&plan, MockPluginHost::new(Rc::new(Cell::new(0))))
        .await?
        .is_empty()
    );

    // NULL input
    let mut plan = PlanIr::new();
    let call = push_plugin_call(&mut plan, SINGLE_SRF, None, SqlType::Text);
    plan.mark_set_returning(call).expect("mark");
    let plan = project_plan(&[call], plan);
    assert!(
      run_plan(&plan, MockPluginHost::new(Rc::new(Cell::new(0))))
        .await?
        .is_empty()
    );

    // Multiple SRFs with unequal lengths pad shorter column with NULL
    let mut plan = PlanIr::new();
    let c1 = push_plugin_call(&mut plan, SINGLE_SRF, Some("a,b,c"), SqlType::Text);
    plan.mark_set_returning(c1).expect("mark c1");
    let c2 = push_plugin_call(&mut plan, MULTI_SRF, Some("x=1"), SqlType::Record);
    plan.mark_set_returning(c2).expect("mark c2");
    let plan = project_plan(&[c1, c2], plan);
    let row_li = run_plan(&plan, MockPluginHost::new(Rc::new(Cell::new(0)))).await?;
    assert_eq!(row_li.len(), 3);
    assert_eq!(row_li[0][0], OwnedDatum::Text("a".into()));
    assert!(matches!(row_li[0][1], OwnedDatum::Bytea(_)));
    assert_eq!(row_li[1][0], OwnedDatum::Text("b".into()));
    assert_eq!(row_li[1][1], OwnedDatum::Null);
    assert_eq!(row_li[2][0], OwnedDatum::Text("c".into()));
    assert_eq!(row_li[2][1], OwnedDatum::Null);
    Ok(())
  })
}

#[test]
fn plugin_srf_limit_early_close_and_error_propagation() -> ExecResult<()> {
  let rt = MockRuntime::new().map_err(|_| ExecError::Invalid("runtime"))?;
  rt.block_on(async {
    // Host plugin error propagates
    let mut plan = PlanIr::new();
    let call = push_plugin_call(&mut plan, FAIL_SRF, Some("x"), SqlType::Text);
    plan.mark_set_returning(call).expect("mark");
    let plan = project_plan(&[call], plan);
    let err = run_plan(&plan, MockPluginHost::new(Rc::new(Cell::new(0))))
      .await
      .expect_err("plugin error must propagate");
    assert!(matches!(err, ExecError::Diag(ref d) if d.sqlstate == ERR_SQLSTATE));

    // encode_record error propagates for multi-column SRF
    let mut plan = PlanIr::new();
    let call = push_plugin_call(&mut plan, MULTI_SRF, Some("k=v"), SqlType::Record);
    plan.mark_set_returning(call).expect("mark");
    let plan = project_plan(&[call], plan);
    let mut host = MockPluginHost::new(Rc::new(Cell::new(0)));
    host.encode_fail = true;
    let err = run_plan(&plan, host)
      .await
      .expect_err("encode_record error must propagate");
    assert!(matches!(
      err,
      ExecError::Invalid("mock encode_record failure")
    ));

    // LIMIT stops pulling after the requested row count
    let mut plan = PlanIr::new();
    let call = push_plugin_call(&mut plan, SINGLE_SRF, Some("a,b,c"), SqlType::Text);
    plan.mark_set_returning(call).expect("mark");
    let single = plan.push_node(PlanNode::SingleRow).expect("single");
    let name_id = plan.push_name("k").expect("name");
    let start = plan.mark_project_item();
    plan
      .push_project_item(ProjectItem {
        expr: call,
        name_id,
      })
      .expect("item");
    let item_li = plan.project_range_tail(start).expect("range");
    let proj = plan
      .push_node(PlanNode::Project {
        input: single,
        item_li,
      })
      .expect("proj");
    let lim_lit = plan
      .push_expr(
        ExprNode::Int8(1),
        ExprTy {
          sql_type: SqlType::Int8,
          nullable: false,
        },
      )
      .expect("limit");
    let lim = plan
      .push_node(PlanNode::Limit {
        input: proj,
        limit: Some(lim_lit),
        offset: None,
        ties: None,
      })
      .expect("limit node");
    plan.root = lim;
    let row_li = run_plan(&plan, MockPluginHost::new(Rc::new(Cell::new(0)))).await?;
    assert_eq!(row_li, vec![vec![OwnedDatum::Text("a".into())]]);

    // LimitExec over ProjectExec stops before exhausting multiple input chunks and closes scan on drop
    let scan = SysScanExec::new(1, vec![SqlType::Text])?;
    let mut sub_plan = PlanIr::new();
    let col = sub_plan
      .push_expr(
        ExprNode::Column(0),
        ExprTy {
          sql_type: SqlType::Text,
          nullable: false,
        },
      )
      .expect("col");
    let start = u32::try_from(sub_plan.expr_arg_li.len()).expect("start");
    sub_plan.expr_arg_li.push(col);
    let end = u32::try_from(sub_plan.expr_arg_li.len()).expect("end");
    let call = sub_plan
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
      .expect("call");
    sub_plan.set_func_name(call, SINGLE_SRF).expect("name");
    sub_plan.mark_set_returning(call).expect("srf");
    let scalar_unnest = ScalarExpr::Unnest(Box::new(ScalarExpr::Bound(Box::new(
      anydb_exec::BoundScalar {
        plan: Rc::new(sub_plan),
        expr: call,
        slot: Rc::new(Default::default()),
      },
    ))));
    let proj_exec = PhysExec::Project(ProjectExec::new(
      Box::new(PhysExec::Scan(Box::new(ScanExec::Virtual(scan)))),
      vec![scalar_unnest],
      vec![SqlType::Text],
    ));
    let mut lim_exec = PhysExec::Limit(LimitExec::new(
      Box::new(proj_exec),
      vec![SqlType::Text],
      1,
      0,
    ));
    let host = Rc::new(
      SysEvalHost::new(MockPluginHost::new(Rc::new(Cell::new(0))))
        .with_plugin_reg(build_registry()),
    );
    let mut ctx =
      ExecContext::<PgDialect, MockPluginHost, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_sys_host(Rc::clone(&host));
    let chunk = lim_exec.next_chunk(&mut ctx).await?.expect("one chunk");
    assert_eq!(chunk.row_len(), 1);
    assert_eq!(host.open_scan_cnt(), 1);
    drop(lim_exec);
    assert_eq!(host.open_scan_cnt(), 0);
    Ok(())
  })
}

#[test]
fn plugin_srf_in_filter_keeps_scalar_0a000() -> ExecResult<()> {
  let rt = MockRuntime::new().map_err(|_| ExecError::Invalid("runtime"))?;
  rt.block_on(async {
    let mut plan = PlanIr::new();
    let call = push_plugin_call(&mut plan, SINGLE_SRF, Some("a,b"), SqlType::Text);
    // Filter context does NOT wrap call in ScalarExpr::Unnest, so it hits eval_scalar -> 0A000
    let lit = push_text_arg(&mut plan, Some("a"));
    let pred = plan
      .push_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: call,
          right: lit,
        },
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: true,
        },
      )
      .expect("eq");
    let single = plan.push_node(PlanNode::SingleRow).expect("single");
    let filter = plan
      .push_node(PlanNode::Filter {
        input: single,
        pred,
      })
      .expect("filter");
    plan.root = filter;
    let err = run_plan(&plan, MockPluginHost::new(Rc::new(Cell::new(0))))
      .await
      .expect_err("filter plugin SRF must fail with 0A000");
    assert!(matches!(
      err,
      ExecError::Diag(ref d) if d.sqlstate == SQLSTATE_FEATURE_NOT_SUPPORTED
    ));
    Ok(())
  })
}
