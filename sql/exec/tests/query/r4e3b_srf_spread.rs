//! r4e3b: target-list set-returning calls spread into one row per element.

use std::{cell::RefCell, rc::Rc, vec::IntoIter};

use anydb_base::{OwnedDatum, SchemaId, SqlArray, SqlType, TimeoutBudget};
use anydb_exec::{
  DataRow, Error as ExecError, ExecContext, PhysExec, Result as ExecResult, SysEvalHost,
  SysViewHostSpi, compile,
};
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_plan::{ExprTy, PlanIr, PlanNode, PlanRef, ProjectItem};
use anydb_sql_dialect::{PgDialect, SysViewProviderSpi};
use hio::MockRuntime;

/// Canonical name the projection dispatches to the host.
const SRF_NAME: &str = "pg_catalog.acl_probe";

/// Array shape the mock routine returns.
#[derive(Debug, Clone, Copy)]
enum Shape {
  Empty,
  Rows,
  Null,
}

/// Provider returning one fixed array for [`SRF_NAME`].
struct SpreadHost {
  shape: Shape,
}

impl SysViewProviderSpi for SpreadHost {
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

impl SysViewHostSpi for SpreadHost {
  type ScanCursor = IntoIter<DataRow>;

  fn eval_builtin(&self, name: &str, _arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    if name != SRF_NAME {
      return Err(ExecError::Invalid("unexpected mock builtin"));
    }
    Ok(match self.shape {
      Shape::Empty => OwnedDatum::Array(SqlArray::empty(SqlType::Record)),
      Shape::Null => OwnedDatum::Null,
      Shape::Rows => {
        let item_li = vec![
          OwnedDatum::Bytea(vec![1, 2].into()),
          OwnedDatum::Bytea(vec![3, 4].into()),
          OwnedDatum::Bytea(vec![5, 6].into()),
        ];
        OwnedDatum::Array(
          SqlArray::from_owned_slice(SqlType::Bytea, &item_li)
            .map_err(|_| ExecError::Invalid("record payload array"))?,
        )
      }
    })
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

  fn encode_record(&self, _field_li: &[(SqlType, OwnedDatum)]) -> ExecResult<OwnedDatum> {
    Err(ExecError::Invalid("records are unsupported"))
  }

  fn render_record_text(&self, _payload: &[u8]) -> ExecResult<String> {
    Err(ExecError::Invalid("records are unsupported"))
  }

  fn setting(&self, _name: &str) -> Option<String> {
    None
  }

  fn open_scan(&self, _view_id: u32, _key_opt: Option<u32>) -> ExecResult<Self::ScanCursor> {
    Ok(Vec::new().into_iter())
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
    Ok(OwnedDatum::Text(ty.name().into()))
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

/// Builds `SELECT <set-returning call>` over a single input row.
fn srf_plan() -> (PlanIr, ExprId) {
  let mut plan = PlanIr::new();
  let arg_li = 0..0;
  let call = plan
    .push_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li,
      },
      ExprTy {
        sql_type: SqlType::RecordArray,
        nullable: true,
      },
    )
    .expect("call expression");
  plan.set_func_name(call, SRF_NAME).expect("function name");
  plan.mark_set_returning(call).expect("set-returning flag");
  let single = plan.push_node(PlanNode::SingleRow).expect("single row");
  let name_id = plan.push_name("d").expect("name");
  let start = plan.mark_project_item();
  plan
    .push_project_item(ProjectItem {
      expr: call,
      name_id,
    })
    .expect("project item");
  let item_li = plan.project_range_tail(start).expect("project range");
  let project = plan
    .push_node(PlanNode::Project {
      input: single,
      item_li,
    })
    .expect("project node");
  plan.root = project;
  (plan, call)
}

fn no_leaf(_plan: &PlanRef<'_>, _id: anydb_plan::PlanId) -> ExecResult<Option<Box<PhysExec>>> {
  Ok(None)
}

async fn run(shape: Shape) -> ExecResult<Vec<DataRow>> {
  let (plan, _) = srf_plan();
  let leaf = Rc::new(RefCell::new(no_leaf as fn(&PlanRef<'_>, _) -> _));
  let mut exec = compile::<PgDialect, SpreadHost, _>(&plan, leaf)?;
  let host = Rc::new(SysEvalHost::new(SpreadHost { shape }));
  let mut ctx =
    ExecContext::<PgDialect, SpreadHost>::new_in(TimeoutBudget::empty()).with_sys_host(host);
  let mut row_li = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    row_li.extend(chunk.row_iter());
  }
  Ok(row_li)
}

#[test]
fn set_returning_call_spreads_one_row_per_element() -> Result<(), ExecError> {
  let rt = MockRuntime::new().map_err(|_| ExecError::Invalid("runtime"))?;
  rt.block_on(async {
    let row_li = run(Shape::Rows).await?;
    assert_eq!(row_li.len(), 3);
    let first = row_li.first().and_then(|row| row.first()).cloned();
    assert!(matches!(first, Some(OwnedDatum::Bytea(value)) if value.as_slice() == [1, 2]));
    Ok(())
  })
}

#[test]
fn empty_and_null_arrays_spread_zero_rows() -> Result<(), ExecError> {
  let rt = MockRuntime::new().map_err(|_| ExecError::Invalid("runtime"))?;
  rt.block_on(async {
    assert!(run(Shape::Empty).await?.is_empty());
    assert!(run(Shape::Null).await?.is_empty());
    Ok(())
  })
}

#[test]
fn scalar_projection_keeps_one_row() -> Result<(), ExecError> {
  let rt = MockRuntime::new().map_err(|_| ExecError::Invalid("runtime"))?;
  rt.block_on(async {
    let mut plan = PlanIr::new();
    let value = plan
      .push_expr(
        ExprNode::Int8(9),
        ExprTy {
          sql_type: SqlType::Int8,
          nullable: false,
        },
      )
      .expect("value");
    let single = plan.push_node(PlanNode::SingleRow).expect("single row");
    let name_id = plan.push_name("v").expect("name");
    let start = plan.mark_project_item();
    plan
      .push_project_item(ProjectItem {
        expr: value,
        name_id,
      })
      .expect("project item");
    let item_li = plan.project_range_tail(start).expect("project range");
    let project = plan
      .push_node(PlanNode::Project {
        input: single,
        item_li,
      })
      .expect("project node");
    plan.root = project;
    let leaf = Rc::new(RefCell::new(no_leaf as fn(&PlanRef<'_>, _) -> _));
    let mut exec = compile::<PgDialect, SpreadHost, _>(&plan, leaf)?;
    let host = Rc::new(SysEvalHost::new(SpreadHost {
      shape: Shape::Empty,
    }));
    let mut ctx =
      ExecContext::<PgDialect, SpreadHost>::new_in(TimeoutBudget::empty()).with_sys_host(host);
    let mut row_cnt = 0;
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      row_cnt += chunk.row_len();
    }
    assert_eq!(row_cnt, 1);
    Ok(())
  })
}
