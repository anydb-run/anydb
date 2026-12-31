//! Execution parity for Limit/Top-N pushdown across `UNION ALL` and projects.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{DataRow, ExecContext, PhysExec, Result as ExecResult, compile};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  ExprTy, PlanId, PlanIr, PlanNode, PlanRef, ProjectItem,
  ir::{SortKey, ValuesNode},
  opt::OptimizerPipeline,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SetOpKind, SortDir};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type BuiltPlan = (PlanIr, PlanId);

const INT8_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: false,
};

fn int_expr(plan: &mut PlanIr, value: i64) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::Int8(value), INT8_TY)?)
}

fn values(plan: &mut PlanIr, rows: &[i64]) -> Result<PlanId, Box<dyn error::Error>> {
  let start = plan.mark_expr_ref();
  for &value in rows {
    let expr = int_expr(plan, value)?;
    plan.push_expr_ref(expr)?;
  }
  let item_li = plan.range_tail(start)?;
  Ok(plan.push_node(PlanNode::Values(ValuesNode {
    item_li,
    col_len: 1,
  }))?)
}

fn project(
  plan: &mut PlanIr,
  input: PlanId,
  exprs: &[ExprId],
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = plan.mark_project_item();
  for &expr in exprs {
    plan.push_project_item(ProjectItem { expr, name_id: 0 })?;
  }
  let item_li = plan.project_range_tail(start)?;
  Ok(plan.push_node(PlanNode::Project { input, item_li })?)
}

fn build_plan(blocked_project: bool) -> Result<BuiltPlan, Box<dyn error::Error>> {
  let mut plan = PlanIr::new();
  let left = values(&mut plan, &[1, 3, 5, 7])?;
  let right = values(&mut plan, &[2, 4, 6, 8])?;
  let union_id = plan.push_node(PlanNode::SetOp {
    op: SetOpKind::Union,
    all: true,
    left,
    right,
  })?;
  let union_input = if blocked_project {
    // `col + 0` preserves rows and values while blocking projection pushdown,
    // giving the unoptimized reference path.
    let col = plan.push_expr(ExprNode::Column(0), INT8_TY)?;
    let zero = int_expr(&mut plan, 0)?;
    let add = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Add,
        left: col,
        right: zero,
      },
      INT8_TY,
    )?;
    project(&mut plan, union_id, &[add])?
  } else {
    union_id
  };
  let sort_key = plan.push_expr(ExprNode::Column(0), INT8_TY)?;
  let sort_start = plan.mark_sort_key();
  plan.push_sort_key(SortKey {
    expr: sort_key,
    dir: SortDir::Asc,
    null_order: NullOrder::Default,
  })?;
  let key_li = plan.sort_range_tail(sort_start)?;
  let sort_id = plan.push_node(PlanNode::Sort {
    input: union_input,
    key_li,
  })?;
  let limit_expr = int_expr(&mut plan, 3)?;
  let offset_expr = int_expr(&mut plan, 2)?;
  let root = plan.push_node(PlanNode::Limit {
    input: sort_id,
    limit: Some(limit_expr),
    offset: Some(offset_expr),
    ties: None,
  })?;
  plan.root = root;
  Ok((plan, root))
}

fn no_leaf(
  _plan: &PlanRef<'_>,
  _id: PlanId,
) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
  Ok(None)
}

async fn run(plan: &PlanIr) -> ExecResult<Vec<DataRow>> {
  let leaf = Rc::new(RefCell::new(no_leaf as fn(&PlanRef<'_>, _) -> _));
  let mut exec = compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(plan, leaf)?;
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let mut rows = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    rows.extend(chunk.row_iter());
  }
  Ok(rows)
}

fn values_of(rows: &[DataRow]) -> Vec<i64> {
  rows
    .iter()
    .map(|row| {
      row
        .first()
        .and_then(|value| match value {
          OwnedDatum::Int8(value) => Some(*value),
          _ => None,
        })
        .expect("int8 value")
    })
    .collect()
}

#[test]
fn union_all_topn_matches_unpushed_execution() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (mut optimized, _) = build_plan(false)?;
    assert!(OptimizerPipeline::push_limit_down(&mut optimized));
    let (mut reference, _) = build_plan(true)?;
    assert!(!OptimizerPipeline::push_limit_down(&mut reference));

    let optimized_rows = run(&optimized).await?;
    let reference_rows = run(&reference).await?;
    assert_eq!(values_of(&optimized_rows), vec![3, 4, 5]);
    assert_eq!(values_of(&optimized_rows), values_of(&reference_rows));
    Ok(())
  }))
}

#[test]
fn project_limit_matches_unpushed_execution() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut plan = PlanIr::new();
    let input = values(&mut plan, &[9, 2, 7, 4, 1])?;
    let c0 = plan.push_expr(ExprNode::Column(0), INT8_TY)?;
    let project_id = project(&mut plan, input, &[c0])?;
    let limit_expr = int_expr(&mut plan, 3)?;
    let root = plan.push_node(PlanNode::Limit {
      input: project_id,
      limit: Some(limit_expr),
      offset: None,
      ties: None,
    })?;
    plan.root = root;
    let before = plan.node_li.len();
    assert!(OptimizerPipeline::push_limit_down(&mut plan));
    assert!(plan.node_li.len() > before);
    let rows = run(&plan).await?;
    assert_eq!(values_of(&rows), vec![9, 2, 7]);
    Ok(())
  }))
}
