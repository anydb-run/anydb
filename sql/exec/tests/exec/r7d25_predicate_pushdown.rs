//! Execution parity for logical predicate pushdown through `Project`,
//! `Aggregate`, `Window` and `UNION ALL`.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{DataRow, ExecContext, PhysExec, Result as ExecResult, compile};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  ExprTy, PlanId, PlanIr, PlanNode, PlanRef, ProjectItem,
  ir::{AggFunc, AggItem, AggregateNode, SortKey, ValuesNode, WindowFunc, WindowItem, WindowNode},
  opt::OptimizerPipeline,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SetOpKind, SortDir};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};
const INT8_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: false,
};

fn lit_i8(plan: &mut PlanIr, value: i64) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::Int8(value), INT8_TY)?)
}

fn col(plan: &mut PlanIr, slot: u32) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::Column(slot), INT8_TY)?)
}

fn compare(
  plan: &mut PlanIr,
  op: BinaryOp,
  left: ExprId,
  right: ExprId,
) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::Binary { op, left, right }, BOOL_TY)?)
}

fn and(plan: &mut PlanIr, left: ExprId, right: ExprId) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::And(left, right), BOOL_TY)?)
}

fn values_col(plan: &mut PlanIr, values: &[i64]) -> Result<PlanId, Box<dyn error::Error>> {
  let start = plan.mark_expr_ref();
  for &value in values {
    let expr = lit_i8(plan, value)?;
    plan.push_expr_ref(expr)?;
  }
  let item_li = plan.range_tail(start)?;
  Ok(plan.push_node(PlanNode::Values(ValuesNode {
    item_li,
    col_len: 1,
  }))?)
}

fn values_pair(plan: &mut PlanIr, rows: &[(i64, i64)]) -> Result<PlanId, Box<dyn error::Error>> {
  let start = plan.mark_expr_ref();
  for &(a, b) in rows {
    let ea = lit_i8(plan, a)?;
    let eb = lit_i8(plan, b)?;
    plan.push_expr_ref(ea)?;
    plan.push_expr_ref(eb)?;
  }
  let item_li = plan.range_tail(start)?;
  Ok(plan.push_node(PlanNode::Values(ValuesNode {
    item_li,
    col_len: 2,
  }))?)
}

fn project(
  plan: &mut PlanIr,
  input: PlanId,
  expr_li: &[ExprId],
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = plan.mark_project_item();
  for &expr in expr_li {
    plan.push_project_item(ProjectItem { expr, name_id: 0 })?;
  }
  let item_li = plan.project_range_tail(start)?;
  Ok(plan.push_node(PlanNode::Project { input, item_li })?)
}

fn filter(plan: &mut PlanIr, input: PlanId, pred: ExprId) -> Result<PlanId, Box<dyn error::Error>> {
  Ok(plan.push_node(PlanNode::Filter { input, pred })?)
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

fn rows_of(rows: &[DataRow]) -> Vec<Vec<i64>> {
  rows
    .iter()
    .map(|row| {
      row
        .iter()
        .map(|value| match value {
          OwnedDatum::Int8(value) => *value,
          OwnedDatum::Int4(value) => i64::from(*value),
          other => panic!("unexpected value {other:?}"),
        })
        .collect()
    })
    .collect()
}

#[test]
fn project_filter_matches_unpushed_execution() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut plan = PlanIr::new();
    let input = values_col(&mut plan, &[1, 2, 3, 4, 5, 6])?;
    let c0 = col(&mut plan, 0)?;
    let project_id = project(&mut plan, input, &[c0])?;
    let c0 = col(&mut plan, 0)?;
    let three = lit_i8(&mut plan, 3)?;
    let pred = compare(&mut plan, BinaryOp::Gt, c0, three)?;
    let root = filter(&mut plan, project_id, pred)?;
    plan.root = root;

    let reference = plan.clone();
    assert!(OptimizerPipeline::push_predicate_down(&mut plan));
    let optimized = rows_of(&run(&plan).await?);
    let expected = rows_of(&run(&reference).await?);
    assert_eq!(optimized, vec![vec![4], vec![5], vec![6]]);
    assert_eq!(optimized, expected);
    Ok(())
  }))
}

#[test]
fn union_all_filter_matches_unpushed_execution() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut plan = PlanIr::new();
    let left = values_col(&mut plan, &[1, 2, 3])?;
    let right = values_col(&mut plan, &[4, 5, 6])?;
    let union_id = plan.push_node(PlanNode::SetOp {
      op: SetOpKind::Union,
      all: true,
      left,
      right,
    })?;
    let c0 = col(&mut plan, 0)?;
    let two = lit_i8(&mut plan, 2)?;
    let low = compare(&mut plan, BinaryOp::Ge, c0, two)?;
    let c0 = col(&mut plan, 0)?;
    let five = lit_i8(&mut plan, 5)?;
    let high = compare(&mut plan, BinaryOp::Le, c0, five)?;
    let pred = and(&mut plan, low, high)?;
    let root = filter(&mut plan, union_id, pred)?;
    plan.root = root;

    let reference = plan.clone();
    assert!(OptimizerPipeline::push_predicate_down(&mut plan));
    let optimized = rows_of(&run(&plan).await?);
    let expected = rows_of(&run(&reference).await?);
    assert_eq!(optimized, vec![vec![2], vec![3], vec![4], vec![5]]);
    assert_eq!(optimized, expected);
    Ok(())
  }))
}

#[test]
fn aggregate_group_key_filter_matches_unpushed_execution() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut plan = PlanIr::new();
    let input = values_pair(&mut plan, &[(1, 10), (1, 20), (2, 30)])?;
    let group_start = plan.mark_expr_ref();
    let key = col(&mut plan, 0)?;
    plan.push_expr_ref(key)?;
    let group_li = plan.range_tail(group_start)?;
    let agg_start = plan.mark_agg_ref();
    let item = plan.push_agg_item(AggItem {
      func: AggFunc::Count,
      arg: None,
      delim: None,
      distinct: false,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    })?;
    plan.push_agg_ref(item)?;
    let agg_li = plan.agg_range_tail(agg_start)?;
    let agg_id = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input,
      group_li,
      agg_li,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    let key = col(&mut plan, 0)?;
    let one = lit_i8(&mut plan, 1)?;
    let key_pred = compare(&mut plan, BinaryOp::Eq, key, one)?;
    let count = col(&mut plan, 1)?;
    let one = lit_i8(&mut plan, 1)?;
    let count_pred = compare(&mut plan, BinaryOp::Gt, count, one)?;
    let pred = and(&mut plan, key_pred, count_pred)?;
    let root = filter(&mut plan, agg_id, pred)?;
    plan.root = root;

    let reference = plan.clone();
    assert!(OptimizerPipeline::push_predicate_down(&mut plan));
    let optimized = rows_of(&run(&plan).await?);
    let expected = rows_of(&run(&reference).await?);
    assert_eq!(optimized, vec![vec![1, 2]]);
    assert_eq!(optimized, expected);
    Ok(())
  }))
}

#[test]
fn window_partition_filter_matches_unpushed_execution() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut plan = PlanIr::new();
    let input = values_pair(&mut plan, &[(1, 10), (1, 20), (2, 30), (3, 40)])?;
    let part_start = plan.mark_expr_ref();
    let part = col(&mut plan, 0)?;
    plan.push_expr_ref(part)?;
    let partition_li = plan.range_tail(part_start)?;
    let order_key = col(&mut plan, 1)?;
    let order_start = plan.mark_sort_key();
    plan.push_sort_key(SortKey {
      expr: order_key,
      dir: SortDir::Asc,
      null_order: NullOrder::Default,
    })?;
    let order_li = plan.sort_range_tail(order_start)?;
    let item = plan.push_window_item(WindowItem {
      func: WindowFunc::RowNumber,
      arg: None,
      offset: None,
      default: None,
      filter: None,
      partition_li,
      order_li,
      frame: None,
    })?;
    let ref_start = plan.mark_window_ref();
    plan.push_window_ref(item)?;
    let window_li = plan.window_range_tail(ref_start)?;
    let win_id = plan.push_node(PlanNode::Window(WindowNode {
      input,
      window_li,
      input_col_len: 2,
      qualify: None,
    }))?;
    let c0 = col(&mut plan, 0)?;
    let two = lit_i8(&mut plan, 2)?;
    let pred = compare(&mut plan, BinaryOp::Le, c0, two)?;
    let root = filter(&mut plan, win_id, pred)?;
    plan.root = root;

    let reference = plan.clone();
    assert!(OptimizerPipeline::push_predicate_down(&mut plan));
    let optimized = rows_of(&run(&plan).await?);
    let expected = rows_of(&run(&reference).await?);
    assert_eq!(optimized, expected);
    assert_eq!(optimized.len(), 3);
    Ok(())
  }))
}
