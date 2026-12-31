//! r23p3: scalar aggregate subquery decorrelation with pure deterministic
//! scalar wrapper expressions around a single `Slot::Aggregate`.

#[path = "r23p3_scalar_agg_wrapper_test/part_a.rs"]
mod part_a;
#[path = "r23p3_scalar_agg_wrapper_test/part_b.rs"]
mod part_b;

use core::error::Error;

use anydb_base::{ColId, TableId, TierPolicy};
use anydb_catalog::TableMeta;
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, JoinNode, OuterRef, PlanId, PlanIr, PlanNode,
  ProjectItem, ScanNode, Slot, SubqueryKind, SubqueryRef, opt::index_merge::TableMetaLookup,
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::JoinKind;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct NoLookup;

impl TableMetaLookup for NoLookup {
  fn table_meta(&self, _id: TableId) -> Option<&TableMeta> {
    None
  }
}

fn ty(sql_type: SqlType, nullable: bool) -> ExprTy {
  ExprTy { sql_type, nullable }
}

fn push_scan(
  plan: &mut PlanIr,
  table_id: u64,
  col_li: &[u32],
  filter: Option<ExprId>,
) -> TestResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for &cid in col_li {
    plan.col_ref_li.push(ColId::new(cid));
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn push_outer_ref(
  plan: &mut PlanIr,
  depth: u16,
  col_slot: u32,
  sql_type: SqlType,
) -> TestResult<ExprId> {
  let slot = u32::try_from(plan.slot_li.len())?;
  plan
    .slot_li
    .push(Slot::OuterRef(OuterRef { depth, col_slot }));
  Ok(plan.push_expr(ExprNode::Param(slot), ty(sql_type, true))?)
}

fn push_scalar_slot(plan: &mut PlanIr, sub: PlanId, sql_type: SqlType) -> TestResult<ExprId> {
  let slot = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: sub,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: sql_type,
  }));
  Ok(plan.push_expr(ExprNode::Param(slot), ty(sql_type, true))?)
}

fn push_agg_item(plan: &mut PlanIr, func: AggFunc, arg: Option<ExprId>) -> TestResult<u32> {
  Ok(plan.push_agg_item(AggItem {
    func,
    arg,
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?)
}

fn push_agg_slot(plan: &mut PlanIr, agg_item_idx: u32, agg_ty: ExprTy) -> TestResult<ExprId> {
  let slot = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Aggregate(agg_item_idx));
  Ok(plan.push_expr(ExprNode::Param(slot), agg_ty)?)
}

fn push_func(plan: &mut PlanIr, id: FuncId, args: &[ExprId], out_ty: ExprTy) -> TestResult<ExprId> {
  let start = u32::try_from(plan.expr_arg_li.len())?;
  plan.expr_arg_li.extend_from_slice(args);
  let end = u32::try_from(plan.expr_arg_li.len())?;
  Ok(plan.push_expr(
    ExprNode::FuncCall {
      id,
      arg_li: start..end,
    },
    out_ty,
  )?)
}

fn push_coalesce(plan: &mut PlanIr, args: &[ExprId], out_ty: ExprTy) -> TestResult<ExprId> {
  let start = u32::try_from(plan.expr_arg_li.len())?;
  plan.expr_arg_li.extend_from_slice(args);
  let end = u32::try_from(plan.expr_arg_li.len())?;
  Ok(plan.push_expr(ExprNode::Coalesce(start..end), out_ty)?)
}

/// Builds `SELECT outer.c0, (SELECT <build_wrapper(agg_expr)> FROM inner
/// WHERE inner.c0 = outer.c0) FROM outer`.
fn build_project_scalar_agg_plan(
  func: AggFunc,
  arg_nullable_ty: Option<SqlType>,
  agg_ty: ExprTy,
  build_wrapper: impl FnOnce(&mut PlanIr, ExprId) -> TestResult<ExprId>,
) -> TestResult<PlanIr> {
  let mut plan = PlanIr::new();
  let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
  let inner_key = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let inner_val = plan.push_expr(ExprNode::Column(1), ty(SqlType::Float8, true))?;
  let outer_key_ref = push_outer_ref(&mut plan, 1, 0, SqlType::Int8)?;
  let corr_eq = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: inner_key,
      right: outer_key_ref,
    },
    ty(SqlType::Bool, true),
  )?;
  let inner = push_scan(&mut plan, 2, &[1, 2], Some(corr_eq))?;
  let agg_arg = arg_nullable_ty.map(|_| inner_val);
  let agg_idx = push_agg_item(&mut plan, func, agg_arg)?;
  let agg_ref = plan.push_agg_ref(agg_idx)?;
  let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: inner,
    group_li: 0..0,
    agg_li: agg_ref..agg_ref + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let agg_expr = push_agg_slot(&mut plan, agg_idx, agg_ty)?;
  let wrapped_expr = build_wrapper(&mut plan, agg_expr)?;
  let p_item = plan.push_project_item(ProjectItem {
    expr: wrapped_expr,
    name_id: 0,
  })?;
  let sub_proj = plan.push_node(PlanNode::Project {
    input: agg_node,
    item_li: p_item..p_item + 1,
  })?;
  let wrapped_sql_ty = plan.expr_ty(wrapped_expr).sql_type;
  let scalar = push_scalar_slot(&mut plan, sub_proj, wrapped_sql_ty)?;
  let outer_c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let i0 = plan.push_project_item(ProjectItem {
    expr: outer_c0,
    name_id: 0,
  })?;
  let i1 = plan.push_project_item(ProjectItem {
    expr: scalar,
    name_id: 0,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: outer,
    item_li: i0..i1 + 1,
  })?;
  Ok(plan.with_root(root))
}

fn build_scalar_agg_plan_with(
  agg_ty: ExprTy,
  build_item: impl FnOnce(&mut PlanIr, ExprId) -> TestResult<AggItem>,
  build_wrapper: impl FnOnce(&mut PlanIr, ExprId) -> TestResult<ExprId>,
) -> TestResult<PlanIr> {
  let mut plan = PlanIr::new();
  let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
  let inner_key = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let inner_val = plan.push_expr(ExprNode::Column(1), ty(SqlType::Float8, true))?;
  let outer_key_ref = push_outer_ref(&mut plan, 1, 0, SqlType::Int8)?;
  let corr_eq = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: inner_key,
      right: outer_key_ref,
    },
    ty(SqlType::Bool, true),
  )?;
  let inner = push_scan(&mut plan, 2, &[1, 2], Some(corr_eq))?;
  let item = build_item(&mut plan, inner_val)?;
  let agg_idx = plan.push_agg_item(item)?;
  let agg_ref = plan.push_agg_ref(agg_idx)?;
  let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: inner,
    group_li: 0..0,
    agg_li: agg_ref..agg_ref + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let agg_expr = push_agg_slot(&mut plan, agg_idx, agg_ty)?;
  let wrapped_expr = build_wrapper(&mut plan, agg_expr)?;
  let p_item = plan.push_project_item(ProjectItem {
    expr: wrapped_expr,
    name_id: 0,
  })?;
  let sub_proj = plan.push_node(PlanNode::Project {
    input: agg_node,
    item_li: p_item..p_item + 1,
  })?;
  let wrapped_sql_ty = plan.expr_ty(wrapped_expr).sql_type;
  let scalar = push_scalar_slot(&mut plan, sub_proj, wrapped_sql_ty)?;
  let outer_c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let i0 = plan.push_project_item(ProjectItem {
    expr: outer_c0,
    name_id: 0,
  })?;
  let i1 = plan.push_project_item(ProjectItem {
    expr: scalar,
    name_id: 0,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: outer,
    item_li: i0..i1 + 1,
  })?;
  Ok(plan.with_root(root))
}

fn agg_item_with(func: AggFunc, arg: Option<ExprId>) -> AggItem {
  AggItem {
    func,
    arg,
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  }
}

fn find_left_join(plan: &PlanIr, start: PlanId) -> Option<&JoinNode> {
  let mut stack = vec![start];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Join(j)) => {
        if j.kind == JoinKind::Left {
          return Some(j);
        }
        stack.push(j.left);
        stack.push(j.right);
      }
      Some(PlanNode::Project { input, .. } | PlanNode::Filter { input, .. }) => {
        stack.push(*input);
      }
      _ => {}
    }
  }
  None
}

fn assert_no_subquery_slots(plan: &PlanIr) {
  assert!(
    plan.slot_li.iter().all(|s| !matches!(s, Slot::Subquery(_))),
    "expected zero residual Slot::Subquery, found {:?}",
    plan.slot_li
  );
}

fn assert_coalesce_zero(plan: &PlanIr, expr: ExprId, expected_col: u32) -> TestResult {
  let pref = plan.as_ref();
  let Some(ExprNode::Coalesce(range)) = pref.expr.node(expr) else {
    return Err(
      format!(
        "expected COALESCE(col({expected_col}), 0), got {:?}",
        pref.expr.node(expr)
      )
      .into(),
    );
  };
  let args = pref
    .expr
    .arg_slice(range.clone())
    .ok_or("missing coalesce args")?;
  assert_eq!(args.len(), 2);
  assert!(matches!(pref.expr.node(args[0]), Some(ExprNode::Column(c)) if *c == expected_col));
  assert!(matches!(pref.expr.node(args[1]), Some(ExprNode::Int8(0))));
  Ok(())
}
