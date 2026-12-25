//! Regression tests for unified logical optimization pipeline and
//! `CopTask`/`RootTask` single-pass post-order pushdown splitting (`r20p3`).

use std::error;

use anydb_base::{ColId, SqlType, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ColumnHint, EvalPolicy, ExprId, ExprNode, FuncId};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, JoinNode, PlanId, PlanIr, PlanNode, ProjectItem,
  ScanNode, Slot, SortKey, StmtKind, SubqueryKind, SubqueryRef,
  ir::CtePlan,
  opt::{LocalExec, OptimizerPipeline, PushdownSplitter, ScanPushdown, SplitterCtx, expr_eq},
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::{JoinKind, NullOrder, SortDir};

type TestResult = Result<(), Box<dyn error::Error>>;

const I8: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: false,
};
const BOOL: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

fn add_scan(plan: &mut PlanIr, table_id: u64, col_cnt: u32) -> Result<PlanId, anydb_plan::Error> {
  let start = u32::try_from(plan.col_ref_li.len()).unwrap_or(0);
  for idx in 1..=col_cnt {
    plan.col_ref_li.push(ColId::new(idx));
  }
  let end = u32::try_from(plan.col_ref_li.len()).unwrap_or(0);
  plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    col_li: start..end,
    filter: None,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    order_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    schema_sig: 0,
  })))
}

fn col_eq(plan: &mut PlanIr, slot: u32, value: i64) -> Result<ExprId, anydb_plan::Error> {
  let col = plan.push_expr(ExprNode::Column(slot), I8)?;
  let lit = plan.push_expr(ExprNode::Int8(value), I8)?;
  plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: col,
      right: lit,
    },
    BOOL,
  )
}

fn col_gt(plan: &mut PlanIr, slot: u32, value: i64) -> Result<ExprId, anydb_plan::Error> {
  let col = plan.push_expr(ExprNode::Column(slot), I8)?;
  let lit = plan.push_expr(ExprNode::Int8(value), I8)?;
  plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: col,
      right: lit,
    },
    BOOL,
  )
}

fn case_expr(
  plan: &mut PlanIr,
  slot: u32,
  arm_li: &[(i64, i64)],
  default_val: i64,
) -> Result<ExprId, anydb_plan::Error> {
  let start = plan.mark_expr_arg();
  for &(when_val, then_val) in arm_li {
    let when = col_eq(plan, slot, when_val)?;
    let then = plan.push_expr(ExprNode::Int8(then_val), I8)?;
    plan.push_expr_arg(when)?;
    plan.push_expr_arg(then)?;
  }
  let default = plan.push_expr(ExprNode::Int8(default_val), I8)?;
  let when_li = plan.expr_arg_range_tail(start)?;
  plan.push_expr(ExprNode::Case { when_li, default }, I8)
}

fn add_agg(
  plan: &mut PlanIr,
  input: PlanId,
  group_col: u32,
  having_gt: Option<i64>,
) -> Result<PlanId, anydb_plan::Error> {
  let g_expr = plan.push_expr(ExprNode::Column(group_col), I8)?;
  let g_ref = plan.push_expr_ref(g_expr)?;
  let item_idx = u32::try_from(plan.agg_item_li.len()).unwrap_or(0);
  plan.agg_item_li.push(AggItem {
    func: AggFunc::Count,
    arg: None,
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  });
  let agg_ref = u32::try_from(plan.agg_ref_li.len()).unwrap_or(0);
  plan.agg_ref_li.push(item_idx);
  let having = match having_gt {
    Some(thresh) => {
      let slot_idx = u32::try_from(plan.slot_li.len()).unwrap_or(0);
      plan.slot_li.push(Slot::Aggregate(agg_ref));
      let cnt = plan.push_expr(ExprNode::Param(slot_idx), I8)?;
      let rhs = plan.push_expr(ExprNode::Int8(thresh), I8)?;
      Some(plan.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Gt,
          left: cnt,
          right: rhs,
        },
        BOOL,
      )?)
    }
    None => None,
  };
  plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input,
    group_li: g_ref..g_ref + 1,
    agg_li: agg_ref..agg_ref + 1,
    having,
    grouping_set_li: Vec::new(),
  })))
}

fn default_ctx(col_cnt: usize) -> SplitterCtx {
  SplitterCtx {
    col_hint_li: vec![ColumnHint::new(SqlType::Int8); col_cnt],
    table_scan_pushdown_ok: true,
    ..SplitterCtx::default()
  }
}

#[test]
fn single_table_pipeline_runs_factor_or_and_predicate_pushdown() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let scan = add_scan(&mut plan, 1, 3)?;
  // Project (col0, col1)
  let c0 = plan.push_expr(ExprNode::Column(0), I8)?;
  let c1 = plan.push_expr(ExprNode::Column(1), I8)?;
  let p0 = u32::try_from(plan.project_item_li.len())?;
  plan.project_item_li.push(ProjectItem {
    expr: c0,
    name_id: 0,
  });
  plan.project_item_li.push(ProjectItem {
    expr: c1,
    name_id: 0,
  });
  let proj = plan.push_node(PlanNode::Project {
    input: scan,
    item_li: p0..p0 + 2,
  })?;
  // (col0 = 1 AND col1 = 10) OR (col0 = 1 AND col1 = 20)
  let a = col_eq(&mut plan, 0, 1)?;
  let b = col_eq(&mut plan, 1, 10)?;
  let c = col_eq(&mut plan, 0, 1)?;
  let d = col_eq(&mut plan, 1, 20)?;
  let ab = plan.push_expr(ExprNode::And(a, b), BOOL)?;
  let cd = plan.push_expr(ExprNode::And(c, d), BOOL)?;
  let pred = plan.push_expr(ExprNode::Or(ab, cd), BOOL)?;
  let filter = plan.push_node(PlanNode::Filter { input: proj, pred })?;
  plan.root = filter;

  assert!(OptimizerPipeline::needs_logical_opt(&plan));
  let changed = OptimizerPipeline::optimize_logical(&mut plan, EvalPolicy::default());
  assert!(changed);

  // After OR factoring + predicate pushdown, the scan feeds a Selection
  // inside the TiKV DAG instead of keeping a Filter above Project locally.
  let split =
    PushdownSplitter::<PgDialect>::new(plan.as_ref(), default_ctx(3)).split(plan.root())?;
  assert!(split.has_exec(|op| matches!(op, ScanPushdown::Selection { .. })));
  assert!(split.has_exec(|op| matches!(op, ScanPushdown::Projection { .. })));
  assert!(!split.has_local(|op| matches!(op, LocalExec::LocalFilter { .. })));
  Ok(())
}

#[test]
fn pipeline_decorrelates_and_pushes_predicates_in_subquery_and_cte() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;

  // Inner subquery: Filter(c0 > 5) -> Project(c0, c1) -> Scan(t2)
  let inner_scan = add_scan(&mut plan, 2, 2)?;
  let ic0 = plan.push_expr(ExprNode::Column(0), I8)?;
  let ic1 = plan.push_expr(ExprNode::Column(1), I8)?;
  let ip0 = u32::try_from(plan.project_item_li.len())?;
  plan.project_item_li.push(ProjectItem {
    expr: ic0,
    name_id: 0,
  });
  plan.project_item_li.push(ProjectItem {
    expr: ic1,
    name_id: 0,
  });
  let inner_proj = plan.push_node(PlanNode::Project {
    input: inner_scan,
    item_li: ip0..ip0 + 2,
  })?;
  let inner_gt = col_gt(&mut plan, 0, 5)?;
  let inner_filter = plan.push_node(PlanNode::Filter {
    input: inner_proj,
    pred: inner_gt,
  })?;

  // Quantified `outer.c0 = ANY (ARRAY(SELECT ...))` -> should decorrelate to `In`
  let sub_slot = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: inner_filter,
    kind: SubqueryKind::Array,
    left_li: 0..0,
    elem_ty: SqlType::Int8,
  }));
  let sub_param = plan.push_expr(ExprNode::Param(sub_slot), I8)?;
  let outer_col = plan.push_expr(ExprNode::Column(0), I8)?;
  let op_code = plan.push_expr(
    ExprNode::Int4(0),
    ExprTy {
      sql_type: SqlType::Int4,
      nullable: false,
    },
  )?;
  let arg_start = u32::try_from(plan.expr_arg_li.len())?;
  plan.expr_arg_li.extend([outer_col, sub_param, op_code]);
  let any_expr = plan.push_expr(
    ExprNode::FuncCall {
      id: FuncId::ArrayAnyOp,
      arg_li: arg_start..arg_start + 3,
    },
    BOOL,
  )?;

  // Outer query reads a CTE whose child has Filter -> Project -> Scan(t3)
  let cte_scan = add_scan(&mut plan, 3, 2)?;
  let cc0 = plan.push_expr(ExprNode::Column(0), I8)?;
  let cp0 = u32::try_from(plan.project_item_li.len())?;
  plan.project_item_li.push(ProjectItem {
    expr: cc0,
    name_id: 0,
  });
  let cte_proj = plan.push_node(PlanNode::Project {
    input: cte_scan,
    item_li: cp0..cp0 + 1,
  })?;
  let cte_gt = col_gt(&mut plan, 0, 7)?;
  let cte_body = plan.push_node(PlanNode::Filter {
    input: cte_proj,
    pred: cte_gt,
  })?;
  plan.cte_li.push(CtePlan {
    body: cte_body,
    materialized: true,
    out_ty: vec![SqlType::Int8],
  });
  let cte_ref = plan.push_node(PlanNode::CteRef(cte_body))?;
  let outer_filter = plan.push_node(PlanNode::Filter {
    input: cte_ref,
    pred: any_expr,
  })?;
  plan.root = outer_filter;

  assert!(OptimizerPipeline::optimize_logical(
    &mut plan,
    EvalPolicy::default()
  ));
  assert!(matches!(
    plan.slot_li.get(sub_slot as usize),
    Some(Slot::Subquery(reference)) if reference.kind == SubqueryKind::In
  ));
  let updated_sub_root = match plan.slot_li.get(sub_slot as usize) {
    Some(Slot::Subquery(reference)) => reference.plan,
    _ => return Err("expected subquery slot".into()),
  };
  assert!(
    matches!(plan.node(updated_sub_root), Some(PlanNode::Project { .. })),
    "expected predicate pushed below subquery Project, got {:?}",
    plan.node(updated_sub_root)
  );
  // CTE root PlanId stays intact for `CteRef` and `cte_li`.
  assert_eq!(plan.cte_li[0].body, cte_body);
  Ok(())
}

#[test]
fn task_attach_handles_having_sort_topn_and_project_filter() -> TestResult {
  // 1. HAVING above Aggregate keeps PartialAgg pushed.
  let mut agg_plan = PlanIr::new();
  let scan = add_scan(&mut agg_plan, 1, 2)?;
  let agg = add_agg(&mut agg_plan, scan, 0, Some(1))?;
  let having_pred = col_gt(&mut agg_plan, 0, 5)?;
  let having_filter = agg_plan.push_node(PlanNode::Filter {
    input: agg,
    pred: having_pred,
  })?;
  agg_plan.root = having_filter;
  let split =
    PushdownSplitter::<PgDialect>::new(agg_plan.as_ref(), default_ctx(2)).split(agg_plan.root())?;
  assert!(split.has_exec(|op| matches!(op, ScanPushdown::PartialAgg { .. })));
  assert!(split.has_local(|op| matches!(op, LocalExec::FinalAgg)));
  assert!(split.has_local(|op| matches!(op, LocalExec::LocalFilter { .. })));

  // 2. Limit -> Sort -> Filter -> Scan pushes Selection + TopN.
  let mut topn_plan = PlanIr::new();
  let scan = add_scan(&mut topn_plan, 1, 2)?;
  let pred = col_gt(&mut topn_plan, 1, 10)?;
  let filter = topn_plan.push_node(PlanNode::Filter { input: scan, pred })?;
  let key_expr = topn_plan.push_expr(ExprNode::Column(1), I8)?;
  let k_start = u32::try_from(topn_plan.sort_key_li.len())?;
  topn_plan.sort_key_li.push(SortKey {
    expr: key_expr,
    dir: SortDir::Desc,
    null_order: NullOrder::Last,
  });
  let sort = topn_plan.push_node(PlanNode::Sort {
    input: filter,
    key_li: k_start..k_start + 1,
  })?;
  let lim_expr = topn_plan.push_expr(ExprNode::Int8(5), I8)?;
  let limit = topn_plan.push_node(PlanNode::Limit {
    input: sort,
    limit: Some(lim_expr),
    offset: None,
    ties: None,
  })?;
  topn_plan.root = limit;
  let split = PushdownSplitter::<PgDialect>::new(topn_plan.as_ref(), default_ctx(2))
    .split(topn_plan.root())?;
  assert!(split.has_exec(|op| matches!(op, ScanPushdown::Selection { .. })));
  assert!(split.has_exec(|op| matches!(op, ScanPushdown::TopN { k: 5, .. })));

  // 3. Limit -> Filter -> Sort -> Scan blocks TopN while keeping Selection.
  let mut blocked_plan = PlanIr::new();
  let scan = add_scan(&mut blocked_plan, 1, 2)?;
  let key_expr = blocked_plan.push_expr(ExprNode::Column(1), I8)?;
  let k_start = u32::try_from(blocked_plan.sort_key_li.len())?;
  blocked_plan.sort_key_li.push(SortKey {
    expr: key_expr,
    dir: SortDir::Asc,
    null_order: NullOrder::Default,
  });
  let sort = blocked_plan.push_node(PlanNode::Sort {
    input: scan,
    key_li: k_start..k_start + 1,
  })?;
  let pred = col_gt(&mut blocked_plan, 1, 10)?;
  let filter = blocked_plan.push_node(PlanNode::Filter { input: sort, pred })?;
  let lim_expr = blocked_plan.push_expr(ExprNode::Int8(5), I8)?;
  let limit = blocked_plan.push_node(PlanNode::Limit {
    input: filter,
    limit: Some(lim_expr),
    offset: None,
    ties: None,
  })?;
  blocked_plan.root = limit;
  let split = PushdownSplitter::<PgDialect>::new(blocked_plan.as_ref(), default_ctx(2))
    .split(blocked_plan.root())?;
  assert!(split.has_exec(|op| matches!(op, ScanPushdown::Selection { .. })));
  assert!(!split.has_exec(|op| matches!(op, ScanPushdown::TopN { .. })));
  assert!(split.has_local(|op| matches!(op, LocalExec::Sort)));

  Ok(())
}

#[test]
fn split_all_leaves_discovers_subquery_and_isolates_shared_cte() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;

  // Shared CTE body scanned twice through a Join; neither consumer's Filter
  // or Limit may leak into the shared CTE scan.
  let cte_scan = add_scan(&mut plan, 10, 2)?;
  let cte_ref_l = plan.push_node(PlanNode::CteRef(cte_scan))?;
  let left_pred = col_gt(&mut plan, 0, 100)?;
  let left_filter = plan.push_node(PlanNode::Filter {
    input: cte_ref_l,
    pred: left_pred,
  })?;
  let cte_ref_r = plan.push_node(PlanNode::CteRef(cte_scan))?;
  let right_lim = plan.push_expr(ExprNode::Int8(1), I8)?;
  let right_limit = plan.push_node(PlanNode::Limit {
    input: cte_ref_r,
    limit: Some(right_lim),
    offset: None,
    ties: None,
  })?;
  plan.cte_li.push(CtePlan {
    body: cte_scan,
    materialized: true,
    out_ty: vec![SqlType::Int8, SqlType::Int8],
  });
  let join = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left: left_filter,
    right: right_limit,
    on: None,
  }))?;

  // IN (SELECT col0, COUNT(*) FROM t20 GROUP BY col0 HAVING COUNT(*) > 2)
  let sub_scan = add_scan(&mut plan, 20, 2)?;
  let sub_agg = add_agg(&mut plan, sub_scan, 0, Some(2))?;
  let sub_slot = u32::try_from(plan.slot_li.len())?;
  let lhs = plan.push_expr(ExprNode::Column(0), I8)?;
  let left_start = u32::try_from(plan.expr_arg_li.len())?;
  plan.expr_arg_li.push(lhs);
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: sub_agg,
    kind: SubqueryKind::In,
    left_li: left_start..left_start + 1,
    elem_ty: SqlType::Int8,
  }));
  let in_expr = plan.push_expr(ExprNode::Param(sub_slot), BOOL)?;
  let root = plan.push_node(PlanNode::Filter {
    input: join,
    pred: in_expr,
  })?;
  plan.root = root;

  let leaf_li = PushdownSplitter::<PgDialect>::new(plan.as_ref(), default_ctx(2))
    .split_all_leaves(plan.root())?;
  assert_eq!(leaf_li.len(), 2, "expected shared CTE scan + subquery scan");

  let cte_leaf = leaf_li
    .iter()
    .find(|leaf| leaf.scan_plan_id == Some(cte_scan))
    .ok_or("missing shared CTE leaf")?;
  assert!(
    !cte_leaf.plan.has_exec(|op| matches!(
      op,
      ScanPushdown::Selection { .. } | ScanPushdown::Limit { .. }
    )),
    "consumer Filter/Limit must not leak into shared CTE scan"
  );

  let sub_leaf = leaf_li
    .iter()
    .find(|leaf| leaf.scan_plan_id == Some(sub_scan))
    .ok_or("missing subquery leaf")?;
  assert!(
    sub_leaf
      .plan
      .has_exec(|op| matches!(op, ScanPushdown::PartialAgg { .. })),
    "expected PartialAgg pushed on IN subquery scan"
  );

  Ok(())
}

#[test]
fn public_expr_eq_matches_equivalent_trees() -> TestResult {
  let mut plan = PlanIr::new();
  let a = col_eq(&mut plan, 1, 42)?;
  let b = col_eq(&mut plan, 1, 42)?;
  let c = col_eq(&mut plan, 1, 43)?;
  assert!(expr_eq(&plan.as_ref(), a, b));
  assert!(!expr_eq(&plan.as_ref(), a, c));
  Ok(())
}

#[test]
fn public_expr_eq_matches_case_with_distinct_expr_ids() -> TestResult {
  let mut plan = PlanIr::new();
  let arms = [(1, 10), (2, 20)];
  let a = case_expr(&mut plan, 1, &arms, 0)?;
  let b = case_expr(&mut plan, 1, &arms, 0)?;
  let then_diff = case_expr(&mut plan, 1, &[(1, 10), (2, 21)], 0)?;
  let default_diff = case_expr(&mut plan, 1, &arms, 1)?;
  let arm_cnt_diff = case_expr(&mut plan, 1, &[(1, 10)], 0)?;
  assert_ne!(a, b);
  assert!(expr_eq(&plan.as_ref(), a, b));
  assert!(!expr_eq(&plan.as_ref(), a, then_diff));
  assert!(!expr_eq(&plan.as_ref(), a, default_diff));
  assert!(!expr_eq(&plan.as_ref(), a, arm_cnt_diff));
  Ok(())
}

#[test]
fn pushed_limit_sort_under_outer_limit_keeps_topn_pushdown() -> TestResult {
  let mut plan = PlanIr::new();
  let scan = add_scan(&mut plan, 10, 3)?;
  let pred = col_gt(&mut plan, 1, 5)?;
  let filter = plan.push_node(PlanNode::Filter { input: scan, pred })?;
  let c0 = plan.push_expr(ExprNode::Column(0), I8)?;
  let proj_start = u32::try_from(plan.project_item_li.len()).unwrap_or(0);
  plan.project_item_li.push(ProjectItem {
    expr: c0,
    name_id: 0,
  });
  let proj_end = u32::try_from(plan.project_item_li.len()).unwrap_or(0);
  let proj = plan.push_node(PlanNode::Project {
    input: filter,
    item_li: proj_start..proj_end,
  })?;
  let sort_col = plan.push_expr(ExprNode::Column(0), I8)?;
  let sk_start = u32::try_from(plan.sort_key_li.len()).unwrap_or(0);
  plan.sort_key_li.push(SortKey {
    expr: sort_col,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  });
  let sk_end = u32::try_from(plan.sort_key_li.len()).unwrap_or(0);
  let sort = plan.push_node(PlanNode::Sort {
    input: proj,
    key_li: sk_start..sk_end,
  })?;
  let ten = plan.push_expr(ExprNode::Int8(10), I8)?;
  plan.root = plan.push_node(PlanNode::Limit {
    input: sort,
    limit: Some(ten),
    offset: None,
    ties: None,
  })?;

  let _ = OptimizerPipeline::optimize_logical(&mut plan, EvalPolicy::default());
  let pushed =
    PushdownSplitter::<PgDialect>::new(plan.as_ref(), default_ctx(3)).split(plan.root())?;
  assert!(
    pushed.has_exec(|op| matches!(op, ScanPushdown::TopN { k: 10, .. })),
    "expected ScanPushdown::TopN(10) after push_limit_down, got {:?}",
    pushed.exec_li
  );
  assert_eq!(pushed.paging_size, 0, "TopN pushdown must disable paging");

  // A Limit above an unpushable filter on RootTask must still block TopN/Limit pushdown.
  let mut blocked = PlanIr::new();
  let b_scan = add_scan(&mut blocked, 11, 2)?;
  let b_c0 = blocked.push_expr(ExprNode::Column(0), I8)?;
  let bp_start = u32::try_from(blocked.project_item_li.len()).unwrap_or(0);
  blocked.project_item_li.push(ProjectItem {
    expr: b_c0,
    name_id: 0,
  });
  let bp_end = u32::try_from(blocked.project_item_li.len()).unwrap_or(0);
  let b_proj = blocked.push_node(PlanNode::Project {
    input: b_scan,
    item_li: bp_start..bp_end,
  })?;
  let b_pred = col_gt(&mut blocked, 0, 1)?;
  let b_filter = blocked.push_node(PlanNode::Filter {
    input: b_proj,
    pred: b_pred,
  })?;
  let b_ten = blocked.push_expr(ExprNode::Int8(10), I8)?;
  blocked.root = blocked.push_node(PlanNode::Limit {
    input: b_filter,
    limit: Some(b_ten),
    offset: None,
    ties: None,
  })?;
  let b_pushed =
    PushdownSplitter::<PgDialect>::new(blocked.as_ref(), default_ctx(2)).split(blocked.root())?;
  assert!(
    !b_pushed.has_exec(|op| matches!(op, ScanPushdown::TopN { .. } | ScanPushdown::Limit { .. })),
    "Limit above RootTask filter must not push down, got {:?}",
    b_pushed.exec_li
  );
  Ok(())
}
