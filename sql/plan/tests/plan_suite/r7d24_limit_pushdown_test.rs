//! Limit and Top-N pushdown across `UNION ALL` and order-preserving projects.

use core::ops::Range;
use std::error;

use anydb_base::{ColId, SqlType, TableId};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  ExprTy, PlanId, PlanIr, PlanNode, ProjectItem,
  ir::{ScanNode, ScanOrder, ScanOrderKey, SortKey},
  opt::{OptimizerPipeline, order::elide_redundant_sort},
};
use anydb_sql_ir::{NullOrder, SetOpKind, SortDir};

type TestResult = Result<(), Box<dyn error::Error>>;

const INT4_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int4,
  nullable: true,
};
const INT8_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: true,
};
const INT8_NN_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: false,
};

fn scan(plan: &mut PlanIr, col_len: u32) -> Result<PlanId, Box<dyn error::Error>> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for idx in 1..=col_len {
    plan.push_col_ref(ColId::new(idx))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: Default::default(),
    order_li: Vec::new(),
  })))?)
}

fn col_expr(plan: &mut PlanIr, slot: u32, ty: ExprTy) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::Column(slot), ty)?)
}

fn int8(plan: &mut PlanIr, value: i64) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::Int8(value), INT8_NN_TY)?)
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

fn sort(
  plan: &mut PlanIr,
  input: PlanId,
  key_li: &[(ExprId, SortDir)],
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = plan.mark_sort_key();
  for &(expr, dir) in key_li {
    plan.push_sort_key(SortKey {
      expr,
      dir,
      null_order: NullOrder::Default,
    })?;
  }
  let range = plan.sort_range_tail(start)?;
  Ok(plan.push_node(PlanNode::Sort {
    input,
    key_li: range,
  })?)
}

fn limit(
  plan: &mut PlanIr,
  input: PlanId,
  limit: Option<ExprId>,
  offset: Option<ExprId>,
  ties: Option<Range<u32>>,
) -> Result<PlanId, Box<dyn error::Error>> {
  Ok(plan.push_node(PlanNode::Limit {
    input,
    limit,
    offset,
    ties,
  })?)
}

fn union(
  plan: &mut PlanIr,
  left: PlanId,
  right: PlanId,
  op: SetOpKind,
  all: bool,
) -> Result<PlanId, Box<dyn error::Error>> {
  Ok(plan.push_node(PlanNode::SetOp {
    op,
    all,
    left,
    right,
  })?)
}

fn local_limit(plan: &PlanIr, id: PlanId) -> Option<(PlanId, u64)> {
  let Some(PlanNode::Limit {
    input,
    limit: Some(limit_expr),
    offset,
    ties: None,
  }) = plan.node(id)
  else {
    return None;
  };
  let offset_ok = match offset {
    None => true,
    Some(offset_expr) => plan
      .expr_node_li
      .get(offset_expr.index())
      .is_some_and(|node| matches!(node, ExprNode::Int8(0))),
  };
  assert!(offset_ok, "local limit must use offset zero");
  let value = match plan.expr_node_li.get(limit_expr.index())? {
    ExprNode::Int8(value) => u64::try_from(*value).ok()?,
    _ => return None,
  };
  Some((*input, value))
}

fn count_nodes(plan: &PlanIr) -> usize {
  plan.node_li.len()
}

#[test]
fn limit_pushes_into_union_all_branches() -> TestResult {
  let mut plan = PlanIr::new();
  let left = scan(&mut plan, 1)?;
  let right = scan(&mut plan, 1)?;
  let union_id = union(&mut plan, left, right, SetOpKind::Union, true)?;
  let limit_expr = int8(&mut plan, 5)?;
  let offset_expr = int8(&mut plan, 3)?;
  let root = limit(
    &mut plan,
    union_id,
    Some(limit_expr),
    Some(offset_expr),
    None,
  )?;
  plan.root = root;

  assert!(OptimizerPipeline::push_limit_down(&mut plan));
  let PlanNode::Limit {
    input: union_input,
    limit: Some(root_limit),
    offset: Some(root_offset),
    ties: None,
  } = plan.node(root).cloned().expect("root limit")
  else {
    panic!("root Limit must be preserved");
  };
  assert_eq!(
    plan.expr_node_li.get(root_limit.index()),
    Some(&ExprNode::Int8(5))
  );
  assert_eq!(
    plan.expr_node_li.get(root_offset.index()),
    Some(&ExprNode::Int8(3))
  );
  let PlanNode::SetOp {
    op,
    all,
    left,
    right,
    ..
  } = plan.node(union_input).cloned().expect("union node")
  else {
    panic!("union node expected");
  };
  assert_eq!((op, all), (SetOpKind::Union, true));
  for branch in [left, right] {
    let (_, budget) = local_limit(&plan, branch).expect("branch local limit");
    assert_eq!(budget, 8);
  }
  // A second pass must not inject duplicate local limits.
  let before = count_nodes(&plan);
  assert!(!OptimizerPipeline::push_limit_down(&mut plan));
  assert_eq!(count_nodes(&plan), before);
  Ok(())
}

#[test]
fn topn_pushes_sort_and_limit_into_union_all_branches() -> TestResult {
  let mut plan = PlanIr::new();
  let left = scan(&mut plan, 1)?;
  let right = scan(&mut plan, 1)?;
  let union_id = union(&mut plan, left, right, SetOpKind::Union, true)?;
  let key = col_expr(&mut plan, 0, INT8_TY)?;
  let sort_id = sort(&mut plan, union_id, &[(key, SortDir::Asc)])?;
  let limit_expr = int8(&mut plan, 4)?;
  let offset_expr = int8(&mut plan, 2)?;
  let root = limit(
    &mut plan,
    sort_id,
    Some(limit_expr),
    Some(offset_expr),
    None,
  )?;
  plan.root = root;

  assert!(OptimizerPipeline::push_limit_down(&mut plan));
  let PlanNode::Limit {
    input: sort_input, ..
  } = plan.node(root).cloned().expect("root limit")
  else {
    panic!("root limit expected");
  };
  assert_eq!(sort_input, sort_id);
  let PlanNode::Sort {
    input: union_input,
    key_li: top_key_li,
  } = plan.node(sort_id).cloned().expect("root sort")
  else {
    panic!("root sort expected");
  };
  assert_eq!(plan.sort_key_li.len(), 1 + 2);
  assert_eq!(top_key_li.len(), 1);
  let PlanNode::SetOp { left, right, .. } = plan.node(union_input).cloned().expect("union") else {
    panic!("union expected");
  };
  for branch in [left, right] {
    let (branch_input, budget) = local_limit(&plan, branch).expect("branch topn limit");
    assert_eq!(budget, 6);
    let PlanNode::Sort { input, key_li } = plan.node(branch_input).cloned().expect("branch sort")
    else {
      panic!("branch sort expected");
    };
    let key = plan
      .sort_key_li
      .get(key_li.start as usize)
      .copied()
      .expect("branch sort key");
    assert_eq!(key.dir, SortDir::Asc);
    assert!(matches!(
      plan.expr_node_li.get(key.expr.index()),
      Some(ExprNode::Column(0))
    ));
    assert!(matches!(plan.node(input), Some(PlanNode::Scan(_))));
  }
  let before = count_nodes(&plan);
  assert!(!OptimizerPipeline::push_limit_down(&mut plan));
  assert_eq!(count_nodes(&plan), before);
  Ok(())
}

#[test]
fn limit_pushes_below_simple_project() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let c0 = col_expr(&mut plan, 0, INT8_TY)?;
  let c1 = col_expr(&mut plan, 1, INT8_TY)?;
  let project_id = project(&mut plan, input, &[c0, c1])?;
  let limit_expr = int8(&mut plan, 5)?;
  let offset_expr = int8(&mut plan, 1)?;
  let root = limit(
    &mut plan,
    project_id,
    Some(limit_expr),
    Some(offset_expr),
    None,
  )?;
  plan.root = root;

  assert!(OptimizerPipeline::push_limit_down(&mut plan));
  let PlanNode::Project {
    input: pushed_input,
    item_li,
  } = plan.node(project_id).cloned().expect("project")
  else {
    panic!("project expected");
  };
  assert_eq!(item_li.len(), 2);
  let (_, budget) = local_limit(&plan, pushed_input).expect("local limit under project");
  assert_eq!(budget, 6);
  assert!(matches!(plan.node(root), Some(PlanNode::Limit { .. })));
  Ok(())
}

#[test]
fn topn_remaps_sort_keys_through_project() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  // Project output slot 0 = input slot 1, output slot 1 = input slot 0.
  let c1 = col_expr(&mut plan, 1, INT8_TY)?;
  let c0 = col_expr(&mut plan, 0, INT8_TY)?;
  let project_id = project(&mut plan, input, &[c1, c0])?;
  let sort_key_out = col_expr(&mut plan, 1, INT8_TY)?;
  let sort_id = sort(&mut plan, project_id, &[(sort_key_out, SortDir::Desc)])?;
  let limit_expr = int8(&mut plan, 4)?;
  let offset_expr = int8(&mut plan, 1)?;
  let root = limit(
    &mut plan,
    sort_id,
    Some(limit_expr),
    Some(offset_expr),
    None,
  )?;
  plan.root = root;

  assert!(OptimizerPipeline::push_limit_down(&mut plan));
  let PlanNode::Project {
    input: pushed_input,
    item_li,
  } = plan.node(project_id).cloned().expect("project")
  else {
    panic!("project expected");
  };
  assert_eq!(item_li.len(), 2);
  let (branch_sort_id, budget) =
    local_limit(&plan, pushed_input).expect("local topn under project");
  assert_eq!(budget, 5);
  let PlanNode::Sort {
    input: scan_id,
    key_li,
  } = plan.node(branch_sort_id).cloned().expect("local sort")
  else {
    panic!("local sort expected");
  };
  let key = plan
    .sort_key_li
    .get(key_li.start as usize)
    .copied()
    .expect("local sort key");
  assert_eq!(key.dir, SortDir::Desc);
  assert!(matches!(
    plan.expr_node_li.get(key.expr.index()),
    Some(ExprNode::Column(0))
  ));
  assert!(matches!(plan.node(scan_id), Some(PlanNode::Scan(_))));
  Ok(())
}

#[test]
fn topn_pushes_through_project_and_union_remapping_each_branch() -> TestResult {
  let mut plan = PlanIr::new();
  let left = scan(&mut plan, 1)?;
  let right = scan(&mut plan, 1)?;
  let union_id = union(&mut plan, left, right, SetOpKind::Union, true)?;
  let out_col = col_expr(&mut plan, 0, INT8_TY)?;
  let project_id = project(&mut plan, union_id, &[out_col])?;
  let sort_key = col_expr(&mut plan, 0, INT8_TY)?;
  let sort_id = sort(&mut plan, project_id, &[(sort_key, SortDir::Asc)])?;
  let limit_expr = int8(&mut plan, 3)?;
  let offset_expr = int8(&mut plan, 4)?;
  let root = limit(
    &mut plan,
    sort_id,
    Some(limit_expr),
    Some(offset_expr),
    None,
  )?;
  plan.root = root;

  assert!(OptimizerPipeline::push_limit_down(&mut plan));
  let PlanNode::Project { .. } = plan.node(project_id).cloned().expect("project") else {
    panic!("project expected");
  };
  let PlanNode::SetOp { left, right, .. } = plan.node(union_id).cloned().expect("union") else {
    panic!("union expected");
  };
  for branch in [left, right] {
    let (branch_sort, budget) = local_limit(&plan, branch).expect("branch topn");
    assert_eq!(budget, 7);
    assert!(matches!(
      plan.node(branch_sort),
      Some(PlanNode::Sort { .. })
    ));
  }
  Ok(())
}

#[test]
fn lossless_cast_project_is_pushed_while_unsafe_cast_is_not() -> TestResult {
  // Widening Int4 -> Int8 preserves order, so the Top-N crosses the project.
  let mut safe_plan = PlanIr::new();
  let input = scan(&mut safe_plan, 1)?;
  let c4 = col_expr(&mut safe_plan, 0, INT4_TY)?;
  let cast = safe_plan.push_expr(
    ExprNode::Cast {
      arg: c4,
      to: SqlType::Int8,
      type_mod: -1,
    },
    INT8_TY,
  )?;
  let project_id = project(&mut safe_plan, input, &[cast])?;
  let key = col_expr(&mut safe_plan, 0, INT8_TY)?;
  let sort_id = sort(&mut safe_plan, project_id, &[(key, SortDir::Asc)])?;
  let lim = int8(&mut safe_plan, 2)?;
  let root = limit(&mut safe_plan, sort_id, Some(lim), None, None)?;
  safe_plan.root = root;
  assert!(OptimizerPipeline::push_limit_down(&mut safe_plan));

  // Narrowing Int8 -> Int4 can change ordering and must block pushdown.
  let mut unsafe_plan = PlanIr::new();
  let input = scan(&mut unsafe_plan, 1)?;
  let c8 = col_expr(&mut unsafe_plan, 0, INT8_TY)?;
  let cast = unsafe_plan.push_expr(
    ExprNode::Cast {
      arg: c8,
      to: SqlType::Int4,
      type_mod: -1,
    },
    INT4_TY,
  )?;
  let project_id = project(&mut unsafe_plan, input, &[cast])?;
  let key = col_expr(&mut unsafe_plan, 0, INT4_TY)?;
  let sort_id = sort(&mut unsafe_plan, project_id, &[(key, SortDir::Asc)])?;
  let lim = int8(&mut unsafe_plan, 2)?;
  let root = limit(&mut unsafe_plan, sort_id, Some(lim), None, None)?;
  unsafe_plan.root = root;
  let before = count_nodes(&unsafe_plan);
  assert!(!OptimizerPipeline::push_limit_down(&mut unsafe_plan));
  assert_eq!(count_nodes(&unsafe_plan), before);
  Ok(())
}

#[test]
fn guard_rejects_non_union_all_set_ops() -> TestResult {
  let cases = [
    (SetOpKind::Union, false),
    (SetOpKind::Intersect, true),
    (SetOpKind::Intersect, false),
    (SetOpKind::Except, true),
    (SetOpKind::Except, false),
  ];
  for (op, all) in cases {
    let mut plan = PlanIr::new();
    let left = scan(&mut plan, 1)?;
    let right = scan(&mut plan, 1)?;
    let setop = union(&mut plan, left, right, op, all)?;
    let lim = int8(&mut plan, 5)?;
    let root = limit(&mut plan, setop, Some(lim), None, None)?;
    plan.root = root;
    let before = count_nodes(&plan);
    assert!(
      !OptimizerPipeline::push_limit_down(&mut plan),
      "guard must reject {op:?} all={all}"
    );
    assert_eq!(count_nodes(&plan), before);
  }
  Ok(())
}

#[test]
fn guard_rejects_recursive_cte_union() -> TestResult {
  let mut plan = PlanIr::new();
  let left = scan(&mut plan, 1)?;
  let right = scan(&mut plan, 1)?;
  let union_id = union(&mut plan, left, right, SetOpKind::Union, true)?;
  let cte_ref = plan.push_node(PlanNode::CteRef(union_id))?;
  plan.mark_recursive_cte(union_id, cte_ref);
  let lim = int8(&mut plan, 5)?;
  let root = limit(&mut plan, union_id, Some(lim), None, None)?;
  plan.root = root;
  let before = count_nodes(&plan);
  assert!(!OptimizerPipeline::push_limit_down(&mut plan));
  assert_eq!(count_nodes(&plan), before);
  Ok(())
}

#[test]
fn guard_rejects_non_simple_projections() -> TestResult {
  // Expression projection: `col + 0` is row-preserving but not a simple column map.
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 1)?;
  let c = col_expr(&mut plan, 0, INT8_TY)?;
  let zero = int8(&mut plan, 0)?;
  let add = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: c,
      right: zero,
    },
    INT8_TY,
  )?;
  let project_id = project(&mut plan, input, &[add])?;
  let lim = int8(&mut plan, 5)?;
  let root = limit(&mut plan, project_id, Some(lim), None, None)?;
  plan.root = root;
  let before = count_nodes(&plan);
  assert!(!OptimizerPipeline::push_limit_down(&mut plan));
  assert_eq!(count_nodes(&plan), before);
  Ok(())
}

#[test]
fn guard_rejects_with_ties_and_non_constant_bounds() -> TestResult {
  // WITH TIES guard.
  let mut ties_plan = PlanIr::new();
  let left = scan(&mut ties_plan, 1)?;
  let right = scan(&mut ties_plan, 1)?;
  let union_id = union(&mut ties_plan, left, right, SetOpKind::Union, true)?;
  let key = col_expr(&mut ties_plan, 0, INT8_TY)?;
  let sort_id = sort(&mut ties_plan, union_id, &[(key, SortDir::Asc)])?;
  let key_start = ties_plan.mark_sort_key();
  ties_plan.push_sort_key(SortKey {
    expr: key,
    dir: SortDir::Asc,
    null_order: NullOrder::Default,
  })?;
  let ties = Some(ties_plan.sort_range_tail(key_start)?);
  let lim = int8(&mut ties_plan, 2)?;
  let root = limit(&mut ties_plan, sort_id, Some(lim), None, ties)?;
  ties_plan.root = root;
  let before = count_nodes(&ties_plan);
  assert!(!OptimizerPipeline::push_limit_down(&mut ties_plan));
  assert_eq!(count_nodes(&ties_plan), before);

  // Non-constant LIMIT: parameter expression.
  let mut param_limit_plan = PlanIr::new();
  let left = scan(&mut param_limit_plan, 1)?;
  let right = scan(&mut param_limit_plan, 1)?;
  let union_id = union(&mut param_limit_plan, left, right, SetOpKind::Union, true)?;
  let param = param_limit_plan.push_expr(ExprNode::Param(0), INT8_NN_TY)?;
  let root = limit(&mut param_limit_plan, union_id, Some(param), None, None)?;
  param_limit_plan.root = root;
  let before = count_nodes(&param_limit_plan);
  assert!(!OptimizerPipeline::push_limit_down(&mut param_limit_plan));
  assert_eq!(count_nodes(&param_limit_plan), before);

  // Non-constant OFFSET: parameter expression.
  let mut param_offset_plan = PlanIr::new();
  let left = scan(&mut param_offset_plan, 1)?;
  let right = scan(&mut param_offset_plan, 1)?;
  let union_id = union(&mut param_offset_plan, left, right, SetOpKind::Union, true)?;
  let lim = int8(&mut param_offset_plan, 3)?;
  let param = param_offset_plan.push_expr(ExprNode::Param(0), INT8_NN_TY)?;
  let root = limit(
    &mut param_offset_plan,
    union_id,
    Some(lim),
    Some(param),
    None,
  )?;
  param_offset_plan.root = root;
  let before = count_nodes(&param_offset_plan);
  assert!(!OptimizerPipeline::push_limit_down(&mut param_offset_plan));
  assert_eq!(count_nodes(&param_offset_plan), before);
  Ok(())
}

#[test]
fn guard_rejects_sort_with_non_column_key() -> TestResult {
  let mut plan = PlanIr::new();
  let left = scan(&mut plan, 1)?;
  let right = scan(&mut plan, 1)?;
  let union_id = union(&mut plan, left, right, SetOpKind::Union, true)?;
  let c = col_expr(&mut plan, 0, INT8_TY)?;
  let key_expr = plan.push_expr(
    ExprNode::Cast {
      arg: c,
      to: SqlType::Int8,
      type_mod: -1,
    },
    INT8_TY,
  )?;
  let sort_id = sort(&mut plan, union_id, &[(key_expr, SortDir::Asc)])?;
  let lim = int8(&mut plan, 2)?;
  let root = limit(&mut plan, sort_id, Some(lim), None, None)?;
  plan.root = root;
  let before = count_nodes(&plan);
  assert!(!OptimizerPipeline::push_limit_down(&mut plan));
  assert_eq!(count_nodes(&plan), before);
  Ok(())
}

#[test]
fn r10p3_limit_does_not_cross_typemod_cast_project() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let k = plan.push_expr(
    ExprNode::Column(0),
    ExprTy {
      sql_type: SqlType::Varchar,
      nullable: true,
    },
  )?;
  let cast = plan.push_expr(
    ExprNode::Cast {
      arg: k,
      to: SqlType::Varchar,
      type_mod: 2,
    },
    ExprTy {
      sql_type: SqlType::Varchar,
      nullable: true,
    },
  )?;
  let id = col_expr(&mut plan, 1, INT8_TY)?;
  let project_id = project(&mut plan, input, &[cast, id])?;
  let p = plan.push_expr(
    ExprNode::Column(0),
    ExprTy {
      sql_type: SqlType::Varchar,
      nullable: true,
    },
  )?;
  let id_key = col_expr(&mut plan, 1, INT8_TY)?;
  let sort_id = sort(
    &mut plan,
    project_id,
    &[(p, SortDir::Asc), (id_key, SortDir::Asc)],
  )?;
  let lim = int8(&mut plan, 1)?;
  let root = limit(&mut plan, sort_id, Some(lim), None, None)?;
  plan.root = root;
  let before = count_nodes(&plan);
  assert!(!OptimizerPipeline::push_limit_down(&mut plan));
  assert_eq!(count_nodes(&plan), before);
  Ok(())
}

#[test]
fn guard_rejects_topn_over_unsafe_set_ops() -> TestResult {
  let mut plan = PlanIr::new();
  let left = scan(&mut plan, 1)?;
  let right = scan(&mut plan, 1)?;
  let setop = union(&mut plan, left, right, SetOpKind::Union, false)?;
  let key = col_expr(&mut plan, 0, INT8_TY)?;
  let sort_id = sort(&mut plan, setop, &[(key, SortDir::Asc)])?;
  let lim = int8(&mut plan, 3)?;
  let root = limit(&mut plan, sort_id, Some(lim), None, None)?;
  plan.root = root;
  let before = count_nodes(&plan);
  assert!(!OptimizerPipeline::push_limit_down(&mut plan));
  assert_eq!(count_nodes(&plan), before);

  let mut recursive_plan = PlanIr::new();
  let left = scan(&mut recursive_plan, 1)?;
  let right = scan(&mut recursive_plan, 1)?;
  let union_id = union(&mut recursive_plan, left, right, SetOpKind::Union, true)?;
  let cte_ref = recursive_plan.push_node(PlanNode::CteRef(union_id))?;
  recursive_plan.mark_recursive_cte(union_id, cte_ref);
  let key = col_expr(&mut recursive_plan, 0, INT8_TY)?;
  let sort_id = sort(&mut recursive_plan, union_id, &[(key, SortDir::Asc)])?;
  let lim = int8(&mut recursive_plan, 3)?;
  let root = limit(&mut recursive_plan, sort_id, Some(lim), None, None)?;
  recursive_plan.root = root;
  let before = count_nodes(&recursive_plan);
  assert!(!OptimizerPipeline::push_limit_down(&mut recursive_plan));
  assert_eq!(count_nodes(&recursive_plan), before);
  Ok(())
}

#[test]
fn pushed_plan_stays_stable_under_redundant_sort_elision() -> TestResult {
  let mut plan = PlanIr::new();
  let left = scan(&mut plan, 1)?;
  let right = scan(&mut plan, 1)?;
  let union_id = union(&mut plan, left, right, SetOpKind::Union, true)?;
  let key = col_expr(&mut plan, 0, INT8_TY)?;
  let sort_id = sort(&mut plan, union_id, &[(key, SortDir::Asc)])?;
  let lim = int8(&mut plan, 3)?;
  let root = limit(&mut plan, sort_id, Some(lim), None, None)?;
  plan.root = root;

  assert!(OptimizerPipeline::push_limit_down(&mut plan));
  let nodes_before = count_nodes(&plan);
  let sorts_before = plan
    .node_li
    .iter()
    .filter(|node| matches!(node, PlanNode::Sort { .. }))
    .count();
  elide_redundant_sort(&mut plan, |_| NullOrder::Last);
  assert_eq!(count_nodes(&plan), nodes_before);
  assert_eq!(
    plan
      .node_li
      .iter()
      .filter(|node| matches!(node, PlanNode::Sort { .. }))
      .count(),
    sorts_before,
    "global sort above UNION ALL must not be elided"
  );
  assert!(matches!(plan.node(root), Some(PlanNode::Limit { .. })));
  Ok(())
}

#[test]
fn pushed_limit_then_nested_sort_elides_to_a_fixed_point() -> TestResult {
  let mut plan = PlanIr::new();
  let scan_id = scan(&mut plan, 1)?;
  if let Some(PlanNode::Scan(scan)) = plan.node_mut(scan_id) {
    scan.order_li = vec![ScanOrder {
      key_li: vec![ScanOrderKey {
        col_id: ColId::new(1),
        dir: SortDir::Asc,
        null_order: NullOrder::First,
        nullable: false,
      }],
    }];
  }
  let key = col_expr(&mut plan, 0, INT8_NN_TY)?;
  let inner_sort = sort(&mut plan, scan_id, &[(key, SortDir::Asc)])?;
  let inner_lim = int8(&mut plan, 3)?;
  let inner_limit = limit(&mut plan, inner_sort, Some(inner_lim), None, None)?;
  let project_id = project(&mut plan, inner_limit, &[key])?;
  let outer_sort = sort(&mut plan, project_id, &[(key, SortDir::Asc)])?;
  let outer_lim = int8(&mut plan, 3)?;
  let root = limit(&mut plan, outer_sort, Some(outer_lim), None, None)?;
  plan.root = root;

  elide_redundant_sort(&mut plan, |_| NullOrder::Last);
  let Some(PlanNode::Limit { input, .. }) = plan.node(root) else {
    return Err("root must remain the limit".into());
  };
  let Some(PlanNode::Project {
    input: project_input,
    ..
  }) = plan.node(*input)
  else {
    return Err("outer sort must be bypassed to the project".into());
  };
  let Some(PlanNode::Limit {
    input: inner_limit_input,
    ..
  }) = plan.node(*project_input)
  else {
    return Err("project input must stay the local limit".into());
  };
  assert!(
    matches!(plan.node(*inner_limit_input), Some(PlanNode::Scan(_))),
    "both sorts must be bypassed down to the ordered scan"
  );
  Ok(())
}
