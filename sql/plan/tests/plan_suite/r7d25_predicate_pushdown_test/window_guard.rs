//! Window pushdown, safety guard, and cascading pushdown tests.

use super::*;

fn partition_range(plan: &mut PlanIr, slots: &[u32]) -> Result<Range<u32>, Box<dyn error::Error>> {
  let start = plan.mark_expr_ref();
  for &slot in slots {
    let expr = col(plan, slot, INT8_TY)?;
    plan.push_expr_ref(expr)?;
  }
  Ok(plan.range_tail(start)?)
}

fn window_item(
  plan: &mut PlanIr,
  partition_li: Range<u32>,
  order_li: Range<u32>,
) -> Result<u32, Box<dyn error::Error>> {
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
  Ok(plan.push_window_ref(item)?)
}

fn window(
  plan: &mut PlanIr,
  input: PlanId,
  input_col_len: u32,
  window_ref_li: &[u32],
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = plan.mark_window_ref();
  for &idx in window_ref_li {
    plan.push_window_ref(idx)?;
  }
  let window_li = plan.window_range_tail(start)?;
  Ok(plan.push_node(PlanNode::Window(WindowNode {
    input,
    window_li,
    input_col_len,
    qualify: None,
  }))?)
}

fn order_key(plan: &mut PlanIr, slot: u32) -> Result<Range<u32>, Box<dyn error::Error>> {
  let key = col(plan, slot, INT8_TY)?;
  let start = plan.mark_sort_key();
  plan.push_sort_key(SortKey {
    expr: key,
    dir: SortDir::Asc,
    null_order: NullOrder::Default,
  })?;
  Ok(plan.sort_range_tail(start)?)
}

#[test]
fn filter_pushes_only_common_partition_columns_through_window() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let order_li = order_key(&mut plan, 1)?;
  let p0 = partition_range(&mut plan, &[0])?;
  let p01 = partition_range(&mut plan, &[0, 1])?;
  let w0 = window_item(&mut plan, p0, order_li.clone())?;
  let w1 = window_item(&mut plan, p01, order_li)?;
  let win_id = window(&mut plan, input, 2, &[w0, w1])?;
  // Output slots 0,1 are input columns; 2,3 are window results.
  let p_common = eq_slot(&mut plan, 0, 1)?;
  let p_other = eq_slot(&mut plan, 1, 2)?;
  let win_col = col(&mut plan, 2, INT8_TY)?;
  let zero = lit_i8(&mut plan, 0)?;
  let p_win = compare(&mut plan, BinaryOp::Gt, win_col, zero)?;
  let group = and(&mut plan, p_common, p_other)?;
  let pred = and(&mut plan, group, p_win)?;
  let root = filter(&mut plan, win_id, pred)?;
  plan.root = root;

  assert!(push_predicate_down(&mut plan));
  let PlanNode::Filter {
    input: win_root,
    pred: upper_pred,
  } = plan.node(plan.root).cloned().expect("upper filter")
  else {
    panic!("non-common conjuncts must stay above window");
  };
  assert_eq!(slots_of(&plan, upper_pred), vec![1, 2]);
  let PlanNode::Window(win) = plan.node(win_root).cloned().expect("window") else {
    panic!("window expected");
  };
  let PlanNode::Filter {
    pred: pushed_pred, ..
  } = plan.node(win.input).cloned().expect("filter under window")
  else {
    panic!("pushed filter expected");
  };
  assert_eq!(slots_of(&plan, pushed_pred), vec![0]);
  Ok(())
}

#[test]
fn guard_rejects_non_common_window_partition_and_window_results() -> TestResult {
  // Different partition keys have an empty intersection.
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let order_li = order_key(&mut plan, 1)?;
  let p0 = partition_range(&mut plan, &[0])?;
  let p1 = partition_range(&mut plan, &[1])?;
  let w0 = window_item(&mut plan, p0, order_li.clone())?;
  let w1 = window_item(&mut plan, p1, order_li.clone())?;
  let win_id = window(&mut plan, input, 2, &[w0, w1])?;
  let pred = eq_slot(&mut plan, 0, 1)?;
  let root = filter(&mut plan, win_id, pred)?;
  plan.root = root;
  let before = plan.node_li.len();
  assert!(!push_predicate_down(&mut plan));
  assert_eq!(plan.node_li.len(), before);

  // A window without PARTITION BY has no common partition key.
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let order_li = order_key(&mut plan, 0)?;
  let w0 = window_item(&mut plan, 0..0, order_li)?;
  let win_id = window(&mut plan, input, 2, &[w0])?;
  let pred = eq_slot(&mut plan, 0, 1)?;
  let root = filter(&mut plan, win_id, pred)?;
  plan.root = root;
  let before = plan.node_li.len();
  assert!(!push_predicate_down(&mut plan));
  assert_eq!(plan.node_li.len(), before);

  // Predicates on a window result slot never push.
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let order_li = order_key(&mut plan, 1)?;
  let p0 = partition_range(&mut plan, &[0])?;
  let w0 = window_item(&mut plan, p0, order_li)?;
  let win_id = window(&mut plan, input, 2, &[w0])?;
  let win_col = col(&mut plan, 2, INT8_TY)?;
  let zero = lit_i8(&mut plan, 0)?;
  let pred = compare(&mut plan, BinaryOp::Gt, win_col, zero)?;
  let root = filter(&mut plan, win_id, pred)?;
  plan.root = root;
  let before = plan.node_li.len();
  assert!(!push_predicate_down(&mut plan));
  assert_eq!(plan.node_li.len(), before);
  Ok(())
}

fn project_with_pred(
  plan: &mut PlanIr,
  pred_builder: impl FnOnce(&mut PlanIr) -> Result<ExprId, Box<dyn error::Error>>,
) -> Result<PlanId, Box<dyn error::Error>> {
  let input = scan(plan, 2)?;
  let c0 = col(plan, 0, INT8_TY)?;
  let c1 = col(plan, 1, INT8_TY)?;
  let project_id = project(plan, input, &[c0, c1])?;
  let pred = pred_builder(plan)?;
  let root = filter(plan, project_id, pred)?;
  plan.root = root;
  Ok(root)
}

#[test]
fn guard_rejects_volatile_functions_in_predicates() -> TestResult {
  // random()
  let mut plan = PlanIr::new();
  project_with_pred(&mut plan, |plan| {
    let rnd = plan.push_expr(
      ExprNode::FuncCall {
        id: FuncId::Random,
        arg_li: 0..0,
      },
      FLOAT8_TY,
    )?;
    let half = plan.push_expr(ExprNode::Float8(0.5), FLOAT8_TY)?;
    compare(plan, BinaryOp::Gt, rnd, half)
  })?;
  let before = plan.node_li.len();
  assert!(!push_predicate_down(&mut plan));
  assert_eq!(plan.node_li.len(), before);
  assert!(matches!(
    plan.node(plan.root),
    Some(PlanNode::Filter { .. })
  ));

  // nextval('s') binds to ExtFunc with the canonical name.
  let mut plan = PlanIr::new();
  project_with_pred(&mut plan, |plan| {
    let seq = plan.push_expr(ExprNode::Text("s"), TEXT_TY)?;
    let arg_start = plan.mark_expr_arg();
    plan.push_expr_arg(seq)?;
    let arg_li = plan.expr_arg_range_tail(arg_start)?;
    let call = plan.push_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li,
      },
      INT8_TY,
    )?;
    plan.set_func_name(call, "nextval")?;
    let one = lit_i8(plan, 1)?;
    compare(plan, BinaryOp::Eq, call, one)
  })?;
  let before = plan.node_li.len();
  assert!(!push_predicate_down(&mut plan));
  assert_eq!(plan.node_li.len(), before);
  assert!(matches!(
    plan.node(plan.root),
    Some(PlanNode::Filter { .. })
  ));
  Ok(())
}

#[test]
fn guard_rejects_division_and_risky_cast_predicates() -> TestResult {
  // Division by a column can raise divide-by-zero.
  let mut plan = PlanIr::new();
  project_with_pred(&mut plan, |plan| {
    let c0 = col(plan, 0, INT8_TY)?;
    let c1 = col(plan, 1, INT8_TY)?;
    let div = compare_or_expr(plan, BinaryOp::Div, c0, c1)?;
    let one = lit_i8(plan, 1)?;
    compare(plan, BinaryOp::Gt, div, one)
  })?;
  let before = plan.node_li.len();
  assert!(!push_predicate_down(&mut plan));
  assert_eq!(plan.node_li.len(), before);

  // Narrowing cast Int8 -> Int4 can overflow/truncate.
  let mut plan = PlanIr::new();
  project_with_pred(&mut plan, |plan| {
    let c0 = col(plan, 0, INT8_TY)?;
    let cast = plan.push_expr(
      ExprNode::Cast {
        arg: c0,
        to: SqlType::Int4,
        type_mod: -1,
      },
      INT4_TY,
    )?;
    let one = plan.push_expr(ExprNode::Int4(1), INT4_TY)?;
    compare(plan, BinaryOp::Eq, cast, one)
  })?;
  let before = plan.node_li.len();
  assert!(!push_predicate_down(&mut plan));
  assert_eq!(plan.node_li.len(), before);
  Ok(())
}

#[test]
fn guard_rejects_risky_branch_protected_by_short_circuit() -> TestResult {
  // `c0 = 0 OR (1 / c0) > 1` must stay whole.
  let mut plan = PlanIr::new();
  project_with_pred(&mut plan, |plan| {
    let c0 = col(plan, 0, INT8_TY)?;
    let zero = lit_i8(plan, 0)?;
    let guard = compare(plan, BinaryOp::Eq, c0, zero)?;
    let c0_again = col(plan, 0, INT8_TY)?;
    let one = lit_i8(plan, 1)?;
    let div = compare_or_expr(plan, BinaryOp::Div, one, c0_again)?;
    let one = lit_i8(plan, 1)?;
    let risky = compare(plan, BinaryOp::Gt, div, one)?;
    Ok(plan.push_expr(ExprNode::Or(guard, risky), BOOL_TY)?)
  })?;
  let before = plan.node_li.len();
  assert!(!push_predicate_down(&mut plan));
  assert_eq!(plan.node_li.len(), before);

  // In a conjunction the risky conjunct stays above while the safe one pushes.
  let mut plan = PlanIr::new();
  project_with_pred(&mut plan, |plan| {
    let guard = eq_slot(plan, 0, 0)?;
    let c0 = col(plan, 0, INT8_TY)?;
    let one = lit_i8(plan, 1)?;
    let div = compare_or_expr(plan, BinaryOp::Div, one, c0)?;
    let one = lit_i8(plan, 1)?;
    let risky = compare(plan, BinaryOp::Gt, div, one)?;
    and(plan, guard, risky)
  })?;
  assert!(push_predicate_down(&mut plan));
  let PlanNode::Filter {
    input: project_root,
    pred: upper_pred,
  } = plan.node(plan.root).cloned().expect("upper filter")
  else {
    panic!("risky conjunct must remain above project");
  };
  assert_eq!(conj_li(&plan, upper_pred).len(), 1);
  let PlanNode::Project { input: pushed, .. } = plan.node(project_root).cloned().expect("project")
  else {
    panic!("project expected");
  };
  assert!(matches!(plan.node(pushed), Some(PlanNode::Filter { .. })));
  Ok(())
}

#[test]
fn filter_pushdown_cascades_through_project_and_aggregate() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let g0 = col(&mut plan, 0, INT8_TY)?;
  let g1 = col(&mut plan, 1, INT8_TY)?;
  let agg_id = aggregate(
    &mut plan,
    input,
    &[g0, g1],
    Vec::new(),
    &[(AggFunc::Count, None)],
  )?;
  let o0 = col(&mut plan, 0, INT8_TY)?;
  let o1 = col(&mut plan, 1, INT8_TY)?;
  let project_id = project(&mut plan, agg_id, &[o0, o1])?;
  let pred = eq_slot(&mut plan, 0, 7)?;
  let root = filter(&mut plan, project_id, pred)?;
  plan.root = root;

  assert!(push_predicate_down(&mut plan));
  // Root becomes the updated project; filter sits below both project and agg.
  let PlanNode::Project {
    input: agg_root, ..
  } = plan.node(plan.root).cloned().expect("project")
  else {
    panic!("root project expected");
  };
  let PlanNode::Aggregate(agg) = plan.node(agg_root).cloned().expect("aggregate") else {
    panic!("aggregate expected");
  };
  let PlanNode::Filter {
    input: scan_id,
    pred: pushed_pred,
  } = plan
    .node(agg.input)
    .cloned()
    .expect("filter under aggregate")
  else {
    panic!("filter must cascade under aggregate");
  };
  assert_eq!(slots_of(&plan, pushed_pred), vec![0]);
  assert!(matches!(plan.node(scan_id), Some(PlanNode::Scan(_))));
  Ok(())
}
