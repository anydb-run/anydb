//! r20p6 tests: `or_factor` range extraction, pure-function factoring via
//! `anydb_expr`, canonical `O(k log k)` branch equivalence, unified temporal
//! pushdown capability, and cost-aware static `IN` Bloom vs range pruning.

use core::result::Result as StdResult;
use std::error::Error as StdError;

use anydb_base::{ColId, SqlType, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ColumnHint, ExprId, ExprNode, FuncId, UnaryOp};
use anydb_plan::{
  ExprTy, JoinNode, PlanId, PlanIr, PlanNode, ProjectItem, ScanNode, Slot,
  ir::BoundValue,
  opt::{
    PushdownPlan, PushdownSplitter, RuntimeFilterKind, ScanPushdown, SplitterCtx,
    factor_or_predicates,
  },
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::JoinKind;

type TestResult<T = ()> = StdResult<T, Box<dyn StdError>>;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};
const INT4_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int4,
  nullable: true,
};
const INT8_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: true,
};
const TEXT_TY: ExprTy = ExprTy {
  sql_type: SqlType::Text,
  nullable: true,
};
const TS_TY: ExprTy = ExprTy {
  sql_type: SqlType::Timestamp,
  nullable: true,
};

fn push_scan(
  plan: &mut PlanIr,
  table_id: u64,
  col_cnt: u32,
  key_slot: Option<u32>,
  filter: Option<ExprId>,
) -> TestResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for id in 1..=col_cnt {
    plan.col_ref_li.push(ColId::new(id));
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 0,
    col_li: start..end,
    key_slot,
    sys_col_li: Vec::new(),
    filter,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn push_join(plan: &mut PlanIr, left: PlanId, right: PlanId) -> TestResult<PlanId> {
  Ok(plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Cross,
    left,
    right,
    on: None,
  }))?)
}

fn cmp_i32(plan: &mut PlanIr, op: BinaryOp, slot: u32, val: i32) -> TestResult<ExprId> {
  let col = plan.push_expr(ExprNode::Column(slot), INT4_TY)?;
  let lit = plan.push_expr(ExprNode::Int4(val), INT4_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op,
      left: col,
      right: lit,
    },
    BOOL_TY,
  )?)
}

fn is_null_expr(plan: &mut PlanIr, op: UnaryOp, slot: u32) -> TestResult<ExprId> {
  let col = plan.push_expr(ExprNode::Column(slot), INT4_TY)?;
  Ok(plan.push_expr(ExprNode::Unary { op, arg: col }, BOOL_TY)?)
}

fn and(plan: &mut PlanIr, left: ExprId, right: ExprId) -> TestResult<ExprId> {
  Ok(plan.push_expr(ExprNode::And(left, right), BOOL_TY)?)
}

fn or(plan: &mut PlanIr, left: ExprId, right: ExprId) -> TestResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Or(left, right), BOOL_TY)?)
}

fn and_all(plan: &mut PlanIr, li: &[ExprId]) -> TestResult<ExprId> {
  let [first, rest @ ..] = li else {
    return Err("empty conjunct list".into());
  };
  let mut acc = *first;
  for &item in rest {
    acc = and(plan, acc, item)?;
  }
  Ok(acc)
}

fn top_conjunct_cnt(plan: &PlanIr, root: ExprId) -> usize {
  let mut cnt = 0;
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.expr_ir().node(id) {
      Some(ExprNode::And(left, right)) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(_) => cnt += 1,
      None => {}
    }
  }
  cnt
}

fn call_func(plan: &mut PlanIr, id: FuncId, arg_li: &[ExprId], ty: ExprTy) -> TestResult<ExprId> {
  let start = plan.mark_expr_arg();
  for &arg in arg_li {
    plan.push_expr_arg(arg)?;
  }
  let arg_range = plan.expr_arg_range_tail(start)?;
  Ok(plan.push_expr(
    ExprNode::FuncCall {
      id,
      arg_li: arg_range,
    },
    ty,
  )?)
}

fn text_lit(plan: &mut PlanIr, value: &str) -> TestResult<ExprId> {
  let slot = plan.push_slot(Slot::Literal(BoundValue::Text(String::from(value))))?;
  Ok(plan.push_expr(ExprNode::Param(slot), TEXT_TY)?)
}

fn build_in_list(
  plan: &mut PlanIr,
  slot: u32,
  count: i64,
  include_null: bool,
) -> TestResult<ExprId> {
  let mut acc: Option<ExprId> = None;
  for i in 0..count {
    let col = plan.push_expr(ExprNode::Column(slot), INT8_TY)?;
    let val = if include_null && i == count - 1 {
      plan.push_expr(ExprNode::Null, INT8_TY)?
    } else {
      plan.push_expr(ExprNode::Int8(i * 10), INT8_TY)?
    };
    let eq = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: col,
        right: val,
      },
      BOOL_TY,
    )?;
    acc = Some(match acc {
      None => eq,
      Some(prev) => or(plan, prev, eq)?,
    });
  }
  acc.ok_or_else(|| "empty IN list".into())
}

fn split_plan(
  plan: &PlanIr,
  col_hint_li: Vec<ColumnHint>,
  est_row_cnt: Option<u64>,
) -> TestResult<PushdownPlan> {
  let ctx = SplitterCtx {
    col_hint_li,
    est_row_cnt,
    ..SplitterCtx::default()
  };
  Ok(PushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root)?)
}

#[test]
fn or_factor_extracts_single_rel_ranges_between_and_null_checks() -> TestResult {
  let mut plan = PlanIr::new();
  let t1 = push_scan(&mut plan, 1, 2, None, None)?;
  let t2 = push_scan(&mut plan, 2, 2, None, None)?;
  let join = push_join(&mut plan, t1, t2)?;

  // Branch 0: (t1.c0 BETWEEN 10 AND 20) AND (t2.c0 < 5)
  let t1_ge = cmp_i32(&mut plan, BinaryOp::Ge, 0, 10)?;
  let t1_le = cmp_i32(&mut plan, BinaryOp::Le, 0, 20)?;
  let t1_between = and(&mut plan, t1_ge, t1_le)?;
  let t2_lt = cmp_i32(&mut plan, BinaryOp::Lt, 2, 5)?;
  let b0 = and(&mut plan, t1_between, t2_lt)?;

  // Branch 1: (t1.c0 > 100 AND t1.c1 IS NOT NULL) AND (t2.c0 <= 1 OR t2.c1 IS NULL)
  let t1_gt = cmp_i32(&mut plan, BinaryOp::Gt, 0, 100)?;
  let t1_nn = is_null_expr(&mut plan, UnaryOp::IsNotNull, 1)?;
  let t2_le = cmp_i32(&mut plan, BinaryOp::Le, 2, 1)?;
  let t2_nu = is_null_expr(&mut plan, UnaryOp::IsNull, 3)?;
  let t2_disj = or(&mut plan, t2_le, t2_nu)?;
  let b1 = and_all(&mut plan, &[t1_gt, t1_nn, t2_disj])?;

  let pred = or(&mut plan, b0, b1)?;
  let filter = plan.push_node(PlanNode::Filter { input: join, pred })?;
  plan.root = filter;

  assert!(factor_or_predicates(&mut plan));
  let after = match plan.node(filter) {
    Some(PlanNode::Filter { pred, .. }) => *pred,
    _ => return Err("expected filter".into()),
  };
  // Original OR + implied t1 range OR + implied t2 range/null OR.
  assert_eq!(top_conjunct_cnt(&plan, after), 3);
  // Idempotent on second pass.
  assert!(!factor_or_predicates(&mut plan));
  Ok(())
}

#[test]
fn or_factor_accepts_pure_total_funcs_from_expr_capability_table() -> TestResult {
  for func in [FuncId::Lower, FuncId::Upper, FuncId::StartsWith] {
    let mut plan = PlanIr::new();
    let scan = push_scan(&mut plan, 1, 2, None, None)?;

    let build_shared = |p: &mut PlanIr| -> TestResult<ExprId> {
      let col = p.push_expr(ExprNode::Column(0), TEXT_TY)?;
      let lit_arg = text_lit(p, "abc")?;
      let call = if func == FuncId::StartsWith {
        call_func(p, func, &[col, lit_arg], BOOL_TY)?
      } else {
        let folded = call_func(p, func, &[col], TEXT_TY)?;
        p.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Eq,
            left: folded,
            right: lit_arg,
          },
          BOOL_TY,
        )?
      };
      Ok(call)
    };

    let s0 = build_shared(&mut plan)?;
    let s1 = build_shared(&mut plan)?;
    let o0 = cmp_i32(&mut plan, BinaryOp::Gt, 1, 1)?;
    let o1 = cmp_i32(&mut plan, BinaryOp::Lt, 1, 2)?;
    let b0 = and(&mut plan, s0, o0)?;
    let b1 = and(&mut plan, s1, o1)?;
    let pred = or(&mut plan, b0, b1)?;
    let filter = plan.push_node(PlanNode::Filter { input: scan, pred })?;
    plan.root = filter;

    assert!(factor_or_predicates(&mut plan), "{func} should be factored");
    assert!(!factor_or_predicates(&mut plan));
  }
  Ok(())
}

#[test]
fn or_factor_deduplicates_large_permuted_conjunctions_via_canonical_keys() -> TestResult {
  let mut plan = PlanIr::new();
  let t1 = push_scan(&mut plan, 1, 1, None, None)?;
  let t2 = push_scan(&mut plan, 2, 1, None, None)?;
  let join = push_join(&mut plan, t1, t2)?;

  let k = 128_i32;
  let mut b0_t1 = Vec::with_capacity(k as usize);
  let mut b1_t1 = Vec::with_capacity(k as usize);
  for i in 0..k {
    b0_t1.push(cmp_i32(&mut plan, BinaryOp::Ge, 0, i)?);
  }
  for i in (0..k).rev() {
    b1_t1.push(cmp_i32(&mut plan, BinaryOp::Ge, 0, i)?);
  }
  let c0 = and_all(&mut plan, &b0_t1)?;
  let c1 = and_all(&mut plan, &b1_t1)?;
  let t2_a = cmp_i32(&mut plan, BinaryOp::Eq, 1, 1)?;
  let t2_b = cmp_i32(&mut plan, BinaryOp::Eq, 1, 2)?;
  let t1_extra = cmp_i32(&mut plan, BinaryOp::Ge, 0, 999)?;
  let t2_c = cmp_i32(&mut plan, BinaryOp::Eq, 1, 3)?;
  let branch0 = and(&mut plan, c0, t2_a)?;
  let branch1 = and(&mut plan, c1, t2_b)?;
  let branch2 = and(&mut plan, t1_extra, t2_c)?;
  let p01 = or(&mut plan, branch0, branch1)?;
  let pred = or(&mut plan, p01, branch2)?;
  let filter = plan.push_node(PlanNode::Filter { input: join, pred })?;
  plan.root = filter;

  assert!(factor_or_predicates(&mut plan));
  let after = match plan.node(filter) {
    Some(PlanNode::Filter { pred, .. }) => *pred,
    _ => return Err("expected filter".into()),
  };
  // Original OR + implied t1 (c0 and permuted c1 deduped, plus t1_extra) + implied t2 OR.
  assert_eq!(top_conjunct_cnt(&plan, after), 3);
  // Count occurrences of `t1 >= 0`: original branch0 + branch1 + ONE deduped implied branch = 3.
  let mut ge0_cnt = 0usize;
  let mut stack = vec![after];
  while let Some(id) = stack.pop() {
    match plan.expr_ir().node(id) {
      Some(ExprNode::And(l, r) | ExprNode::Or(l, r)) => {
        stack.push(*l);
        stack.push(*r);
      }
      Some(ExprNode::Binary {
        op: BinaryOp::Ge,
        right,
        ..
      }) if matches!(plan.expr_ir().node(*right), Some(ExprNode::Int4(0))) => {
        ge0_cnt += 1;
      }
      _ => {}
    }
  }
  assert_eq!(
    ge0_cnt, 3,
    "permuted 128-conjunct branch must be deduplicated"
  );
  // Second pass confirms canonical-key matching recognizes the implied ORs.
  assert!(!factor_or_predicates(&mut plan));
  Ok(())
}

#[test]
fn splitter_pushes_temporal_ts_projection_and_rejects_bad_unit_via_anydb_expr() -> TestResult {
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 1, 1, None, None)?;
  let unit = plan.push_expr(ExprNode::Text("hour"), TEXT_TY)?;
  let col = plan.push_expr(ExprNode::Column(0), TS_TY)?;
  let trunc = call_func(&mut plan, FuncId::DateTruncTs, &[unit, col], TS_TY)?;
  plan.project_item_li.push(ProjectItem {
    expr: trunc,
    name_id: 0,
  });
  let proj = plan.push_node(PlanNode::Project {
    input: scan,
    item_li: 0..1,
  })?;
  plan.root = proj;

  let ok = split_plan(&plan, vec![ColumnHint::new(SqlType::Timestamp)], None)?;
  assert!(ok.has_exec(|e| matches!(e, ScanPushdown::Projection { .. })));

  let mut bad = PlanIr::new();
  let scan = push_scan(&mut bad, 1, 1, None, None)?;
  let unit = bad.push_expr(ExprNode::Text("month"), TEXT_TY)?;
  let col = bad.push_expr(ExprNode::Column(0), TS_TY)?;
  let trunc = call_func(&mut bad, FuncId::DateTruncTs, &[unit, col], TS_TY)?;
  bad.project_item_li.push(ProjectItem {
    expr: trunc,
    name_id: 0,
  });
  let proj = bad.push_node(PlanNode::Project {
    input: scan,
    item_li: 0..1,
  })?;
  bad.root = proj;

  let rejected = split_plan(&bad, vec![ColumnHint::new(SqlType::Timestamp)], None)?;
  assert!(!rejected.has_exec(|e| matches!(e, ScanPushdown::Projection { .. })));
  Ok(())
}

#[test]
fn static_in_hint_follows_or_chain_limit_and_estimated_cardinality() -> TestResult {
  let hint_li = vec![
    ColumnHint::new(SqlType::Int8),
    ColumnHint::new(SqlType::Int8),
  ];

  // Non-key IN list: 127 stays without Bloom; 128 crosses OR_CHAIN_LIMIT -> Bloom.
  let mut p127 = PlanIr::new();
  let f127 = build_in_list(&mut p127, 1, 127, false)?;
  p127.root = push_scan(&mut p127, 1, 2, Some(0), Some(f127))?;
  let res127 = split_plan(&p127, hint_li.clone(), None)?;
  assert!(res127.runtime_filter.is_none());

  let mut p128 = PlanIr::new();
  let f128 = build_in_list(&mut p128, 1, 128, false)?;
  p128.root = push_scan(&mut p128, 1, 2, Some(0), Some(f128))?;
  let res128 = split_plan(&p128, hint_li.clone(), None)?;
  let rf128 = res128
    .runtime_filter
    .as_ref()
    .expect("128-item IN list must push runtime filter");
  assert_eq!(rf128.kind, RuntimeFilterKind::StaticIn);
  assert_eq!(rf128.build_row_cnt, 128);
  assert!(rf128.filter.is_some());

  // PK IN list with 64 ranges: large table keeps discrete range pruning,
  // small estimated cardinality switches to Bloom pushdown.
  let mut p64 = PlanIr::new();
  let f64 = build_in_list(&mut p64, 0, 64, false)?;
  p64.root = push_scan(&mut p64, 1, 2, Some(0), Some(f64))?;
  let big = split_plan(&p64, hint_li.clone(), Some(1_000_000))?;
  assert_eq!(big.range_li.len(), 64);
  assert!(big.runtime_filter.is_none());

  let small = split_plan(&p64, hint_li.clone(), Some(100))?;
  let rf_small = small
    .runtime_filter
    .as_ref()
    .expect("small table PK IN list switches to Bloom pushdown");
  assert_eq!(rf_small.kind, RuntimeFilterKind::StaticIn);
  assert_eq!(rf_small.build_row_cnt, 64);
  assert!(rf_small.filter.is_some());

  let unknown = split_plan(&p64, hint_li.clone(), None)?;
  assert_eq!(unknown.range_li.len(), 64);
  assert!(unknown.runtime_filter.is_none());

  // IN list containing NULL never emits a Bloom hint.
  let mut pnull = PlanIr::new();
  let fnull = build_in_list(&mut pnull, 1, 128, true)?;
  pnull.root = push_scan(&mut pnull, 1, 2, Some(0), Some(fnull))?;
  let res_null = split_plan(&pnull, hint_li, None)?;
  assert!(res_null.runtime_filter.is_none());
  Ok(())
}
