//! r4d1c regressions: `NULL` literals never prune a scan and extreme integer
//! encodings keep finite, scope-clamped key ranges that statistics can sample.

use anydb_base::{CompactU128, KeyBound, KeyRange, ScopeId, SqlType, strinc};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  ExprTy, PlanIr,
  opt::{literal_key_bytes, prune_scan, scope_prefix},
};

fn expr(plan: &mut PlanIr, node: ExprNode, sql_type: SqlType) -> ExprId {
  plan
    .push_expr(
      node,
      ExprTy {
        sql_type,
        nullable: true,
      },
    )
    .expect("expression")
}

fn compare(plan: &mut PlanIr, op: BinaryOp, left: ExprId, right: ExprId) -> ExprId {
  expr(plan, ExprNode::Binary { op, left, right }, SqlType::Bool)
}

fn column(plan: &mut PlanIr, sql_type: SqlType) -> ExprId {
  expr(plan, ExprNode::Column(0), sql_type)
}

#[test]
fn null_literal_comparisons_never_prune() {
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Int8);
  let null = expr(&mut plan, ExprNode::Null, SqlType::Int8);
  for op in [BinaryOp::Eq, BinaryOp::Lt, BinaryOp::Ge] {
    let pred = compare(&mut plan, op, col, null);
    let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
    assert!(
      !pruned.full,
      "op {op:?} claimed a NULL comparison as SARGable"
    );
    assert_eq!(pruned.range_li, vec![KeyRange::all()]);
  }
}

#[test]
fn extreme_integer_equality_ranges_stay_finite_and_clamped() {
  let scope = ScopeId::new(7);
  let prefix = scope_prefix(scope);
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Int8);
  for literal in [i64::MIN, i64::MAX, 0_i64] {
    let bound = expr(&mut plan, ExprNode::Int8(literal), SqlType::Int8);
    let pred = compare(&mut plan, BinaryOp::Eq, col, bound);
    let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, Some(scope)).expect("prune");
    assert!(pruned.full, "literal {literal} is fully SARGable");
    assert_eq!(pruned.range_li.len(), 1);
    let range = &pruned.range_li[0];
    assert!(
      !range.is_empty(),
      "literal {literal} must keep a live range"
    );
    // The eq range starts exactly at the scope-scoped encoded key.
    let mut begin = prefix.clone();
    begin.extend_from_slice(&literal_key_bytes(&plan.as_ref(), SqlType::Int8, bound).expect("key"));
    // The upper end is a finite excluded successor, never unbounded.
    let successor = strinc(&begin).expect("finite successor");
    assert!(successor.as_slice() > begin.as_slice());
    assert_eq!(range.begin, KeyBound::Included(begin.clone()));
    assert_eq!(range.end, KeyBound::Excluded(successor));
  }
}

#[test]
fn uint128_max_equality_range_keeps_a_finite_bound() {
  // `u128::MAX` encodes as an all-`0xFF` tail; the datum tag in front keeps a
  // finite `strinc` successor, so the range must not degrade to unbounded.
  let scope = ScopeId::new(1);
  let prefix = scope_prefix(scope);
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Uint128);
  let bound = expr(
    &mut plan,
    ExprNode::Uint128(CompactU128::new(u128::MAX)),
    SqlType::Uint128,
  );
  let pred = compare(&mut plan, BinaryOp::Eq, col, bound);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, Some(scope)).expect("prune");
  assert!(pruned.full);
  let range = &pruned.range_li[0];
  assert!(!range.is_empty());
  assert!(
    matches!(range.end, KeyBound::Excluded(_)),
    "end={:?}",
    range.end
  );
  assert!(
    matches!(&range.end, KeyBound::Excluded(end) if end.starts_with(&prefix)),
    "end={:?}",
    range.end
  );
}

#[test]
fn greater_than_the_max_value_starts_above_the_whole_key_domain() {
  // Every `int8` row key starts with the int datum tag, and the successor of
  // the maximal encoded key sorts above that domain, so `> i64::MAX` keeps a
  // range that no row of the scan can enter.
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Int8);
  let bound = expr(&mut plan, ExprNode::Int8(i64::MAX), SqlType::Int8);
  let key = literal_key_bytes(&plan.as_ref(), SqlType::Int8, bound).expect("key");
  let successor = strinc(&key).expect("finite successor");
  let pred = compare(&mut plan, BinaryOp::Gt, col, bound);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(pruned.full);
  assert!(key.as_slice() < successor.as_slice());
  assert_eq!(
    pruned.range_li,
    vec![KeyRange::with_bound(
      KeyBound::Included(successor),
      KeyBound::Unbounded
    )]
  );
}

#[test]
fn empty_text_equality_range_stays_finite() {
  let scope = ScopeId::new(3);
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Text);
  let bound = expr(&mut plan, ExprNode::Text(""), SqlType::Text);
  let pred = compare(&mut plan, BinaryOp::Eq, col, bound);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, Some(scope)).expect("prune");
  assert!(pruned.full);
  let range = &pruned.range_li[0];
  assert!(!range.is_empty());
  assert!(
    matches!(range.end, KeyBound::Excluded(_)),
    "end={:?}",
    range.end
  );
}
