//! r4d1c regressions: `NULL` literals never prune a scan and extreme integer
//! encodings keep finite key ranges that statistics can sample.

use anydb_base::{CompactU128, KeyBound, KeyRange};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  ExprTy, PlanIr,
  opt::{literal_key_bytes, prune_scan},
};
use anydb_spi_type::SqlType;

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
    let pruned = prune_scan(&plan.as_ref(), Some(pred), 0).expect("prune");
    assert!(
      !pruned.full,
      "op {op:?} claimed a NULL comparison as SARGable"
    );
    assert_eq!(pruned.range_li, vec![KeyRange::all()]);
  }
}

#[test]
fn extreme_integer_equality_ranges_stay_finite() {
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Int8);
  for literal in [i64::MIN, i64::MAX, 0_i64] {
    let bound = expr(&mut plan, ExprNode::Int8(literal), SqlType::Int8);
    let pred = compare(&mut plan, BinaryOp::Eq, col, bound);
    let pruned = prune_scan(&plan.as_ref(), Some(pred), 0).expect("prune");
    assert!(pruned.full, "literal {literal} is fully SARGable");
    assert_eq!(pruned.range_li.len(), 1);
    let range = &pruned.range_li[0];
    assert!(
      !range.is_empty(),
      "literal {literal} must keep a live range"
    );
    let begin = literal_key_bytes(&plan.as_ref(), SqlType::Int8, bound).expect("key");
    // The upper end is the next logical value, never a truncated key.
    assert_eq!(range.begin, KeyBound::Included(begin));
    if literal == i64::MAX {
      assert_eq!(range.end, KeyBound::Unbounded);
    } else {
      let next = expr(&mut plan, ExprNode::Int8(literal + 1), SqlType::Int8);
      let end = literal_key_bytes(&plan.as_ref(), SqlType::Int8, next).expect("next key");
      assert_eq!(range.end, KeyBound::Excluded(end));
    }
  }
}

#[test]
fn uint128_max_equality_range_keeps_a_finite_bound() {
  // `u128::MAX` encodes as an all-`0xFF` tail; the datum tag in front keeps a
  // finite `prefix_end` successor, so the range must not degrade to unbounded.
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Uint128);
  let bound = expr(
    &mut plan,
    ExprNode::Uint128(CompactU128::new(u128::MAX)),
    SqlType::Uint128,
  );
  let pred = compare(&mut plan, BinaryOp::Eq, col, bound);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0).expect("prune");
  assert!(pruned.full);
  let range = &pruned.range_li[0];
  assert!(!range.is_empty());
  assert!(
    matches!(range.end, KeyBound::Excluded(_)),
    "end={:?}",
    range.end
  );
}

#[test]
fn greater_than_the_max_value_is_empty() {
  // No int8 row exceeds `i64::MAX`, so the logical interval is empty instead
  // of a truncated tagged-key successor.
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Int8);
  let bound = expr(&mut plan, ExprNode::Int8(i64::MAX), SqlType::Int8);
  let pred = compare(&mut plan, BinaryOp::Gt, col, bound);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0).expect("prune");
  assert!(pruned.full);
  assert!(pruned.range_li.iter().all(KeyRange::is_empty));
}

#[test]
fn empty_text_equality_range_stays_finite() {
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Text);
  let bound = expr(&mut plan, ExprNode::Text(""), SqlType::Text);
  let pred = compare(&mut plan, BinaryOp::Eq, col, bound);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0).expect("prune");
  assert!(pruned.full);
  let range = &pruned.range_li[0];
  assert!(!range.is_empty());
  assert!(
    matches!(range.end, KeyBound::Excluded(_)),
    "end={:?}",
    range.end
  );
}
