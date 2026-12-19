//! r9p1 regressions: integer primary-key ranges advance typed logical values
//! instead of truncating tagged keys through `strinc`.

use anydb_base::{KeyBound, KeyRange, ScopeId, SqlType};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  ExprTy, PlanIr,
  opt::{literal_key_bytes, prune_scan, scope_prefix, scope_range},
};
use anydb_tuple::INT_TAG;

fn expr(plan: &mut PlanIr, node: ExprNode, sql_type: SqlType) -> ExprId {
  plan
    .push_expr(
      node,
      ExprTy {
        sql_type,
        nullable: false,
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

fn encoded_i64(plan: &mut PlanIr, value: i64) -> (ExprId, Vec<u8>) {
  let literal = expr(plan, ExprNode::Int8(value), SqlType::Int8);
  let key = literal_key_bytes(&plan.as_ref(), SqlType::Int8, literal).expect("encoded key");
  (literal, key)
}

#[test]
fn le_boundary_uses_the_next_encoded_value() {
  for value in [255_i64, 511, -257] {
    let mut plan = PlanIr::new();
    let col = column(&mut plan, SqlType::Int8);
    let (literal, key) = encoded_i64(&mut plan, value);
    let next_literal = expr(&mut plan, ExprNode::Int8(value + 1), SqlType::Int8);
    let next = literal_key_bytes(&plan.as_ref(), SqlType::Int8, next_literal).expect("next key");
    assert_eq!(key.first(), Some(&INT_TAG));
    assert_eq!(key.len(), 9, "value {value}");
    assert_eq!(
      next.len(),
      9,
      "value {value}: upper bound must not truncate"
    );
    let pred = compare(&mut plan, BinaryOp::Le, col, literal);
    let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
    assert!(pruned.full);
    assert_eq!(
      pruned.range_li,
      vec![KeyRange::with_bound(
        KeyBound::Unbounded,
        KeyBound::Excluded(next),
      )],
      "value {value}"
    );
  }
}

#[test]
fn le_max_folds_to_the_full_scope() {
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Int8);
  let (literal, _) = encoded_i64(&mut plan, i64::MAX);
  let pred = compare(&mut plan, BinaryOp::Le, col, literal);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(pruned.full);
  assert_eq!(pruned.range_li, vec![KeyRange::all()]);

  let scope = ScopeId::new(9);
  let prefix = scope_prefix(scope);
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Int8);
  let (literal, _) = encoded_i64(&mut plan, i64::MAX);
  let pred = compare(&mut plan, BinaryOp::Le, col, literal);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, Some(scope)).expect("prune");
  assert!(pruned.full);
  assert_eq!(pruned.range_li, vec![scope_range(scope)]);
  assert!(
    matches!(&pruned.range_li[0].begin, KeyBound::Included(key) if key == &prefix),
    "begin={:?}",
    pruned.range_li[0].begin
  );
}

#[test]
fn eq_and_gt_at_max_use_unbounded_and_empty_ranges() {
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Int8);
  let (literal, key) = encoded_i64(&mut plan, i64::MAX);
  let pred = compare(&mut plan, BinaryOp::Eq, col, literal);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(pruned.full);
  assert_eq!(
    pruned.range_li,
    vec![KeyRange::with_bound(
      KeyBound::Included(key),
      KeyBound::Unbounded,
    )]
  );

  let pred = compare(&mut plan, BinaryOp::Gt, col, literal);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(pruned.full);
  assert!(pruned.range_li.iter().all(KeyRange::is_empty));
}

#[test]
fn unsigned_boundary_also_advances_in_the_logical_domain() {
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Uint1);
  let max = expr(&mut plan, ExprNode::Uint1(254), SqlType::Uint1);
  let next_literal = expr(&mut plan, ExprNode::Uint1(255), SqlType::Uint1);
  let next = literal_key_bytes(&plan.as_ref(), SqlType::Uint1, next_literal).expect("next key");
  let pred = compare(&mut plan, BinaryOp::Le, col, max);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(pruned.full);
  assert_eq!(
    pruned.range_li,
    vec![KeyRange::with_bound(
      KeyBound::Unbounded,
      KeyBound::Excluded(next),
    )]
  );

  let max = expr(&mut plan, ExprNode::Uint1(255), SqlType::Uint1);
  let pred = compare(&mut plan, BinaryOp::Le, col, max);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(pruned.full);
  assert_eq!(pruned.range_li, vec![KeyRange::all()]);
}
