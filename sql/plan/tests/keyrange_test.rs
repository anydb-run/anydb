//! Regression coverage for memcomparable key-range derivation.

use std::borrow::Cow;

use anydb_base::{SqlType, strinc};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  ExprTy, PlanIr,
  opt::{literal_key_bytes, prune_scan},
};
use anydb_tuple::{INT_TAG, KeyDatum, UINT_TAG, encode_key};

fn expr(plan: &mut PlanIr, node: ExprNode, sql_type: SqlType, nullable: bool) -> ExprId {
  plan
    .push_expr(node, ExprTy { sql_type, nullable })
    .expect("expression")
}

fn compare(plan: &mut PlanIr, op: BinaryOp, left: ExprId, right: ExprId) -> ExprId {
  expr(
    plan,
    ExprNode::Binary { op, left, right },
    SqlType::Bool,
    true,
  )
}

fn encoded(datum: KeyDatum<'_>) -> Vec<u8> {
  let mut out = Vec::new();
  encode_key(&datum, &mut out).expect("key encoding");
  out
}

#[test]
fn closed_point_range_is_not_empty() {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8, false);
  let five = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8, false);
  let ge = compare(&mut plan, BinaryOp::Ge, col, five);
  let le = compare(&mut plan, BinaryOp::Le, col, five);
  let pred = expr(&mut plan, ExprNode::And(ge, le), SqlType::Bool, true);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(pruned.full);
  assert_eq!(pruned.range_li.len(), 1);
  assert!(!pruned.range_li[0].is_empty());
}

#[test]
fn like_prefix_upper_bound_includes_longer_matches() {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Text, false);
  let pattern = expr(&mut plan, ExprNode::Text("abc%"), SqlType::Text, false);
  let pred = compare(&mut plan, BinaryOp::Like, col, pattern);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  let range = pruned.range_li.first().expect("range");
  let longer = encoded(KeyDatum::Bytea(Cow::Borrowed(b"abcd")));
  assert!(
    range.contains(&longer),
    "prefix range must admit longer matches"
  );
  let end = range.end.as_key().expect("bounded end");
  assert!(strinc(b"abc").is_some_and(|next| !end.is_empty() && next.len() <= end.len()));
}

#[test]
fn le_uses_a_prefix_exclusive_upper_bound() {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8, false);
  let ten = expr(&mut plan, ExprNode::Int8(10), SqlType::Int8, false);
  let pred = compare(&mut plan, BinaryOp::Le, col, ten);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  let range = pruned.range_li.first().expect("range");
  let mut composite = Vec::new();
  encode_key(&KeyDatum::Int(10), &mut composite).expect("first key part");
  encode_key(&KeyDatum::Int(5), &mut composite).expect("second key part");
  assert!(
    range.contains(&composite),
    "a composite key starting with the bound must stay inside the range"
  );
}

#[test]
fn bool_and_wide_integers_use_index_tags() {
  let mut plan = PlanIr::new();
  let flag = expr(&mut plan, ExprNode::Column(0), SqlType::Bool, false);
  let truth = expr(&mut plan, ExprNode::Bool(true), SqlType::Bool, false);
  let pred = compare(&mut plan, BinaryOp::Eq, flag, truth);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  let begin = pruned.range_li[0].begin.as_key().expect("begin");
  assert_eq!(begin.first(), Some(&INT_TAG));
  assert_ne!(begin.first(), Some(&UINT_TAG));

  let mut plan = PlanIr::new();
  let wide = expr(&mut plan, ExprNode::Column(0), SqlType::Int128, false);
  let value = expr(
    &mut plan,
    ExprNode::Int128((1).into()),
    SqlType::Int128,
    false,
  );
  let pred = compare(&mut plan, BinaryOp::Eq, wide, value);
  let expected = literal_key_bytes(&plan.as_ref(), SqlType::Int128, value).expect("encoded");
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert_eq!(pruned.range_li[0].begin.as_key(), Some(expected.as_slice()));
}

#[test]
fn cast_that_changes_the_type_is_not_peeled() {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8, false);
  let text = expr(&mut plan, ExprNode::Text("5"), SqlType::Text, false);
  let cast = expr(
    &mut plan,
    ExprNode::Cast {
      arg: text,
      to: SqlType::Int8,
      type_mod: -1,
    },
    SqlType::Int8,
    false,
  );
  let pred = compare(&mut plan, BinaryOp::Eq, col, cast);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  // The cast reinterprets the bytes, so the predicate stays unpruned.
  assert!(!pruned.full);
  assert_eq!(pruned.range_li.len(), 1);
}
