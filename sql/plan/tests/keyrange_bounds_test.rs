//! Regression coverage for range ordering, merging and literal overflow.

use anydb_base::{KeyBound, KeyRange, SqlType};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  BoundValue, ExprTy, PlanIr, Slot,
  opt::{intersect_list, literal_key_bytes, normalize, prune_scan},
};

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

fn range(begin: KeyBound, end: KeyBound) -> KeyRange {
  KeyRange::with_bound(begin, end)
}

#[test]
fn lower_bounds_compare_key_bytes_before_inclusivity() {
  let left = range(
    KeyBound::Excluded(b"a".to_vec()),
    KeyBound::Excluded(b"c".to_vec()),
  );
  let right = range(
    KeyBound::Included(b"b".to_vec()),
    KeyBound::Excluded(b"d".to_vec()),
  );
  let merged = normalize(vec![right, left]);
  assert_eq!(merged.len(), 1);
  assert_eq!(merged[0].begin, KeyBound::Excluded(b"a".to_vec()));
  assert_eq!(merged[0].end, KeyBound::Excluded(b"d".to_vec()));
}

#[test]
fn intersect_list_merges_sorted_ranges_linearly() {
  let left = [
    range(
      KeyBound::Included(b"a".to_vec()),
      KeyBound::Excluded(b"c".to_vec()),
    ),
    range(
      KeyBound::Included(b"e".to_vec()),
      KeyBound::Excluded(b"g".to_vec()),
    ),
  ];
  let right = [range(
    KeyBound::Included(b"b".to_vec()),
    KeyBound::Excluded(b"f".to_vec()),
  )];
  assert_eq!(
    intersect_list(&left, &right),
    vec![
      range(
        KeyBound::Included(b"b".to_vec()),
        KeyBound::Excluded(b"c".to_vec())
      ),
      range(
        KeyBound::Included(b"e".to_vec()),
        KeyBound::Excluded(b"f".to_vec())
      ),
    ]
  );
}

#[test]
fn non_sargable_and_branch_keeps_the_filter_marked() {
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Int8);
  let five = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8);
  let sargable = compare(&mut plan, BinaryOp::Eq, col, five);
  let one = expr(&mut plan, ExprNode::Int8(1), SqlType::Int8);
  let sum = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: col,
      right: one,
    },
    SqlType::Int8,
  );
  let non_sargable = compare(&mut plan, BinaryOp::Gt, sum, one);
  let pred = expr(
    &mut plan,
    ExprNode::And(sargable, non_sargable),
    SqlType::Bool,
  );
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(!pruned.full, "a lost conjunct must keep the filter");
  assert_eq!(pruned.range_li.len(), 1);
}

#[test]
fn like_prefix_is_exact_only_for_a_trailing_percent() {
  for (pattern, expected) in [("abc%", true), ("abc", false), ("ab_c%", false)] {
    let mut plan = PlanIr::new();
    let col = column(&mut plan, SqlType::Text);
    let literal = expr(&mut plan, ExprNode::Text(pattern), SqlType::Text);
    let pred = compare(&mut plan, BinaryOp::Like, col, literal);
    let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
    assert_eq!(pruned.full, expected, "pattern {pattern}");
  }
}

#[test]
fn text_literal_parameter_bounds_the_key_range() {
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Text);
  let slot = plan
    .push_slot(Slot::Literal(BoundValue::Text(String::from("abc"))))
    .expect("literal slot");
  let literal = expr(&mut plan, ExprNode::Param(slot), SqlType::Text);
  let pred = compare(&mut plan, BinaryOp::Eq, col, literal);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(pruned.full);
  let expected = literal_key_bytes(&plan.as_ref(), SqlType::Text, literal).expect("bound bytes");
  assert_eq!(pruned.range_li[0].begin.as_key(), Some(expected.as_slice()));
}

#[test]
fn narrowing_cast_and_out_of_width_literal_stay_unpruned() {
  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Int1);
  let wide = expr(&mut plan, ExprNode::Int4(300), SqlType::Int4);
  let cast = expr(
    &mut plan,
    ExprNode::Cast {
      arg: wide,
      to: SqlType::Int1,
      type_mod: -1,
    },
    SqlType::Int1,
  );
  let pred = compare(&mut plan, BinaryOp::Eq, col, cast);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(!pruned.full);
  assert_eq!(pruned.range_li, vec![KeyRange::all()]);

  let mut plan = PlanIr::new();
  let col = column(&mut plan, SqlType::Int1);
  let wide = expr(&mut plan, ExprNode::Int4(300), SqlType::Int4);
  let pred = compare(&mut plan, BinaryOp::Eq, col, wide);
  let pruned = prune_scan(&plan.as_ref(), Some(pred), 0, None).expect("prune");
  assert!(!pruned.full);
  assert_eq!(pruned.range_li, vec![KeyRange::all()]);
}
