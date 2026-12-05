//! Date arithmetic range guards and unsigned shift folding.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{BinaryOp, Error, EvalCtx, ExprId, ExprIr, ExprNode, eval_row};

fn eval(node_li: &[ExprNode], root: ExprId, col_li: &[Datum<'_>]) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::from_node_li(node_li);
  let ctx = EvalCtx::new(col_li, &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn binary(op: BinaryOp, left: ExprId, right: ExprId) -> ExprNode {
  ExprNode::Binary { op, left, right }
}

#[test]
fn date_integer_arithmetic_rejects_i128_overflow() {
  let case_li = [
    (BinaryOp::Add, 0_i32, i128::MIN),
    (BinaryOp::Add, 1, i128::MAX),
    (BinaryOp::Add, -1, i128::MIN),
    (BinaryOp::Sub, 0, i128::MIN),
    (BinaryOp::Sub, 0, i128::MAX),
    (BinaryOp::Sub, 1, i128::MAX),
  ];
  for (op, day, delta) in case_li {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Int128(delta.into()),
      binary(op, ExprId(0), ExprId(1)),
    ];
    let col_li = [Datum::Date(day)];
    let result = eval(&node_li, ExprId(2), &col_li);
    assert!(
      matches!(result, Err(Error::NumericOutOfRange("date"))),
      "{op:?}(Date({day}), {delta})"
    );
  }
}

#[test]
fn date_integer_arithmetic_in_range() {
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(3),
    binary(BinaryOp::Add, ExprId(0), ExprId(1)),
  ];
  let col_li = [Datum::Date(10)];
  assert_eq!(
    eval(&node_li, ExprId(2), &col_li)
      .expect("date + int")
      .as_datum(),
    Datum::Date(13)
  );

  let node_li = [
    ExprNode::Int4(3),
    ExprNode::Column(0),
    binary(BinaryOp::Add, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&node_li, ExprId(2), &col_li)
      .expect("int + date")
      .as_datum(),
    Datum::Date(13)
  );

  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(3),
    binary(BinaryOp::Sub, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&node_li, ExprId(2), &col_li)
      .expect("date - int")
      .as_datum(),
    Datum::Date(7)
  );
}

#[test]
fn unsigned_shift_fold_truncation_matches_eval() {
  let shift = [
    ExprNode::Uint128(1.into()),
    ExprNode::Int4(127),
    binary(BinaryOp::Shl, ExprId(0), ExprId(1)),
  ];
  let ir = ExprIr::from_node_li(&shift);
  assert!(ir.fold_i64(ExprId(2)).is_none());
  assert_eq!(
    eval(&shift, ExprId(2), &[])
      .expect("uint128 shl")
      .as_datum(),
    Datum::Uint128(1_u128 << 127)
  );

  // A surrounding right shift must not fold the wrapped intermediate to `-1`.
  let round_trip = [
    ExprNode::Uint128(1.into()),
    ExprNode::Int4(127),
    binary(BinaryOp::Shl, ExprId(0), ExprId(1)),
    ExprNode::Int4(127),
    binary(BinaryOp::Shr, ExprId(2), ExprId(3)),
  ];
  let ir = ExprIr::from_node_li(&round_trip);
  assert!(ir.fold_i64(ExprId(4)).is_none());
  assert_eq!(
    eval(&round_trip, ExprId(4), &[])
      .expect("uint128 shl/shr")
      .as_datum(),
    Datum::Uint128(1)
  );
}
