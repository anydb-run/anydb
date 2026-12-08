//! Date arithmetic range guards and unsigned shift folding.

use anydb_base::{Datum, OwnedDatum, SqlInterval};
use anydb_expr::{BinaryOp, Error, EvalCtx, ExprId, ExprIr, ExprNode, eval_row};
use jiff::Timestamp;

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
fn timestamp_interval_shift_rejects_out_of_range_span() {
  let stamp = Datum::Timestamp(Timestamp::from_microsecond(0).expect("epoch timestamp"));
  let interval_li = [
    SqlInterval {
      month: 300_000,
      day: 0,
      micro: 0,
    },
    SqlInterval {
      month: -300_000,
      day: 0,
      micro: 0,
    },
    SqlInterval {
      month: 0,
      day: 10_000_000,
      micro: 0,
    },
    SqlInterval {
      month: 0,
      day: -10_000_000,
      micro: 0,
    },
    SqlInterval {
      month: 0,
      day: 0,
      micro: i64::MAX,
    },
    SqlInterval {
      month: 0,
      day: 0,
      micro: i64::MIN + 1,
    },
  ];
  for interval in interval_li {
    for op in [BinaryOp::Add, BinaryOp::Sub] {
      let node_li = [
        ExprNode::Column(0),
        ExprNode::Column(1),
        binary(op, ExprId(0), ExprId(1)),
      ];
      let col_li = [stamp, Datum::Interval(interval)];
      let result = eval(&node_li, ExprId(2), &col_li);
      assert!(
        matches!(result, Err(Error::NumericOutOfRange("timestamp"))),
        "{op:?} {interval:?}"
      );
    }
  }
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
    Datum::Uint128((1_u128 << 127).into())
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
    Datum::Uint128(1_u128.into())
  );
}

#[test]
fn cross_width_shift_fold_keeps_left_width() {
  // Folding and evaluation must agree on the left operand width, not the
  // wider operand width.
  let case_li = [
    (
      ExprNode::Int2(1),
      ExprNode::Int4(15),
      Datum::Int2(-32_768),
      -32_768,
    ),
    (ExprNode::Uint1(1), ExprNode::Uint4(8), Datum::Uint1(0), 0),
    (ExprNode::Int2(-1), ExprNode::Int4(1), Datum::Int2(-2), -2),
  ];
  for (left, right, expected, folded) in case_li {
    let node_li = [left, right, binary(BinaryOp::Shl, ExprId(0), ExprId(1))];
    let ir = ExprIr::from_node_li(&node_li);
    assert_eq!(ir.fold_i64(ExprId(2)), Some(folded));
    assert_eq!(
      eval(&node_li, ExprId(2), &[])
        .expect("shift evaluates")
        .as_datum(),
      expected
    );
  }
}

#[test]
fn uint128_shift_count_above_i128_max_clamps() {
  let node_li = [
    ExprNode::Uint1(1),
    ExprNode::Uint128(u128::MAX.into()),
    binary(BinaryOp::Shl, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&node_li, ExprId(2), &[])
      .expect("uint1 shl uint128::MAX")
      .as_datum(),
    Datum::Uint1(0)
  );

  let node_li = [
    ExprNode::Int4(-1),
    ExprNode::Uint128(u128::MAX.into()),
    binary(BinaryOp::Shr, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval(&node_li, ExprId(2), &[])
      .expect("int4 shr uint128::MAX")
      .as_datum(),
    Datum::Int4(-1)
  );
}
