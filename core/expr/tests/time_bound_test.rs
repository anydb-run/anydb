//! Floating second limits and the exact `24:00:00` end-of-day reading.

use anydb_base::{Datum, MICRO_PER_DAY, OwnedDatum, SqlType};
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};

/// Seconds whose rounded microsecond value is exactly `2^63`.
const SEC_AT_I64_EDGE: f64 = 9_223_372_036_854.775;
/// The first value past `i64::MAX`, which `i64::MAX as f64` rounds up to.
const I64_EDGE: f64 = 9_223_372_036_854_775_808.0;

fn eval(node_li: &[ExprNode], arg_li: &[ExprId], root: ExprId) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn call(id: FuncId, arg_len: u32) -> ExprNode {
  ExprNode::FuncCall {
    id,
    arg_li: 0..arg_len,
  }
}

fn cast(index: u32, to: SqlType) -> ExprNode {
  ExprNode::Cast {
    arg: ExprId(index),
    to,
    type_mod: -1,
  }
}

#[test]
fn to_timestamp_rejects_float_second_at_i64_edge() {
  assert_eq!((SEC_AT_I64_EDGE * 1_000_000.0).round(), I64_EDGE);
  let node_li = [
    ExprNode::Float8(SEC_AT_I64_EDGE),
    call(FuncId::ToTimestamp, 1),
  ];
  assert!(matches!(
    eval(&node_li, &[ExprId(0)], ExprId(1)),
    Err(Error::NumericOutOfRange(_))
  ));
}

#[test]
fn make_interval_rejects_float_second_at_i64_edge() {
  let node_li = [
    ExprNode::Int4(0),
    ExprNode::Int4(0),
    ExprNode::Int4(0),
    ExprNode::Int4(0),
    ExprNode::Int4(0),
    ExprNode::Int4(0),
    ExprNode::Float8(SEC_AT_I64_EDGE),
    call(FuncId::MakeInterval, 7),
  ];
  let arg_li = [
    ExprId(0),
    ExprId(1),
    ExprId(2),
    ExprId(3),
    ExprId(4),
    ExprId(5),
    ExprId(6),
  ];
  assert!(matches!(
    eval(&node_li, &arg_li, ExprId(7)),
    Err(Error::NumericOutOfRange(_))
  ));
}

#[test]
fn time_cast_accepts_exact_end_of_day_text() {
  let time_li = [ExprNode::Text("24:00:00"), cast(0, SqlType::Time)];
  assert_eq!(
    eval(&time_li, &[], ExprId(1))
      .expect("time 24:00:00")
      .as_datum(),
    Datum::Time(MICRO_PER_DAY)
  );

  let timetz_li = [ExprNode::Text("24:00:00+01:00"), cast(0, SqlType::TimeTz)];
  assert_eq!(
    eval(&timetz_li, &[], ExprId(1))
      .expect("timetz 24:00:00+01:00")
      .as_datum(),
    Datum::TimeTz(MICRO_PER_DAY, 3_600)
  );
}

#[test]
fn to_char_renders_end_of_day_as_hour_24() {
  let node_li = [
    ExprNode::Text("24:00:00"),
    cast(0, SqlType::Time),
    ExprNode::Text("HH24:MI:SS.US"),
    call(FuncId::ToChar, 2),
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(1), ExprId(2)]);
  let ctx = EvalCtx::new(&[], &[]);
  assert_eq!(
    eval_row(&ir, ExprId(3), &ctx).expect("to_char").as_text(),
    Some("24:00:00.000000")
  );
}
