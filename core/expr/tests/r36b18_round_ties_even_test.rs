//! Regression test for `r36b18`: `round(float8)` must follow IEEE 754
//! round-half-to-even (matching PostgreSQL 19 `dround` and TiKV `round_real`).

use anydb_base::Datum;
use anydb_expr::{EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};

fn eval_round_f64(value: f64) -> f64 {
  let col_li = [Datum::Float8(value)];
  let ctx = EvalCtx::new(&col_li, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::Round,
      arg_li: 0..1,
    },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0)]);
  match eval_row(&ir, ExprId(1), &ctx).expect("round(float8) succeeds") {
    Datum::Float8(out) => out,
    other => panic!("expected Float8, got {other:?}"),
  }
}

#[test]
fn r36b18_round_float8_uses_ties_to_even() {
  assert_eq!(eval_round_f64(0.5), 0.0);
  assert_eq!(eval_round_f64(1.5), 2.0);
  assert_eq!(eval_round_f64(2.5), 2.0);
  assert_eq!(eval_round_f64(-0.5), -0.0);
  assert!(eval_round_f64(-0.5).is_sign_negative());
  assert_eq!(eval_round_f64(-2.5), -2.0);
  assert!(eval_round_f64(-0.0).is_sign_negative());
  assert!(eval_round_f64(f64::NAN).is_nan());
  assert_eq!(eval_round_f64(f64::INFINITY), f64::INFINITY);
  assert_eq!(eval_round_f64(f64::NEG_INFINITY), f64::NEG_INFINITY);
}
