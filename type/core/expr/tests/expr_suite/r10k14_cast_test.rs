//! r10k14 regressions: float casts range-check and float-to-integer uses
//! banker's rounding.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, eval_row};
use anydb_spi_type::SqlType;

fn cast_node(arg: u32, to: SqlType, type_mod: i32) -> ExprNode {
  ExprNode::Cast {
    arg: ExprId(arg),
    to,
    type_mod,
  }
}

fn eval_cast(value: ExprNode, to: SqlType, type_mod: i32) -> Result<OwnedDatum, Error> {
  let node_li = [value, cast_node(0, to, type_mod)];
  let ir = ExprIr::from_node_li(&node_li);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, ExprId(1), &ctx).map(Datum::into_owned)
}

fn eval_text_chain(raw: &'static str, steps: &[(SqlType, i32)]) -> Result<OwnedDatum, Error> {
  let mut node_li = vec![ExprNode::Text(raw)];
  for (index, &(to, type_mod)) in steps.iter().enumerate() {
    let arg = u32::try_from(index).expect("index");
    node_li.push(cast_node(arg, to, type_mod));
  }
  let root = ExprId(u32::try_from(node_li.len() - 1).expect("root"));
  let ir = ExprIr::from_node_li(&node_li);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

#[test]
fn r10k14_float_cast_rejects_overflow_and_underflow() {
  for raw in ["1e400", "-1e400", "1e500", "1e-400", "-1e-400"] {
    assert!(
      matches!(
        eval_text_chain(raw, &[(SqlType::Float8, -1)]),
        Err(Error::NumericOutOfRange(_))
      ),
      "float8 {raw}"
    );
  }
  for raw in ["1e40", "-1e40", "1e-50"] {
    assert!(
      matches!(
        eval_text_chain(raw, &[(SqlType::Float4, -1)]),
        Err(Error::NumericOutOfRange(_))
      ),
      "float4 {raw}"
    );
  }
  for raw in ["1e500", "-1e500", "1e-500"] {
    assert!(
      matches!(
        eval_text_chain(raw, &[(SqlType::Numeric, -1), (SqlType::Float4, -1)]),
        Err(Error::NumericOutOfRange(_))
      ),
      "numeric float4 {raw}"
    );
  }
  for raw in ["1e500", "-1e500", "1e-500"] {
    assert!(
      matches!(
        eval_text_chain(raw, &[(SqlType::Numeric, -1), (SqlType::Float8, -1)]),
        Err(Error::NumericOutOfRange(_))
      ),
      "numeric float8 {raw}"
    );
  }
}

#[test]
fn r10k14_float_cast_accepts_special_values_and_zero() {
  match eval_text_chain("Infinity", &[(SqlType::Float8, -1)]).expect("Infinity -> Float8") {
    OwnedDatum::Float8(v) => assert_eq!(v, f64::INFINITY),
    other => panic!("expected Float8, got {other:?}"),
  }
  match eval_text_chain("-Infinity", &[(SqlType::Float8, -1)]).expect("-Infinity -> Float8") {
    OwnedDatum::Float8(v) => assert_eq!(v, f64::NEG_INFINITY),
    other => panic!("expected Float8, got {other:?}"),
  }
  match eval_text_chain("inf", &[(SqlType::Float8, -1)]).expect("inf -> Float8") {
    OwnedDatum::Float8(v) => assert_eq!(v, f64::INFINITY),
    other => panic!("expected Float8, got {other:?}"),
  }
  match eval_text_chain("NaN", &[(SqlType::Float8, -1)]).expect("NaN -> Float8") {
    OwnedDatum::Float8(v) => assert!(v.is_nan()),
    other => panic!("expected Float8, got {other:?}"),
  }
  match eval_text_chain("Infinity", &[(SqlType::Float4, -1)]).expect("Infinity -> Float4") {
    OwnedDatum::Float4(v) => assert_eq!(v, f32::INFINITY),
    other => panic!("expected Float4, got {other:?}"),
  }
  match eval_text_chain("0e100", &[(SqlType::Float8, -1)]).expect("0e100 -> Float8") {
    OwnedDatum::Float8(v) => assert_eq!(v, 0.0),
    other => panic!("expected Float8, got {other:?}"),
  }
  let OwnedDatum::Float4(negative_zero) =
    eval_text_chain("-0.0", &[(SqlType::Float4, -1)]).unwrap()
  else {
    panic!("expected float4");
  };
  assert!(negative_zero == 0.0 && negative_zero.is_sign_negative());
  let infinity = eval_text_chain("Infinity", &[(SqlType::Numeric, -1), (SqlType::Float4, -1)])
    .expect("numeric infinity");
  assert_eq!(infinity.as_datum(), Datum::Float4(f32::INFINITY));
}

#[test]
fn r10k14_numeric_to_float4_rounds_once() {
  // Just above the midpoint between 1 and the next `f32`. Double rounding
  // through `f64` would tie to even and return 1.0 instead.
  let value = eval_text_chain(
    "1.0000000596046447753906250000000001",
    &[(SqlType::Numeric, -1), (SqlType::Float4, -1)],
  )
  .expect("numeric to float4");
  let OwnedDatum::Float4(rounded) = value else {
    panic!("expected float4");
  };
  assert_eq!(rounded.to_bits(), 1.0_f32.to_bits() + 1);
}

#[test]
fn r10k14_float_to_integer_uses_bankers_rounding() {
  for (value, expected) in [
    (0.5, 0),
    (1.5, 2),
    (2.5, 2),
    (-0.5, 0),
    (-1.5, -2),
    (-2.5, -2),
  ] {
    let result = eval_cast(ExprNode::Float8(value), SqlType::Int4, -1).expect("int4");
    assert_eq!(result.as_datum(), Datum::Int4(expected), "{value}");
  }
}
