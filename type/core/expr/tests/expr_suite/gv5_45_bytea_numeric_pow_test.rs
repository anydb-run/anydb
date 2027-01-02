//! Regression tests for native `byteacat`, runtime `Numeric` real power, and `crc32` (`GV5_45`, `GV5_69`).

use core::{f64::consts::SQRT_2, str::FromStr};

use anydb_base::{Datum, OwnedDatum, SqlDecimal};
use anydb_expr::{BinaryOp, Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};

fn eval_func<'a>(id: FuncId, param_li: &[Datum<'a>]) -> Result<OwnedDatum, Error> {
  let node_li = [
    ExprNode::Param(0),
    ExprNode::Param(1),
    ExprNode::FuncCall { id, arg_li: 0..2 },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&node_li, &arg_li);
  let ctx = EvalCtx::new(&[], param_li);
  eval_row(&ir, ExprId(2), &ctx).map(Datum::into_owned)
}

fn eval_concat<'a>(left: Datum<'a>, right: Datum<'a>) -> Result<OwnedDatum, Error> {
  let node_li = [
    ExprNode::Param(0),
    ExprNode::Param(1),
    ExprNode::Binary {
      op: BinaryOp::Concat,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let param_li = [left, right];
  let ctx = EvalCtx::new(&[], &param_li);
  eval_row(&ir, ExprId(2), &ctx).map(Datum::into_owned)
}

fn dec(text: &str) -> SqlDecimal {
  SqlDecimal::from_str(text).expect("valid numeric test literal")
}

#[test]
fn bytea_concat_native_handles_binary_and_nulls() -> Result<(), Error> {
  assert_eq!(FuncId::from_name("byteacat"), Some(FuncId::ByteaConcat));
  assert_eq!(
    FuncId::from_name("__numeric_power"),
    Some(FuncId::NumericPower)
  );

  let lhs = [0x00_u8, 0xFF, 0x10];
  let rhs = [0x20_u8, 0x00, 0xAB];
  let expected = vec![0x00_u8, 0xFF, 0x10, 0x20, 0x00, 0xAB];

  assert_eq!(
    eval_func(
      FuncId::ByteaConcat,
      &[Datum::Bytea(&lhs), Datum::Bytea(&rhs)]
    )?,
    OwnedDatum::Bytea(expected.clone().into())
  );
  assert_eq!(
    eval_concat(Datum::Bytea(&lhs), Datum::Bytea(&rhs))?,
    OwnedDatum::Bytea(expected.into())
  );
  assert_eq!(
    eval_func(FuncId::ByteaConcat, &[Datum::Null, Datum::Bytea(&rhs)])?,
    OwnedDatum::Null
  );
  assert_eq!(
    eval_concat(Datum::Bytea(&lhs), Datum::Null)?,
    OwnedDatum::Null
  );
  Ok(())
}

#[test]
fn numeric_power_supports_exact_integers_real_exponents_and_errors() -> Result<(), Error> {
  let d2 = dec("2");
  let d3 = dec("3");
  let d_neg2 = dec("-2");
  let d_half = dec("0.5");
  let d9 = dec("9");
  let d0 = dec("0");
  let d_neg1 = dec("-1");

  // Integer powers stay exact on Numeric.
  assert_eq!(
    eval_func(
      FuncId::NumericPower,
      &[Datum::Numeric(&d2), Datum::Numeric(&d3)],
    )?,
    OwnedDatum::Numeric(dec("8"))
  );
  assert_eq!(
    eval_func(
      FuncId::NumericPower,
      &[Datum::Numeric(&d2), Datum::Numeric(&d_neg2)],
    )?,
    OwnedDatum::Numeric(dec("0.25"))
  );
  assert_eq!(
    eval_func(
      FuncId::Power,
      &[Datum::Numeric(&d_neg2), Datum::Numeric(&d3)],
    )?,
    OwnedDatum::Numeric(dec("-8"))
  );

  // Fractional real exponent on Numeric.
  assert_eq!(
    eval_func(
      FuncId::NumericPower,
      &[Datum::Numeric(&d9), Datum::Numeric(&d_half)],
    )?,
    OwnedDatum::Numeric(dec("3"))
  );
  let sqrt2 = eval_func(
    FuncId::Power,
    &[Datum::Numeric(&d2), Datum::Numeric(&d_half)],
  )?;
  match sqrt2 {
    OwnedDatum::Numeric(val) => {
      let f = val.to_f64_lossy().expect("finite sqrt(2)");
      assert!((f - SQRT_2).abs() < 1e-12);
    }
    other => panic!("expected Numeric sqrt(2), got {other:?}"),
  }

  // Float8 power keeps Float8 return type when neither operand is Numeric.
  assert_eq!(
    eval_func(FuncId::Power, &[Datum::Float8(2.0), Datum::Float8(3.0)])?,
    OwnedDatum::Float8(8.0)
  );

  // Special values and domain errors (PostgreSQL `numeric_power` parity).
  assert_eq!(
    eval_func(
      FuncId::NumericPower,
      &[Datum::Numeric(&SqlDecimal::NaN), Datum::Numeric(&d0)],
    )?,
    OwnedDatum::Numeric(dec("1"))
  );
  assert_eq!(
    eval_func(
      FuncId::NumericPower,
      &[Datum::Numeric(&dec("1")), Datum::Numeric(&SqlDecimal::NaN)],
    )?,
    OwnedDatum::Numeric(dec("1"))
  );
  assert_eq!(
    eval_func(
      FuncId::NumericPower,
      &[
        Datum::Numeric(&SqlDecimal::NegInfinity),
        Datum::Numeric(&d3),
      ],
    )?,
    OwnedDatum::Numeric(SqlDecimal::NegInfinity)
  );
  assert_eq!(
    eval_func(
      FuncId::NumericPower,
      &[
        Datum::Numeric(&SqlDecimal::NegInfinity),
        Datum::Numeric(&d_neg2),
      ],
    )?,
    OwnedDatum::Numeric(d0.clone())
  );
  for (bad_base, bad_exp) in [
    (d0.clone(), d_neg1),
    (d0, SqlDecimal::NegInfinity),
    (d_neg2.clone(), d_half.clone()),
    (d_neg2, SqlDecimal::Infinity),
    (dec("-0.5"), SqlDecimal::Infinity),
    (dec("-1"), SqlDecimal::Infinity),
    (SqlDecimal::NegInfinity, d_half),
    (SqlDecimal::NegInfinity, dec("-0.5")),
  ] {
    assert!(matches!(
      eval_func(
        FuncId::NumericPower,
        &[Datum::Numeric(&bad_base), Datum::Numeric(&bad_exp)],
      ),
      Err(Error::NumericInvalid(_))
    ));
  }
  Ok(())
}

#[test]
fn crc32_uses_ieee_802_3_standard_vector() -> Result<(), Error> {
  let node_li = [
    ExprNode::Param(0),
    ExprNode::FuncCall {
      id: FuncId::Crc32,
      arg_li: 0..1,
    },
  ];
  let arg_li = [ExprId(0)];
  let ir = ExprIr::new(&node_li, &arg_li);
  let param_li = [Datum::Text("123456789")];
  let ctx = EvalCtx::new(&[], &param_li);
  assert_eq!(
    eval_row(&ir, ExprId(1), &ctx)?,
    Datum::Int4(0xCBF4_3926_u32 as i32)
  );
  Ok(())
}
