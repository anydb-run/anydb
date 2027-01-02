//! Regressions for Batch-1 (`w0c`) fixes in `anydb_expr`.

use std::str::FromStr;

use anydb_base::{Datum, Error as BaseError, OwnedDatum, SqlDecimal};
use anydb_expr::{
  Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, cast_datum_mod, datum_to_text, eval_row,
};
use anydb_spi_type::SqlType;

use crate::support::call_params;

fn eval_cast_text(text: &str, to: SqlType) -> Result<OwnedDatum, Error> {
  let node_li = [
    ExprNode::Param(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to,
      type_mod: -1,
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let param_li = [Datum::Text(text)];
  let ctx = EvalCtx::new(&[], &param_li);
  eval_row(&ir, ExprId(1), &ctx).map(Datum::into_owned)
}

fn numeric_text(datum: &OwnedDatum) -> String {
  match datum.as_datum() {
    Datum::Numeric(num) => num.to_string(),
    other => panic!("expected numeric, got {other:?}"),
  }
}

#[test]
fn gv6_14_generate_series_caps_size_before_allocating() {
  let over_cap = call_params(
    FuncId::GenerateSeries,
    &[Datum::Int4(1), Datum::Int4(2_000_000), Datum::Int4(1)],
  );
  assert!(matches!(
    over_cap,
    Err(Error::NumericOutOfRange("generate_series"))
  ));

  let stepped = call_params(
    FuncId::GenerateSeries,
    &[Datum::Int4(1), Datum::Int4(5), Datum::Int4(2)],
  )
  .expect("stepped series");
  let OwnedDatum::Array(arr) = stepped else {
    panic!("expected array");
  };
  let mut text = Vec::new();
  arr.as_ref().write_pg_text(&mut text);
  assert_eq!(String::from_utf8(text).expect("utf8"), "{1,3,5}");

  let empty = call_params(
    FuncId::GenerateSeries,
    &[Datum::Int4(5), Datum::Int4(1), Datum::Int4(1)],
  )
  .expect("empty series");
  let OwnedDatum::Array(arr) = empty else {
    panic!("expected array");
  };
  let mut text = Vec::new();
  arr.as_ref().write_pg_text(&mut text);
  assert_eq!(String::from_utf8(text).expect("utf8"), "{}");
}

#[test]
fn gv6_52_math_power_domain_and_trunc_edge_cases() {
  assert!(matches!(
    call_params(FuncId::Power, &[Datum::Float8(0.0), Datum::Float8(-1.0)]),
    Err(Error::NumericInvalid(_))
  ));
  assert!(matches!(
    call_params(FuncId::Pow, &[Datum::Float8(-2.0), Datum::Float8(0.5)]),
    Err(Error::NumericInvalid(_))
  ));

  // Large finite float stays finite instead of overflowing `value * 10^scale`.
  let huge = call_params(FuncId::Trunc, &[Datum::Float8(1e308), Datum::Int4(2)]).expect("trunc");
  assert_eq!(huge, OwnedDatum::Float8(1e308));

  // Decimal truncation does not clamp scale at `[-18, 18]`.
  let long_dec =
    SqlDecimal::from_str("123456789012345678901234567890.1234567890123456789099").expect("dec");
  let truncated = call_params(FuncId::Trunc, &[Datum::Numeric(&long_dec), Datum::Int4(20)])
    .expect("trunc scale 20");
  assert_eq!(
    numeric_text(&truncated),
    "123456789012345678901234567890.12345678901234567890"
  );

  let small_dec = SqlDecimal::from_str("123.45").expect("dec");
  let zeroed = call_params(
    FuncId::Trunc,
    &[Datum::Numeric(&small_dec), Datum::Int4(-5)],
  )
  .expect("trunc scale -5");
  assert_eq!(numeric_text(&zeroed), "0");
}

#[test]
fn gv6_81_scratch_arena_handles_oversized_allocations() {
  let out = call_params(FuncId::Repeat, &[Datum::Text("a"), Datum::Int4(12_000)]).expect("repeat");
  assert_eq!(out.as_datum().as_text().map(str::len), Some(12_000));
}

#[test]
fn gv6_82_int_to_bit_supports_wide_typmod_and_caps_abuse() {
  let ctx = EvalCtx::new(&[], &[]);
  let wide_pos = cast_datum_mod(Datum::Int4(1), SqlType::Bit, 200, &ctx).expect("bit(200)");
  let text = datum_to_text(wide_pos).expect("bit text");
  assert_eq!(text.len(), 200);
  assert!(text.ends_with('1'));
  assert!(text[..199].bytes().all(|b| b == b'0'));

  let wide_neg = cast_datum_mod(Datum::Int4(-1), SqlType::Bit, 200, &ctx).expect("bit(200) neg");
  let neg_text = datum_to_text(wide_neg).expect("neg bit text");
  assert_eq!(neg_text.len(), 200);
  assert!(neg_text.bytes().all(|b| b == b'1'));

  let too_wide = cast_datum_mod(Datum::Int4(1), SqlType::Bit, 16_000_000, &ctx);
  assert!(matches!(too_wide, Err(Error::NumericOutOfRange(_))));
}

#[test]
fn gv6_100_array_cast_rejects_space_delimited_and_empty_text() {
  assert!(matches!(
    eval_cast_text("1 2", SqlType::Int2Array),
    Err(Error::Base(err))
      if matches!(*err, BaseError::InvalidText("expected '{' in array literal"))
  ));
  assert!(matches!(
    eval_cast_text("", SqlType::Int2Array),
    Err(Error::Base(err))
      if matches!(*err, BaseError::InvalidText("expected '{' in array literal"))
  ));
  assert!(matches!(
    eval_cast_text("1 2", SqlType::OidArray),
    Err(Error::Base(err))
      if matches!(*err, BaseError::InvalidText("expected '{' in array literal"))
  ));

  let valid = eval_cast_text("{1,2}", SqlType::Int2Array).expect("valid int2 array");
  let OwnedDatum::Array(arr) = valid else {
    panic!("expected array");
  };
  let mut out = Vec::new();
  arr.as_ref().write_pg_text(&mut out);
  assert_eq!(String::from_utf8(out).expect("utf8"), "{1,2}");
}

#[test]
fn gv7_93_money_cast_rejects_double_signs_and_interior_currency() {
  for bad in ["(-123)", "(+123)", "$1$2$3", "1 2 3", "123,", ",123", "$"] {
    assert!(
      matches!(
        eval_cast_text(bad, SqlType::Money),
        Err(Error::InvalidText(_))
      ),
      "expected money parse rejection for {bad}"
    );
  }

  let ok = eval_cast_text("-$1,234.50", SqlType::Money).expect("valid money");
  assert_eq!(numeric_text(&ok), "-1234.50");
}
