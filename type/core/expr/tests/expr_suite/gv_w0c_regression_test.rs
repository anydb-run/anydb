//! Regressions for Batch-1 (`w0c`) fixes in `anydb_expr`.

use std::str::FromStr;

use anydb_base::{Datum, OwnedDatum, SqlArray, SqlDecimal};
use anydb_expr::{
  Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, cast_datum, cast_datum_mod, datum_to_text,
  eval_row,
};
use anydb_spi_type::SqlType;
use uuid::Uuid;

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

  // Full i32 span must fail in O(1) without attempting a 4B-element allocation.
  assert!(matches!(
    call_params(
      FuncId::GenerateSeries,
      &[Datum::Int4(i32::MIN), Datum::Int4(i32::MAX), Datum::Int4(1)],
    ),
    Err(Error::NumericOutOfRange("generate_series"))
  ));

  // Step overflow past i32 bounds must still emit the boundary element.
  let max_edge = call_params(
    FuncId::GenerateSeries,
    &[
      Datum::Int4(i32::MAX - 2),
      Datum::Int4(i32::MAX),
      Datum::Int4(5),
    ],
  )
  .expect("max edge");
  let OwnedDatum::Array(max_arr) = max_edge else {
    panic!("expected array");
  };
  assert_eq!(max_arr.to_string(), format!("{{{}}}", i32::MAX - 2));

  let min_edge = call_params(
    FuncId::GenerateSeries,
    &[
      Datum::Int4(i32::MIN + 2),
      Datum::Int4(i32::MIN),
      Datum::Int4(-5),
    ],
  )
  .expect("min edge");
  let OwnedDatum::Array(min_arr) = min_edge else {
    panic!("expected array");
  };
  assert_eq!(min_arr.to_string(), format!("{{{}}}", i32::MIN + 2));

  let rev = call_params(
    FuncId::GenerateSeries,
    &[Datum::Int4(5), Datum::Int4(1), Datum::Int4(-2)],
  )
  .expect("reverse stepped");
  let OwnedDatum::Array(rev_arr) = rev else {
    panic!("expected array");
  };
  assert_eq!(rev_arr.to_string(), "{5,3,1}");

  assert!(matches!(
    call_params(
      FuncId::GenerateSeries,
      &[Datum::Int4(1), Datum::Int4(5), Datum::Int4(0)],
    ),
    Err(Error::InvalidArgument(
      "generate_series step size cannot equal zero"
    ))
  ));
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

  let ctx = EvalCtx::new(&[], &[]);
  let sample_uuid = Uuid::from_bytes([7; 16]);
  for i in 0..100 {
    let _ = cast_datum(Datum::Int4(i), SqlType::Numeric, &ctx).expect("numeric alloc");
    let _ = cast_datum(Datum::Uuid(sample_uuid), SqlType::Bytea, &ctx).expect("16B raw alloc");
  }
  let (byte_chunks, _, numeric_chunks) = ctx.scratch_chunk_counts();
  assert!(
    numeric_chunks <= 2,
    "expected <= 2 numeric chunks, got {numeric_chunks}"
  );
  assert_eq!(byte_chunks, 1, "expected 1 byte chunk, got {byte_chunks}");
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
fn gv6_100_array_cast_rejects_heuristic_delimiters_and_keeps_vector_paths() {
  // Invalid comma/NULL/quoted catalog vector forms must be rejected without
  // `format!("{{{joined}}}")` comma-joining heuristics; bare space-separated
  // text on `int2[]` / `oid[]` remains routed through `cast_catalog_vector_to_array`
  // until `w4j-cross-fd2` migrates `db/pg/sysview` to strongly-typed `Int2Vector`.
  for bad in ["1,2", "1 NULL 2", "\"1\" 2"] {
    assert!(
      matches!(
        eval_cast_text(bad, SqlType::Int2Array),
        Err(Error::InvalidCast(_))
      ),
      "expected rejection for {bad:?}::int2[]"
    );
    assert!(
      matches!(
        eval_cast_text(bad, SqlType::OidArray),
        Err(Error::InvalidCast(_))
      ),
      "expected rejection for {bad:?}::oid[]"
    );
  }
  assert!(matches!(
    eval_cast_text("1,2", SqlType::Int2Vector),
    Err(Error::InvalidCast(_))
  ));
  assert!(matches!(
    eval_cast_text("1 NULL 2", SqlType::Int2Vector),
    Err(Error::InvalidCast(_))
  ));

  // `[1:2]={1,2}` and `{1,2}` must parse through `parse_array_text` across Text, Param, and Column.
  let check_bracketed = |got: OwnedDatum| {
    let OwnedDatum::Array(arr) = got else {
      panic!("expected array");
    };
    assert_eq!(arr.as_ref().lbound(0), Some(1));
    assert_eq!(arr.as_ref().get_datum(0), Some(Datum::Int2(1)));
    assert_eq!(arr.as_ref().get_datum(1), Some(Datum::Int2(2)));
  };
  check_bracketed(eval_cast_text("[1:2]={1,2}", SqlType::Int2Array).expect("param [1:2]={1,2}"));
  let text_lit_ir = ExprIr::from_node_li(&[
    ExprNode::Text("[1:2]={1,2}"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int2Array,
      type_mod: -1,
    },
  ]);
  check_bracketed(
    eval_row(&text_lit_ir, ExprId(1), &EvalCtx::new(&[], &[]))
      .expect("text literal [1:2]={1,2}")
      .into_owned(),
  );
  let col_bracket_ir = ExprIr::from_node_li(&[
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int2Array,
      type_mod: -1,
    },
  ]);
  check_bracketed(
    eval_row(
      &col_bracket_ir,
      ExprId(1),
      &EvalCtx::new(&[Datum::Text("[1:2]={1,2}")], &[]),
    )
    .expect("column [1:2]={1,2}")
    .into_owned(),
  );

  let valid = eval_cast_text("{1,2}", SqlType::Int2Array).expect("valid int2 array");
  let OwnedDatum::Array(arr) = valid else {
    panic!("expected array");
  };
  let mut out = Vec::new();
  arr.as_ref().write_pg_text(&mut out);
  assert_eq!(String::from_utf8(out).expect("utf8"), "{1,2}");

  // Widening a catalog vector (`int2vector` / `oidvector`) to an array preserves zero-based bounds.
  let cast_via_vector =
    |raw: &str, vec_ty: SqlType, arr_ty: SqlType| -> Result<OwnedDatum, Error> {
      let node_li = [
        ExprNode::Param(0),
        ExprNode::Cast {
          arg: ExprId(0),
          to: vec_ty,
          type_mod: -1,
        },
        ExprNode::Cast {
          arg: ExprId(1),
          to: arr_ty,
          type_mod: -1,
        },
      ];
      let ir = ExprIr::from_node_li(&node_li);
      let param_li = [Datum::Text(raw)];
      let ctx = EvalCtx::new(&[], &param_li);
      eval_row(&ir, ExprId(2), &ctx).map(Datum::into_owned)
    };

  let OwnedDatum::Array(int2_arr) =
    cast_via_vector("1 2", SqlType::Int2Vector, SqlType::Int2Array).expect("int2vector::int2[]")
  else {
    panic!("expected array");
  };
  assert_eq!(int2_arr.as_ref().lbound(0), Some(0));
  assert_eq!(int2_arr.as_ref().get_datum(0), Some(Datum::Int2(1)));
  assert_eq!(int2_arr.as_ref().get_datum(1), Some(Datum::Int2(2)));

  let OwnedDatum::Array(oid_arr) =
    cast_via_vector("25 23", SqlType::OidVector, SqlType::OidArray).expect("oidvector::oid[]")
  else {
    panic!("expected array");
  };
  assert_eq!(oid_arr.as_ref().lbound(0), Some(0));
  assert_eq!(oid_arr.as_ref().get_datum(0), Some(Datum::Oid(25)));
  assert_eq!(oid_arr.as_ref().get_datum(1), Some(Datum::Oid(23)));

  let OwnedDatum::Array(int4_arr) =
    cast_via_vector("1 2", SqlType::Int2Vector, SqlType::Int4Array).expect("int2vector::int4[]")
  else {
    panic!("expected array");
  };
  assert_eq!(int4_arr.as_ref().elem_type(), SqlType::Int4);
  assert_eq!(int4_arr.as_ref().lbound(0), Some(0));
  assert_eq!(int4_arr.as_ref().get_datum(0), Some(Datum::Int4(1)));
  assert_eq!(int4_arr.as_ref().get_datum(1), Some(Datum::Int4(2)));

  assert!(matches!(
    cast_via_vector("1 2", SqlType::Int2Vector, SqlType::DateArray),
    Err(Error::InvalidCast(_))
  ));

  let packed = SqlArray::from_i32_slice(&[1, 2]).expect("int4 array");
  let node_li = [
    ExprNode::Param(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int2Vector,
      type_mod: -1,
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let param_li = [Datum::Array(packed.as_ref())];
  let ctx = EvalCtx::new(&[], &param_li);
  assert_eq!(
    eval_row(&ir, ExprId(1), &ctx)
      .expect("array::int2vector")
      .into_owned(),
    OwnedDatum::Text("1 2".into())
  );

  // `Column` and `Coalesce` sysview catalog vectors widen cleanly to `int2[]` / `oid[]`
  // while still rejecting malformed comma/NULL elements and literal `'1 2'::int2[]`.
  let col_cast = |raw: &str, to: SqlType| -> Result<OwnedDatum, Error> {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Cast {
        arg: ExprId(0),
        to,
        type_mod: -1,
      },
    ];
    let ir = ExprIr::from_node_li(&node_li);
    let col_li = [Datum::Text(raw)];
    let ctx = EvalCtx::new(&col_li, &[]);
    eval_row(&ir, ExprId(1), &ctx).map(Datum::into_owned)
  };
  let OwnedDatum::Array(col_int2) =
    col_cast("1 2", SqlType::Int2Array).expect("column int2vector -> int2[]")
  else {
    panic!("expected array");
  };
  assert_eq!(col_int2.as_ref().lbound(0), Some(0));
  assert_eq!(col_int2.as_ref().get_datum(0), Some(Datum::Int2(1)));
  assert_eq!(col_int2.as_ref().get_datum(1), Some(Datum::Int2(2)));
  assert!(matches!(
    col_cast("1,2", SqlType::Int2Array),
    Err(Error::InvalidCast(_))
  ));
  assert!(matches!(
    col_cast("1 NULL 2", SqlType::Int2Array),
    Err(Error::InvalidCast(_))
  ));

  let coalesce_cast = |first: Datum<'_>, second: Datum<'_>| -> Result<OwnedDatum, Error> {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::Coalesce(0..2),
      ExprNode::Cast {
        arg: ExprId(2),
        to: SqlType::Int2Array,
        type_mod: -1,
      },
    ];
    let ir = ExprIr::new(&node_li, &[ExprId(0), ExprId(1)]);
    let col_li = [first, second];
    let ctx = EvalCtx::new(&col_li, &[]);
    eval_row(&ir, ExprId(3), &ctx).map(Datum::into_owned)
  };
  let OwnedDatum::Array(coal_arr) =
    coalesce_cast(Datum::Null, Datum::Text("3 4")).expect("coalesce int2vector -> int2[]")
  else {
    panic!("expected array");
  };
  assert_eq!(coal_arr.as_ref().lbound(0), Some(0));
  assert_eq!(coal_arr.as_ref().get_datum(0), Some(Datum::Int2(3)));
  assert_eq!(coal_arr.as_ref().get_datum(1), Some(Datum::Int2(4)));
  assert!(matches!(
    coalesce_cast(Datum::Null, Datum::Text("3,4")),
    Err(Error::InvalidCast(_))
  ));

  // Vector self/cross-casts keep canonical single-space text so `[0]` subscripts work.
  assert_eq!(
    cast_via_vector("1 2", SqlType::Int2Vector, SqlType::OidVector).expect("int2vector::oidvector"),
    OwnedDatum::Text("1 2".into())
  );
  let vec_subscript_li = [
    ExprNode::Param(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int2Vector,
      type_mod: -1,
    },
    ExprNode::Cast {
      arg: ExprId(1),
      to: SqlType::Int2Vector,
      type_mod: -1,
    },
    ExprNode::Int4(0),
    ExprNode::FuncCall {
      id: FuncId::Int2VectorGet,
      arg_li: 0..2,
    },
  ];
  let vec_sub_ir = ExprIr::new(&vec_subscript_li, &[ExprId(2), ExprId(3)]);
  assert_eq!(
    eval_row(
      &vec_sub_ir,
      ExprId(4),
      &EvalCtx::new(&[], &[Datum::Text("  1  2\t")])
    )
    .expect("whitespace normalized int2vector[0]")
    .into_owned(),
    OwnedDatum::Int2(1)
  );
  assert_eq!(
    eval_cast_text("+1  2", SqlType::Int2Vector).expect("canonical +1"),
    OwnedDatum::Text("1 2".into())
  );
  assert_eq!(
    eval_cast_text("  ", SqlType::Int2Vector).expect("whitespace-only vector"),
    OwnedDatum::Text("".into())
  );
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
