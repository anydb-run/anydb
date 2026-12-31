//! Indexed JSONB, packed arrays, vector edges and large numeric casts.

use anydb_base::{Datum, JsonbDoc, OwnedDatum, SqlArray, SqlDecimal};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_spi_type::SqlType;

use super::{eval_col_li, eval_with_col};
use crate::support::{binary, call_args as call, eval};

#[test]
fn indexed_jsonb_and_packed_array_builtin() {
  let doc =
    JsonbDoc::from_json_str(r#"{"a": {"b": [10, 20, "ok"]}, "k": "v", "num": 42}"#).unwrap();
  let needle = JsonbDoc::from_json_str(r#"{"num": 42.0}"#).unwrap();
  let col_li = [Datum::Jsonb(doc.as_ref()), Datum::Jsonb(needle.as_ref())];

  let path_txt = [
    ExprNode::Column(0),
    ExprNode::Text("a,b,-1"),
    call(FuncId::JsonbPathGetText, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(&path_txt, &[ExprId(0), ExprId(1)], ExprId(2), &col_li)
      .unwrap()
      .as_datum(),
    Datum::Text("ok")
  );

  let contains_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::JsonbContains, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(&contains_node, &[ExprId(0), ExprId(1)], ExprId(2), &col_li)
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let exists_node = [
    ExprNode::Column(0),
    ExprNode::Text("k"),
    call(FuncId::JsonbExists, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(&exists_node, &[ExprId(0), ExprId(1)], ExprId(2), &col_li)
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let arr_a = SqlArray::from_owned_slice(
    SqlType::Int4,
    &[OwnedDatum::Int4(10), OwnedDatum::Null, OwnedDatum::Int4(30)],
  )
  .unwrap();
  let arr_b = SqlArray::from_i32_slice(&[30, 40]).unwrap();
  let arr_col_li = [Datum::Array(arr_a.as_ref()), Datum::Array(arr_b.as_ref())];

  let get_1 = [
    ExprNode::Column(0),
    ExprNode::Int4(3),
    call(FuncId::ArrayGet, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(&get_1, &[ExprId(0), ExprId(1)], ExprId(2), &arr_col_li)
      .unwrap()
      .as_datum(),
    Datum::Int4(30)
  );

  let overlap = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::ArrayOverlap, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(&overlap, &[ExprId(0), ExprId(1)], ExprId(2), &arr_col_li)
      .unwrap()
      .as_datum(),
    Datum::Bool(true)
  );

  let concat_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    call(FuncId::ArrayConcat, &[ExprId(0), ExprId(1)]),
  ];
  let expected_concat = SqlArray::from_owned_slice(
    SqlType::Int4,
    &[
      OwnedDatum::Int4(10),
      OwnedDatum::Null,
      OwnedDatum::Int4(30),
      OwnedDatum::Int4(30),
      OwnedDatum::Int4(40),
    ],
  )
  .unwrap();
  assert_eq!(
    eval_with_col(
      &concat_node,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &arr_col_li
    )
    .unwrap()
    .as_datum(),
    Datum::Array(expected_concat.as_ref())
  );

  let any_eq = [
    ExprNode::Int4(99),
    ExprNode::Column(0),
    call(FuncId::ArrayAnyEq, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(&any_eq, &[ExprId(0), ExprId(1)], ExprId(2), &arr_col_li)
      .unwrap()
      .as_datum(),
    Datum::Null
  );

  let pos_null = [
    ExprNode::Column(0),
    ExprNode::Null,
    call(FuncId::ArrayPosition, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(&pos_null, &[ExprId(0), ExprId(1)], ExprId(2), &arr_col_li)
      .unwrap()
      .as_datum(),
    Datum::Int4(2)
  );

  let small_a = SqlDecimal::small(12345, 2);
  let small_b = SqlDecimal::small(55, 2);
  let num_col_li = [Datum::Numeric(&small_a), Datum::Numeric(&small_b)];
  let num_add = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    binary(BinaryOp::Add, ExprId(0), ExprId(1)),
  ];
  match eval_col_li(&num_add, ExprId(2), &num_col_li)
    .unwrap()
    .as_datum()
  {
    Datum::Numeric(n) => assert_eq!(n.to_string(), "124.00"),
    other => panic!("expected numeric, got {other:?}"),
  }
}

#[test]
fn issue47_regression_jsonb_vector_and_array_edge() {
  // 1. JSONB `=` and `<` (`1 == 1.0`, `array < object`) + `#>` on empty path `'{}'`.
  let doc_int = JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap();
  let doc_dec = JsonbDoc::from_json_str(r#"{"a":1.0}"#).unwrap();
  let doc_arr = JsonbDoc::from_json_str("[1]").unwrap();
  let jb_eq_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    binary(BinaryOp::Eq, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval_col_li(
      &jb_eq_node,
      ExprId(2),
      &[
        Datum::Jsonb(doc_int.as_ref()),
        Datum::Jsonb(doc_dec.as_ref())
      ]
    )
    .unwrap()
    .as_datum(),
    Datum::Bool(true)
  );
  let jb_lt_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    binary(BinaryOp::Lt, ExprId(0), ExprId(1)),
  ];
  assert_eq!(
    eval_col_li(
      &jb_lt_node,
      ExprId(2),
      &[
        Datum::Jsonb(doc_arr.as_ref()),
        Datum::Jsonb(doc_int.as_ref())
      ]
    )
    .unwrap()
    .as_datum(),
    Datum::Bool(true)
  );
  let path_node = [
    ExprNode::Column(0),
    ExprNode::Text("{}"),
    call(FuncId::JsonbPathGet, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(
      &path_node,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[Datum::Jsonb(doc_int.as_ref())]
    )
    .unwrap()
    .as_datum(),
    Datum::Jsonb(doc_int.as_ref())
  );

  // 2. `vector[]` construction, subscript, and structural equality.
  let v1 = [1.5_f32, 2.5_f32];
  let v2 = [3.5_f32, 4.5_f32];
  let varr = SqlArray::from_owned_slice(
    SqlType::Vector,
    &[
      OwnedDatum::Vector(v1.to_vec()),
      OwnedDatum::Vector(v2.to_vec()),
    ],
  )
  .unwrap();
  let sub_node = [
    ExprNode::Column(0),
    ExprNode::Int4(2),
    call(FuncId::ArrayGet, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(
      &sub_node,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[Datum::Array(varr.as_ref())]
    )
    .unwrap()
    .as_datum(),
    Datum::Vector(&v2)
  );

  // 3. Cross-width integer `int4 = ANY(int8[])` and PG `NaN = ANY(float8[])`.
  let i8_arr =
    SqlArray::from_owned_slice(SqlType::Int8, &[OwnedDatum::Int8(10), OwnedDatum::Int8(42)])
      .unwrap();
  let any_node = [
    ExprNode::Int4(42),
    ExprNode::Column(0),
    call(FuncId::ArrayAnyEq, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(
      &any_node,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[Datum::Array(i8_arr.as_ref())]
    )
    .unwrap()
    .as_datum(),
    Datum::Bool(true)
  );

  let nan_arr = SqlArray::from_owned_slice(
    SqlType::Float8,
    &[OwnedDatum::Float8(1.0), OwnedDatum::Float8(f64::NAN)],
  )
  .unwrap();
  let nan_any_node = [
    ExprNode::Float8(f64::NAN),
    ExprNode::Column(0),
    call(FuncId::ArrayAnyEq, &[ExprId(0), ExprId(1)]),
  ];
  assert_eq!(
    eval_with_col(
      &nan_any_node,
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[Datum::Array(nan_arr.as_ref())]
    )
    .unwrap()
    .as_datum(),
    Datum::Bool(true)
  );

  // 4. `Text <-> Vector` cast and large `Numeric -> Uint128` (> `i128::MAX`).
  let cast_vec_node = [
    ExprNode::Text("[1.5, -0.0, 2.25]"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Vector,
      type_mod: -1,
    },
  ];
  assert_eq!(
    eval(&cast_vec_node, &[], ExprId(1)).unwrap().as_datum(),
    Datum::Vector(&[1.5, 0.0, 2.25])
  );
  let cast_vec_txt = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Text,
      type_mod: -1,
    },
  ];
  assert_eq!(
    eval_col_li(&cast_vec_txt, ExprId(1), &[Datum::Vector(&[1.5, -2.5])])
      .unwrap()
      .as_datum(),
    Datum::Text("[1.5,-2.5]")
  );
  let big_u128_val = (i128::MAX as u128) + 12345;
  let big_num: SqlDecimal = big_u128_val.to_string().parse().unwrap();
  let cast_u128 = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Uint128,
      type_mod: -1,
    },
  ];
  assert_eq!(
    eval_col_li(&cast_u128, ExprId(1), &[Datum::Numeric(&big_num)])
      .unwrap()
      .as_datum(),
    Datum::Uint128(big_u128_val.into())
  );
}
