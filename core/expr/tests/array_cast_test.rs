//! PostgreSQL array text literal casts into typed array datums.

use anydb_base::{Datum, OwnedDatum, SqlArray, SqlArrayBuilder, SqlDecimal, SqlType};
use anydb_expr::{Error, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, eval_row};

/// Oracle semantics: an empty string behaves like `NULL`.
const ORACLE_POLICY: EvalPolicy = EvalPolicy {
  empty_str_is_null: true,
  concat_null_propagates: false,
  concat_fn_null_propagates: false,
  div_by_zero_null: false,
  overflow_saturate: false,
};

fn cast_array(text: &'static str, to: SqlType) -> Result<OwnedDatum, Error> {
  let node_li = [
    ExprNode::Text(text),
    ExprNode::Cast {
      arg: ExprId(0),
      to,
      type_mod: -1,
    },
  ];
  let ir = ExprIr::new(&node_li, &[]);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, ExprId(1), &ctx).map(Datum::into_owned)
}

fn array_text(value: OwnedDatum, elem_ty: SqlType) -> String {
  let OwnedDatum::Array(arr) = value else {
    panic!("expected an array datum");
  };
  assert_eq!(arr.as_ref().elem_type(), elem_ty);
  arr.to_string()
}

#[test]
fn text_cast_to_typed_array() -> Result<(), Error> {
  let case_li = [
    ("{1,2,3}", SqlType::Int2Array, "{1,2,3}"),
    (
      "{2018-01-01,2018-01-02}",
      SqlType::DateArray,
      "{2018-01-01,2018-01-02}",
    ),
    ("{a,b,\"\"}", SqlType::TextArray, "{a,b,\"\"}"),
    ("{t,f}", SqlType::BoolArray, "{t,f}"),
  ];
  for (text, to, expected) in case_li {
    assert_eq!(
      array_text(cast_array(text, to)?, to.array_element().unwrap()),
      expected
    );
  }
  Ok(())
}

#[test]
fn array_cast_converts_the_element_type() -> Result<(), Error> {
  let node_li = [
    ExprNode::Text("{1,2}"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int4Array,
      type_mod: -1,
    },
    ExprNode::Cast {
      arg: ExprId(1),
      to: SqlType::Int8Array,
      type_mod: -1,
    },
  ];
  let ir = ExprIr::new(&node_li, &[]);
  let ctx = EvalCtx::new(&[], &[]);
  let value = eval_row(&ir, ExprId(2), &ctx).map(Datum::into_owned)?;
  assert_eq!(array_text(value, SqlType::Int8), "{1,2}");
  Ok(())
}

#[test]
fn malformed_typed_array_literal_is_rejected() -> Result<(), Error> {
  assert!(cast_array("{1,x}", SqlType::Int4Array).is_err());
  assert!(cast_array("{1,2", SqlType::Int4Array).is_err());
  Ok(())
}

fn eval_col(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  col_li: &[Datum<'_>],
  policy: EvalPolicy,
) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(col_li, &[]).with_policy(policy);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn call_col(id: FuncId, col_li: &[Datum<'_>], policy: EvalPolicy) -> Result<OwnedDatum, Error> {
  let mut node_li = Vec::with_capacity(col_li.len() + 1);
  for index in 0..col_li.len() {
    node_li.push(ExprNode::Column(u32::try_from(index).expect("slot")));
  }
  let len = u32::try_from(col_li.len()).expect("arg count");
  node_li.push(ExprNode::FuncCall { id, arg_li: 0..len });
  // `FuncCall.arg_li` indexes the separate argument-id slice.
  let arg_li: Vec<ExprId> = (0..len).map(ExprId).collect();
  eval_col(&node_li, &arg_li, ExprId(len), col_li, policy)
}

fn packed_array(
  elem_ty: SqlType,
  item_li: &[OwnedDatum],
  dim_li: &[i32],
  lbound_li: &[i32],
) -> SqlArray {
  let has_null = item_li.iter().any(OwnedDatum::is_null);
  let mut builder =
    SqlArrayBuilder::with_dim_li(elem_ty, dim_li, lbound_li, has_null, 0).expect("array builder");
  for item in item_li {
    builder.push_datum(item.as_datum()).expect("push element");
  }
  builder.finish().expect("finish array")
}

fn int_list_of(value: &OwnedDatum) -> Vec<i32> {
  let text = array_text(value.clone(), SqlType::Int4);
  let inner = text
    .strip_prefix('{')
    .and_then(|rest| rest.strip_suffix('}'))
    .expect("array braces");
  if inner.is_empty() {
    return Vec::new();
  }
  inner
    .split(',')
    .map(|part| part.parse().expect("int element"))
    .collect()
}

/// Runs both array search built-ins and returns the first position found plus
/// the full position list, so every case asserts the two stay in agreement.
fn search(
  arr: &SqlArray,
  needle: Datum<'_>,
  start: Option<Datum<'_>>,
  policy: EvalPolicy,
) -> (Option<i32>, Vec<i32>) {
  let mut col_li = vec![Datum::Array(arr.as_ref()), needle];
  let all = call_col(FuncId::ArrayPositions, &col_li, policy).expect("array_positions");
  if let Some(start) = start {
    col_li.push(start);
  }
  let first = call_col(FuncId::ArrayPosition, &col_li, policy).expect("array_position");
  let pos = match first {
    OwnedDatum::Null => None,
    OwnedDatum::Int4(value) => Some(value),
    other => panic!("unexpected array_position result: {other:?}"),
  };
  (pos, int_list_of(&all))
}

#[test]
fn array_cast_rejects_incompatible_element_pair() {
  let node_li = [
    ExprNode::Text("{1,2}"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int4Array,
      type_mod: -1,
    },
    ExprNode::Cast {
      arg: ExprId(1),
      to: SqlType::DateArray,
      type_mod: -1,
    },
  ];
  let error = eval_col(&node_li, &[], ExprId(2), &[], EvalPolicy::PG).unwrap_err();
  assert!(matches!(error, Error::InvalidCast { .. }));
}

#[test]
fn array_search_respects_custom_bound() {
  let negative = packed_array(
    SqlType::Int4,
    &[
      OwnedDatum::Int4(10),
      OwnedDatum::Int4(20),
      OwnedDatum::Int4(30),
    ],
    &[3],
    &[-1],
  );
  // Default start is the lower bound, so both agree on a lower-bound subscript.
  assert_eq!(
    search(&negative, Datum::Int4(30), None, EvalPolicy::PG),
    (Some(1), vec![1])
  );
  assert_eq!(
    search(
      &negative,
      Datum::Int4(30),
      Some(Datum::Int4(0)),
      EvalPolicy::PG
    ),
    (Some(1), vec![1])
  );
  assert_eq!(
    search(
      &negative,
      Datum::Int4(30),
      Some(Datum::Int4(2)),
      EvalPolicy::PG
    ),
    (None, vec![1])
  );

  let positive = packed_array(
    SqlType::Int4,
    &[OwnedDatum::Int4(7), OwnedDatum::Int4(8)],
    &[2],
    &[5],
  );
  assert_eq!(
    search(&positive, Datum::Int4(8), None, EvalPolicy::PG),
    (Some(6), vec![6])
  );
}

#[test]
fn array_search_agrees_on_null_and_wide_numeric() {
  let arr_null = SqlArray::from_owned_slice(
    SqlType::Int4,
    &[
      OwnedDatum::Int4(1),
      OwnedDatum::Null,
      OwnedDatum::Int4(2),
      OwnedDatum::Null,
    ],
  )
  .expect("array with nulls");
  assert_eq!(
    search(&arr_null, Datum::Null, None, EvalPolicy::PG),
    (Some(2), vec![2, 4])
  );

  let arr = SqlArray::from_i32_slice(&[2, 4]).expect("int4 array");
  let exact = SqlDecimal::small(200, 2);
  assert_eq!(
    search(&arr, Datum::Numeric(&exact), None, EvalPolicy::PG),
    (Some(1), vec![1])
  );
  assert_eq!(
    search(&arr, Datum::Float8(4.0), None, EvalPolicy::PG),
    (Some(2), vec![2])
  );
}

#[test]
fn array_search_agrees_on_time_zone_value() {
  let same =
    SqlArray::from_owned_slice(SqlType::TimeTz, &[OwnedDatum::TimeTz(7_200_000_000, 3_600)])
      .expect("timetz array");
  // Same offset compares equal.
  assert_eq!(
    search(
      &same,
      Datum::TimeTz(7_200_000_000, 3_600),
      None,
      EvalPolicy::PG
    ),
    (Some(1), vec![1])
  );

  // One local time and a needle at a different offset that denote the same
  // instant must agree between both built-ins, so the paths never diverge.
  let shifted =
    SqlArray::from_owned_slice(SqlType::TimeTz, &[OwnedDatum::TimeTz(3_600_000_000, 0)])
      .expect("timetz array");
  let (pos, all) = search(
    &shifted,
    Datum::TimeTz(7_200_000_000, 3_600),
    None,
    EvalPolicy::PG,
  );
  assert_eq!(pos, all.first().copied());
}

#[test]
fn array_search_rejects_multidimensional_input() {
  let arr = packed_array(
    SqlType::Int4,
    &[
      OwnedDatum::Int4(1),
      OwnedDatum::Int4(2),
      OwnedDatum::Int4(3),
      OwnedDatum::Int4(4),
    ],
    &[2, 2],
    &[1, 1],
  );
  let col_li = [Datum::Array(arr.as_ref()), Datum::Int4(3)];
  for id in [FuncId::ArrayPosition, FuncId::ArrayPositions] {
    let error = call_col(id, &col_li, EvalPolicy::PG).unwrap_err();
    assert!(matches!(error, Error::InvalidArgument(_)));
  }
}

#[test]
fn array_search_agrees_under_oracle_policy() {
  let arr = SqlArray::from_text_slice(&["", "a", ""]).expect("text array");
  for policy in [EvalPolicy::PG, ORACLE_POLICY] {
    assert_eq!(
      search(&arr, Datum::Text(""), None, policy),
      (Some(1), vec![1, 3])
    );
  }
}

#[test]
fn array_get_adopts_vector_element() {
  let arr = SqlArray::from_owned_slice(
    SqlType::Vector,
    &[
      OwnedDatum::Vector(vec![1.0, 2.0]),
      OwnedDatum::Vector(vec![3.0, 4.0]),
    ],
  )
  .expect("vector array");
  let got = call_col(
    FuncId::ArrayGet,
    &[Datum::Array(arr.as_ref()), Datum::Int4(2)],
    EvalPolicy::PG,
  )
  .expect("array_get");
  assert_eq!(got, OwnedDatum::Vector(vec![3.0, 4.0]));
}

#[test]
fn text_cast_to_xid_uses_uint4() {
  for (raw, to) in [("42", SqlType::Xid), ("7", SqlType::Cid)] {
    let node_li = [
      ExprNode::Text(raw),
      ExprNode::Cast {
        arg: ExprId(0),
        to,
        type_mod: -1,
      },
    ];
    let got = eval_col(&node_li, &[], ExprId(1), &[], EvalPolicy::PG).expect("identifier cast");
    let expected = raw.parse::<u32>().expect("u32 literal");
    assert_eq!(got, OwnedDatum::Uint4(expected));
  }
}

#[test]
fn text_cast_to_xid_array_preserves_elem_type() -> Result<(), Error> {
  for (to, elem_ty) in [
    (SqlType::XidArray, SqlType::Xid),
    (SqlType::CidArray, SqlType::Cid),
  ] {
    assert_eq!(array_text(cast_array("{1,2}", to)?, elem_ty), "{1,2}");
  }
  Ok(())
}

#[test]
fn identifier_array_identity_cast_preserves_elem_type() -> Result<(), Error> {
  for (to, elem_ty) in [
    (SqlType::XidArray, SqlType::Xid),
    (SqlType::CidArray, SqlType::Cid),
  ] {
    let node_li = [
      ExprNode::Text("{1,2}"),
      ExprNode::Cast {
        arg: ExprId(0),
        to,
        type_mod: -1,
      },
      ExprNode::Cast {
        arg: ExprId(1),
        to,
        type_mod: -1,
      },
    ];
    let ir = ExprIr::new(&node_li, &[]);
    let ctx = EvalCtx::new(&[], &[]);
    let got = eval_row(&ir, ExprId(2), &ctx).map(Datum::into_owned)?;
    assert_eq!(array_text(got, elem_ty), "{1,2}");
  }
  Ok(())
}

#[test]
fn convert_from_borrows_utf8_text() {
  let got = call_col(
    FuncId::ConvertFrom,
    &[Datum::Bytea("hé".as_bytes()), Datum::Text("UTF8")],
    EvalPolicy::PG,
  )
  .expect("convert_from");
  assert_eq!(got, OwnedDatum::Text("hé".into()));
  let error = call_col(
    FuncId::ConvertFrom,
    &[Datum::Bytea(&[0xFF]), Datum::Text("UTF8")],
    EvalPolicy::PG,
  )
  .unwrap_err();
  assert!(matches!(error, Error::InvalidArgument(_)));
}
