//! PostgreSQL array text literal casts into typed array datums.

use anydb_base::{Datum, OwnedDatum, SqlType};
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, eval_row};

fn cast_array(text: &'static str, to: SqlType) -> Result<OwnedDatum, Error> {
  let node_li = [ExprNode::Text(text), ExprNode::Cast { arg: ExprId(0), to }];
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
fn text_casts_to_typed_arrays() -> Result<(), Error> {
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
fn array_casts_convert_the_element_type() -> Result<(), Error> {
  let node_li = [
    ExprNode::Text("{1,2}"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int4Array,
    },
    ExprNode::Cast {
      arg: ExprId(1),
      to: SqlType::Int8Array,
    },
  ];
  let ir = ExprIr::new(&node_li, &[]);
  let ctx = EvalCtx::new(&[], &[]);
  let value = eval_row(&ir, ExprId(2), &ctx).map(Datum::into_owned)?;
  assert_eq!(array_text(value, SqlType::Int8), "{1,2}");
  Ok(())
}

#[test]
fn malformed_typed_array_literals_are_rejected() -> Result<(), Error> {
  assert!(cast_array("{1,x}", SqlType::Int4Array).is_err());
  assert!(cast_array("{1,2", SqlType::Int4Array).is_err());
  Ok(())
}
