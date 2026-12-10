//! Zero-based subscripting of `oidvector` / `int2vector` catalog columns.

use anydb_base::{Datum, OwnedDatum, SqlArray};
use anydb_expr::{EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};

fn eval(node_li: &[ExprNode], arg_li: &[ExprId], root: ExprId) -> OwnedDatum {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, root, &ctx).expect("eval").into_owned()
}

fn get(text: &'static str, index: i32) -> OwnedDatum {
  let node_li = [
    ExprNode::Text(text),
    ExprNode::Int4(index),
    ExprNode::FuncCall {
      id: FuncId::ArrayGet,
      arg_li: 0..2,
    },
  ];
  eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2))
}

#[test]
fn oidvector_text_is_indexed_from_zero() {
  assert_eq!(get("25 23", 0), OwnedDatum::Oid(25));
  assert_eq!(get("25 23", 1), OwnedDatum::Oid(23));
  // `proargtypes` has an empty vector for a zero-argument function; a
  // subscript past the end is SQL NULL rather than an error.
  assert_eq!(get("", 0), OwnedDatum::Null);
  assert_eq!(get("25 23", 2), OwnedDatum::Null);
  assert_eq!(get("25 23", -1), OwnedDatum::Null);
}

#[test]
fn int2vector_negative_elements_keep_their_width() {
  assert_eq!(get("-1 5", 0), OwnedDatum::Int2(-1));
  assert_eq!(get("-1 5", 1), OwnedDatum::Int2(5));
}

#[test]
fn non_vector_text_is_not_subscriptable() {
  let node_li = [
    ExprNode::Text("not a vector"),
    ExprNode::Int4(0),
    ExprNode::FuncCall {
      id: FuncId::ArrayGet,
      arg_li: 0..2,
    },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0), ExprId(1)]);
  let ctx = EvalCtx::new(&[], &[]);
  assert!(eval_row(&ir, ExprId(2), &ctx).is_err());
}

#[test]
fn packed_arrays_keep_their_declared_lower_bound() {
  // A plain array starts at subscript 1, so the packed value is reached at 1.
  let array = SqlArray::from_i32_slice(&[7, 8]).expect("array");
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(1),
    ExprNode::FuncCall {
      id: FuncId::ArrayGet,
      arg_li: 0..2,
    },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0), ExprId(1)]);
  let col_li = [Datum::Array(array.as_ref())];
  let ctx = EvalCtx::new(&col_li, &[]);
  assert_eq!(
    eval_row(&ir, ExprId(2), &ctx).expect("eval").into_owned(),
    OwnedDatum::Int4(7)
  );
}
