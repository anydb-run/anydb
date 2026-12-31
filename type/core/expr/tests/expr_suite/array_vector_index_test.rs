//! Zero-based subscripting of `oidvector` / `int2vector` catalog columns.

use anydb_base::{Datum, OwnedDatum, SqlArray};
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};
use anydb_spi_type::SqlType;

fn eval(node_li: &[ExprNode], arg_li: &[ExprId], root: ExprId) -> OwnedDatum {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, root, &ctx).expect("eval").into_owned()
}

fn get(func: FuncId, text: &'static str, index: i32) -> OwnedDatum {
  let node_li = [
    ExprNode::Text(text),
    ExprNode::Int4(index),
    ExprNode::FuncCall {
      id: func,
      arg_li: 0..2,
    },
  ];
  eval(&node_li, &[ExprId(0), ExprId(1)], ExprId(2))
}

#[test]
fn oidvector_text_is_indexed_from_zero() {
  let oid = |text, index| get(FuncId::OidVectorGet, text, index);
  assert_eq!(oid("25 23", 0), OwnedDatum::Oid(25));
  assert_eq!(oid("25 23", 1), OwnedDatum::Oid(23));
  // `proargtypes` has an empty vector for a zero-argument function; a
  // subscript past the end is SQL NULL rather than an error.
  assert_eq!(oid("", 0), OwnedDatum::Null);
  assert_eq!(oid("25 23", 2), OwnedDatum::Null);
  assert_eq!(oid("25 23", -1), OwnedDatum::Null);
  // An `oidvector` cannot carry a negative element.
  let node_li = [
    ExprNode::Text("-1 5"),
    ExprNode::Int4(0),
    ExprNode::FuncCall {
      id: FuncId::OidVectorGet,
      arg_li: 0..2,
    },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0), ExprId(1)]);
  let ctx = EvalCtx::new(&[], &[]);
  assert!(matches!(
    eval_row(&ir, ExprId(2), &ctx),
    Err(Error::TypeMismatch(_))
  ));
}

#[test]
fn int2vector_keeps_the_int2_width_for_non_negative_elements() {
  let int2 = |text, index| get(FuncId::Int2VectorGet, text, index);
  // A `stxkeys`/`indkey` vector normally holds non-negative attnums; the
  // accessor must not widen them to `oid`.
  assert_eq!(int2("1 2", 0), OwnedDatum::Int2(1));
  assert_eq!(int2("1 2", 1), OwnedDatum::Int2(2));
  assert_eq!(int2("-1 5", 0), OwnedDatum::Int2(-1));
  assert_eq!(int2("1 2", 2), OwnedDatum::Null);
}

#[test]
fn text_casts_to_the_vector_payload() {
  let node_li = [
    ExprNode::Text("1 2"),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Int2Vector,
      type_mod: -1,
    },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0)]);
  let ctx = EvalCtx::new(&[], &[]);
  assert_eq!(
    eval_row(&ir, ExprId(1), &ctx).expect("cast").into_owned(),
    OwnedDatum::Text("1 2".into())
  );
}

#[test]
fn vector_text_casts_round_trip() {
  use anydb_expr::{CastContext, can_cast};
  for ty in [SqlType::Int2Vector, SqlType::OidVector] {
    assert!(can_cast(SqlType::Text, ty, CastContext::Explicit));
    assert!(can_cast(ty, SqlType::Text, CastContext::Assignment));
  }
}

#[test]
fn vector_errors_and_array_access_stay_separate() {
  // Malformed vector text is rejected instead of falling back to an array.
  for func in [FuncId::Int2VectorGet, FuncId::OidVectorGet] {
    let node_li = [
      ExprNode::Text("not a vector"),
      ExprNode::Int4(0),
      ExprNode::FuncCall {
        id: func,
        arg_li: 0..2,
      },
    ];
    let ir = ExprIr::new(&node_li, &[ExprId(0), ExprId(1)]);
    let ctx = EvalCtx::new(&[], &[]);
    assert!(matches!(
      eval_row(&ir, ExprId(2), &ctx),
      Err(Error::TypeMismatch(_))
    ));
  }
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
