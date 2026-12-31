//! Vector distance built-ins evaluated through the flat expression IR.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{Error, EvalCtx, ExprId, ExprIr, ExprNode, FuncId, Result, eval_row};

/// Evaluates a binary vector function over two column values.
fn eval_binary(id: FuncId, left: &[f32], right: &[f32]) -> Result<OwnedDatum> {
  let col_li = [Datum::Vector(left), Datum::Vector(right)];
  let ctx = EvalCtx::new(&col_li, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::FuncCall { id, arg_li: 0..2 },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&node_li, &arg_li);
  Ok(eval_row(&ir, ExprId(2), &ctx)?.into_owned())
}

/// Evaluates a unary vector function over one column value.
fn eval_unary(id: FuncId, value: &[f32]) -> Result<OwnedDatum> {
  let col_li = [Datum::Vector(value)];
  let ctx = EvalCtx::new(&col_li, &[]);
  let node_li = [ExprNode::Column(0), ExprNode::FuncCall { id, arg_li: 0..1 }];
  let arg_li = [ExprId(0)];
  let ir = ExprIr::new(&node_li, &arg_li);
  Ok(eval_row(&ir, ExprId(1), &ctx)?.into_owned())
}

#[test]
fn name_resolves_to_vector_builtin() {
  assert_eq!(
    FuncId::from_name("vec_l1_distance"),
    Some(FuncId::VecL1Distance)
  );
  assert_eq!(
    FuncId::from_name("vec_l2_distance"),
    Some(FuncId::VecL2Distance)
  );
  assert_eq!(
    FuncId::from_name("vec_cosine_distance"),
    Some(FuncId::VecCosineDistance)
  );
  assert_eq!(
    FuncId::from_name("vec_negative_inner_product"),
    Some(FuncId::VecNegativeInnerProduct)
  );
  assert_eq!(FuncId::from_name("vec_l2_norm"), Some(FuncId::VecL2Norm));
  assert_eq!(FuncId::from_name("vec_dims"), Some(FuncId::VecDims));
}

#[test]
fn distance_builtin_matches_expected() -> Result<()> {
  assert_eq!(
    eval_binary(FuncId::VecL1Distance, &[1.0, 2.0], &[4.0, 6.0])?,
    OwnedDatum::Float8(7.0)
  );
  assert_eq!(
    eval_binary(FuncId::VecL2Distance, &[1.0, 2.0], &[4.0, 6.0])?,
    OwnedDatum::Float8(5.0)
  );
  assert_eq!(
    eval_binary(FuncId::VecNegativeInnerProduct, &[1.0, 2.0], &[3.0, 4.0])?,
    OwnedDatum::Float8(-11.0)
  );
  let norm = eval_unary(FuncId::VecL2Norm, &[3.0, 4.0])?;
  assert!(matches!(norm, OwnedDatum::Float8(value) if value == 5.0));
  assert_eq!(
    eval_unary(FuncId::VecDims, &[1.0, 2.0, 3.0])?,
    OwnedDatum::Int4(3)
  );
  Ok(())
}

#[test]
fn cosine_distance_and_zero_vector() -> Result<()> {
  assert_eq!(
    eval_binary(FuncId::VecCosineDistance, &[1.0, 0.0], &[0.0, 1.0])?,
    OwnedDatum::Float8(1.0)
  );
  assert!(matches!(
    eval_binary(FuncId::VecCosineDistance, &[1.0, 0.0], &[0.0, 0.0])?,
    OwnedDatum::Float8(value) if value.is_nan()
  ));
  assert!(matches!(
    eval_binary(FuncId::VecCosineDistance, &[0.0, 0.0], &[0.0, 0.0])?,
    OwnedDatum::Float8(value) if value.is_nan()
  ));
  Ok(())
}

#[test]
fn dimension_mismatch_is_an_error() {
  assert!(matches!(
    eval_binary(FuncId::VecL2Distance, &[1.0], &[1.0, 2.0]),
    Err(Error::Tuple(_))
  ));
}

#[test]
fn non_vector_argument_is_rejected() {
  let col_li = [Datum::Int4(1), Datum::Int4(2)];
  let ctx = EvalCtx::new(&col_li, &[]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::FuncCall {
      id: FuncId::VecL2Distance,
      arg_li: 0..2,
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&node_li, &arg_li);
  assert!(matches!(
    eval_row(&ir, ExprId(2), &ctx),
    Err(Error::TypeMismatch(_))
  ));
}
