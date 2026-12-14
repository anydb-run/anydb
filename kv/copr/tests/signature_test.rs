//! Typed `ScalarFuncSig` selection at the public compilation boundary.

use anydb_base::SqlType;
use anydb_copr::compile_expr_ir;
use anydb_expr::{BinaryOp, ColumnHint, EvalPolicy, ExprId, ExprIr, ExprNode, SchemaHint, UnaryOp};
use anydb_kv::KvResult;
use anydb_kv_proto::tipb::{Expr, ScalarFuncSig};

/// Compiles one expression with the given column hints.
fn compile(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  hint_li: &[ColumnHint],
) -> KvResult<Expr> {
  let ir = ExprIr::new(node_li, arg_li);
  let hint = SchemaHint::new(hint_li, &[]);
  compile_expr_ir(&ir, root, &hint, EvalPolicy::PG)
}

#[test]
fn integer_comparison_uses_int_signature() -> KvResult<()> {
  let hint_li = [ColumnHint::new(SqlType::Int8)];
  let node_li = [
    ExprNode::Int8(1),
    ExprNode::Column(0),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let expr = compile(&node_li, &[], ExprId(2), &hint_li)?;
  assert_eq!(expr.sig, ScalarFuncSig::Eqint as i32);
  Ok(())
}

#[test]
fn real_negation_uses_real_signature() -> KvResult<()> {
  let hint_li = [ColumnHint::new(SqlType::Float8)];
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Unary {
      op: UnaryOp::Neg,
      arg: ExprId(0),
    },
  ];
  let expr = compile(&node_li, &[], ExprId(1), &hint_li)?;
  assert_eq!(expr.sig, ScalarFuncSig::UnaryMinusReal as i32);
  Ok(())
}

#[test]
fn integer_to_real_cast_uses_int_signature() -> KvResult<()> {
  let hint_li = [ColumnHint::new(SqlType::Int4)];
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Cast {
      to: SqlType::Float8,
      type_mod: -1,
      arg: ExprId(0),
    },
  ];
  let expr = compile(&node_li, &[], ExprId(1), &hint_li)?;
  assert_eq!(expr.sig, ScalarFuncSig::CastIntAsReal as i32);
  Ok(())
}
