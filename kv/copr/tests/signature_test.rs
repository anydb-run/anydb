//! Typed `ScalarFuncSig` selection at the public compilation boundary.

use anydb_base::SqlType;
use anydb_copr::compile_expr_ir;
use anydb_expr::{
  BinaryOp, ColumnHint, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, SchemaHint, UnaryOp,
};
use anydb_kv::{KvResult, field_tp::TP_LONG_LONG};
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

#[test]
fn type_mod_cast_is_rejected() -> KvResult<()> {
  let hint_li = [ColumnHint::new(SqlType::Text)];
  for (to, type_mod) in [
    (SqlType::Varchar, 6),
    (SqlType::Char, 6),
    (SqlType::Bpchar, 8),
    (SqlType::Bit, 8),
    (SqlType::VarBit, 8),
    (SqlType::Numeric, 655_364),
  ] {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Cast {
        arg: ExprId(0),
        to,
        type_mod,
      },
    ];
    assert!(
      compile(&node_li, &[], ExprId(1), &hint_li).is_err(),
      "typed cast to {to:?} must not compile"
    );
  }
  let plain = [
    ExprNode::Column(0),
    ExprNode::Cast {
      arg: ExprId(0),
      to: SqlType::Varchar,
      type_mod: -1,
    },
  ];
  compile(&plain, &[], ExprId(1), &hint_li)?;
  Ok(())
}

#[test]
fn lower_and_upper_do_not_compile_to_identity_signatures() {
  let hint_li = [ColumnHint::new(SqlType::Text)];
  for func in [FuncId::Lower, FuncId::Upper] {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::FuncCall {
        id: func,
        arg_li: 0..1,
      },
    ];
    assert!(
      compile(&node_li, &[ExprId(0)], ExprId(1), &hint_li).is_err(),
      "{func:?} must not compile to TiKV's identity signature"
    );
  }
}

#[test]
fn date_column_comparison_uses_stored_int_wire() -> KvResult<()> {
  let hint_li = [
    ColumnHint::new(SqlType::Date),
    ColumnHint::new(SqlType::Date),
  ];
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let expr = compile(&node_li, &[], ExprId(2), &hint_li)?;
  assert_eq!(expr.sig, ScalarFuncSig::Ltint as i32);
  for child in &expr.child_li {
    let field = child.field_type.as_ref().expect("child field type");
    assert_eq!(field.tp, TP_LONG_LONG);
  }
  Ok(())
}

#[test]
fn timestamp_column_equality_uses_stored_int_wire() -> KvResult<()> {
  let hint_li = [
    ColumnHint::new(SqlType::Timestamp),
    ColumnHint::new(SqlType::Timestamp),
  ];
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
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
fn date_is_null_uses_stored_int_wire() -> KvResult<()> {
  let hint_li = [ColumnHint::new(SqlType::Date)];
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Unary {
      op: UnaryOp::IsNull,
      arg: ExprId(0),
    },
  ];
  let expr = compile(&node_li, &[], ExprId(1), &hint_li)?;
  assert_eq!(expr.sig, ScalarFuncSig::IntIsNull as i32);
  let child = &expr.child_li[0];
  let field = child.field_type.as_ref().expect("child field type");
  assert_eq!(field.tp, TP_LONG_LONG);
  Ok(())
}
