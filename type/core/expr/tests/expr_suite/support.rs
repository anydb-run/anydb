//! Shared helpers extracted from the expression test modules.
//! Exact duplicates only; behavior matches the per-file definitions.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{
  BinaryOp, Error, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, UnaryOp, eval_row,
};
use anydb_spi_type::SqlType;
use jiff::Timestamp;

/// Oracle semantics: empty string is `NULL` and `||` ignores `NULL`.
pub const ORACLE_POLICY: EvalPolicy = EvalPolicy {
  empty_str_is_null: true,
  concat_null_propagates: false,
  concat_fn_null_propagates: false,
  div_by_zero_null: false,
  overflow_saturate: false,
};

/// MariaDB semantics: division by zero yields `NULL` and overflow saturates.
pub const MARIADB_POLICY: EvalPolicy = EvalPolicy {
  empty_str_is_null: false,
  concat_null_propagates: true,
  concat_fn_null_propagates: true,
  div_by_zero_null: true,
  overflow_saturate: true,
};

pub fn binary(op: BinaryOp, left: ExprId, right: ExprId) -> ExprNode {
  ExprNode::Binary { op, left, right }
}

pub fn unary(op: UnaryOp, arg: ExprId) -> ExprNode {
  ExprNode::Unary { op, arg }
}

pub fn call_len(id: FuncId, arg_len: u32) -> ExprNode {
  ExprNode::FuncCall {
    id,
    arg_li: 0..arg_len,
  }
}

pub fn call_args(id: FuncId, arg_li: &[ExprId]) -> ExprNode {
  ExprNode::FuncCall {
    id,
    arg_li: 0..arg_li.len() as u32,
  }
}

pub fn call_params(id: FuncId, param_li: &[Datum<'_>]) -> Result<OwnedDatum, Error> {
  let mut node_li = Vec::with_capacity(param_li.len() + 1);
  let mut arg_li = Vec::with_capacity(param_li.len());
  for index in 0..param_li.len() {
    let slot = u32::try_from(index).expect("slot");
    node_li.push(ExprNode::Param(slot));
    arg_li.push(ExprId(slot));
  }
  let root = ExprId(u32::try_from(node_li.len()).expect("root"));
  let len = u32::try_from(arg_li.len()).expect("arg count");
  node_li.push(ExprNode::FuncCall { id, arg_li: 0..len });
  let ir = ExprIr::new(&node_li, &arg_li);
  let ctx = EvalCtx::new(&[], param_li);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

pub fn cast_at(index: u32, to: SqlType) -> ExprNode {
  ExprNode::Cast {
    arg: ExprId(index),
    to,
    type_mod: -1,
  }
}

pub fn eval(node_li: &[ExprNode], arg_li: &[ExprId], root: ExprId) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

pub fn eval_col(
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

pub fn stamp(text: &str) -> Timestamp {
  text.parse().expect("timestamp")
}
