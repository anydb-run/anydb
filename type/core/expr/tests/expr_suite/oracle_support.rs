//! Shared helpers for the Oracle dialect test targets.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, eval_row};

#[path = "shared.rs"]
mod shared;

pub use shared::text_of;

/// Evaluates one expression under the Oracle expression policy.
pub fn eval_expr(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: usize,
) -> anydb_expr::Result<OwnedDatum> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(&[], &[]).with_policy(EvalPolicy::ORACLE);
  eval_row(&ir, ExprId(u32::try_from(root).unwrap_or(0)), &ctx).map(Datum::into_owned)
}

/// Evaluates one built-in with leaf literal arguments.
pub fn eval_args(id: FuncId, arg_li: &[ExprNode]) -> anydb_expr::Result<OwnedDatum> {
  let mut node_li = arg_li.to_vec();
  let root = node_li.len();
  node_li.push(ExprNode::FuncCall {
    id,
    arg_li: 0..u32::try_from(arg_li.len()).unwrap_or(0),
  });
  let arg_id_li: Vec<ExprId> = (0..arg_li.len())
    .map(|index| ExprId(u32::try_from(index).unwrap_or(0)))
    .collect();
  eval_expr(&node_li, &arg_id_li, root)
}
