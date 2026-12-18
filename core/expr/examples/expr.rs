//! Flat expression IR, constant folding, single-row and batch evaluation.

use anydb_base::{BatchChunk, Datum, OwnedDatum, SqlType};
use anydb_expr::{
  BinaryOp, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, eval_batch, eval_batch_project, eval_row,
};

/// A constant expression: `2 + 3`.
const SUM_NODE_LI: &[ExprNode] = &[
  ExprNode::Int4(2),
  ExprNode::Int4(3),
  ExprNode::Binary {
    op: BinaryOp::Add,
    left: ExprId(0),
    right: ExprId(1),
  },
];

/// The same tree in read-only memory.
const SUM: ExprIr<'static> = ExprIr::from_node_li(SUM_NODE_LI);

/// Constant folding runs at compile time.
const SUM_FOLDED: Option<i64> = SUM.fold_i64(ExprId(2));

/// A row expression: `column + 3`.
const ROW_NODE_LI: &[ExprNode] = &[
  ExprNode::Column(0),
  ExprNode::Int4(3),
  ExprNode::Binary {
    op: BinaryOp::Add,
    left: ExprId(0),
    right: ExprId(1),
  },
];

/// A filter: `column > 5`.
const FILTER_NODE_LI: &[ExprNode] = &[
  ExprNode::Column(0),
  ExprNode::Int4(5),
  ExprNode::Binary {
    op: BinaryOp::Gt,
    left: ExprId(0),
    right: ExprId(1),
  },
];

fn main() -> Result<(), anydb_expr::Error> {
  assert_eq!(SUM_FOLDED, Some(5));

  // Single row: the column is supplied by the evaluation context.
  let row = [Datum::Int4(7)];
  let ctx = EvalCtx::new(&row, &[]);
  let row_expr = ExprIr::from_node_li(ROW_NODE_LI);
  assert_eq!(eval_row(&row_expr, ExprId(2), &ctx)?, Datum::Int4(10));

  // Columnar: the same filter runs over a micro-batch and updates SelVec.
  let mut batch = BatchChunk::new(&[SqlType::Int4])?;
  batch.push_row(&[Datum::Int4(3)])?;
  batch.push_row(&[Datum::Int4(9)])?;
  batch.push_row(&[Datum::Null])?;

  // Projection: evaluate `column + 3` for every row and collect owning values.
  let project = ExprIr::from_node_li(ROW_NODE_LI);
  let projected = eval_batch_project(&project, ExprId(2), &batch, &[], EvalPolicy::PG)?;
  assert_eq!(
    projected,
    vec![OwnedDatum::Int4(6), OwnedDatum::Int4(12), OwnedDatum::Null]
  );

  let filter = ExprIr::from_node_li(FILTER_NODE_LI);
  eval_batch(&filter, ExprId(2), &mut batch, &[], EvalPolicy::PG)?;
  assert_eq!(batch.selected().collect::<Vec<_>>(), vec![1]);
  Ok(())
}
