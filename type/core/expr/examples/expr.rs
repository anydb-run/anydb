//! Flat expression IR, constant folding, single-row and batch evaluation.

use anydb_base::{ColumnView, Datum, OwnedDatum, VIEW_WORD_BIT};
use anydb_expr::{
  BinaryOp, ColumnSink, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, eval_batch_mask,
  eval_batch_project_into, eval_row,
};
use anydb_spi_type::SqlType;

/// Minimal dense `int4` column view for the example.
struct I32View {
  value_li: Vec<i32>,
  null_word_li: Vec<u64>,
}

impl I32View {
  fn from_opt_li(row_li: &[Option<i32>]) -> Self {
    let mut value_li = Vec::with_capacity(row_li.len());
    let mut null_word_li = vec![0_u64; row_li.len().div_ceil(VIEW_WORD_BIT)];
    for (row, value) in row_li.iter().enumerate() {
      match value {
        Some(v) => value_li.push(*v),
        None => {
          value_li.push(0);
          null_word_li[row / VIEW_WORD_BIT] |= 1_u64 << (row % VIEW_WORD_BIT);
        }
      }
    }
    Self {
      value_li,
      null_word_li,
    }
  }
}

impl ColumnView for I32View {
  fn row_len(&self) -> usize {
    self.value_li.len()
  }

  fn col_len(&self) -> usize {
    1
  }

  fn col_ty(&self, col: usize) -> Option<SqlType> {
    (col == 0).then_some(SqlType::Int4)
  }

  fn is_null(&self, col: usize, row: usize) -> bool {
    col == 0 && ((self.null_word_li[row / VIEW_WORD_BIT] >> (row % VIEW_WORD_BIT)) & 1) != 0
  }

  fn is_dense(&self) -> bool {
    true
  }

  fn i32_lane(&self, col: usize) -> Option<&[i32]> {
    (col == 0).then_some(self.value_li.as_slice())
  }

  fn null_word_li(&self, col: usize) -> Option<&[u64]> {
    (col == 0).then_some(self.null_word_li.as_slice())
  }
}

/// Sink collecting projected values into owning datums.
#[derive(Default)]
struct OwnedSink {
  value_li: Vec<OwnedDatum>,
}

impl ColumnSink for OwnedSink {
  fn push_null(&mut self) -> anydb_expr::Result<()> {
    self.value_li.push(OwnedDatum::Null);
    Ok(())
  }

  fn push_i32(&mut self, value: i32) -> anydb_expr::Result<()> {
    self.value_li.push(OwnedDatum::Int4(value));
    Ok(())
  }

  fn push_i64(&mut self, value: i64) -> anydb_expr::Result<()> {
    self.value_li.push(OwnedDatum::Int8(value));
    Ok(())
  }

  fn push_f32(&mut self, value: f32) -> anydb_expr::Result<()> {
    self.value_li.push(OwnedDatum::Float4(value));
    Ok(())
  }

  fn push_f64(&mut self, value: f64) -> anydb_expr::Result<()> {
    self.value_li.push(OwnedDatum::Float8(value));
    Ok(())
  }
}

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

  // Columnar: evaluate directly over a read-only `ColumnView`.
  let view = I32View::from_opt_li(&[Some(3), Some(9), None]);

  // Projection: evaluate `column + 3` for every row and collect owning values.
  let project = ExprIr::from_node_li(ROW_NODE_LI);
  let mut sink = OwnedSink::default();
  assert!(eval_batch_project_into(
    &project,
    ExprId(2),
    &view,
    &[],
    EvalPolicy::PG,
    &mut sink,
  )?);
  assert_eq!(
    sink.value_li,
    vec![OwnedDatum::Int4(6), OwnedDatum::Int4(12), OwnedDatum::Null]
  );

  // Filter: returns a 64-bit word mask with one bit per matching logical row.
  let filter = ExprIr::from_node_li(FILTER_NODE_LI);
  let mask = eval_batch_mask(&filter, ExprId(2), &view, &[])?.expect("simd filter");
  let selected: Vec<usize> = (0..view.row_len())
    .filter(|row| ((mask[row / VIEW_WORD_BIT] >> (row % VIEW_WORD_BIT)) & 1) != 0)
    .collect();
  assert_eq!(selected, vec![1]);
  Ok(())
}
