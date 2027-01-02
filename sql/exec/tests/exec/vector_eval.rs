//! Vectorized evaluation over executor column batches.

use anydb_base::{Datum, OwnedDatum, SqlDecimal};
use anydb_exec::DataChunk;
use anydb_expr::{
  BinaryOp, ColumnSink, EvalPolicy, ExprId, ExprIr, ExprNode, eval_batch_mask,
  eval_batch_project_into, is_pure_vectorizable,
};
use anydb_spi_type::SqlType;

/// Sink that keeps projected values for assertions.
#[derive(Default)]
struct CollectSink {
  value_li: Vec<Option<i32>>,
}

impl ColumnSink for CollectSink {
  fn push_null(&mut self) -> anydb_expr::Result<()> {
    self.value_li.push(None);
    Ok(())
  }

  fn push_i32(&mut self, value: i32) -> anydb_expr::Result<()> {
    self.value_li.push(Some(value));
    Ok(())
  }

  fn push_i64(&mut self, _value: i64) -> anydb_expr::Result<()> {
    Ok(())
  }

  fn push_f32(&mut self, _value: f32) -> anydb_expr::Result<()> {
    Ok(())
  }

  fn push_f64(&mut self, _value: f64) -> anydb_expr::Result<()> {
    Ok(())
  }
}

fn int4_chunk(value_li: &[Option<i32>]) -> DataChunk {
  let col_li = vec![
    value_li
      .iter()
      .map(|value| value.map_or(OwnedDatum::Null, OwnedDatum::Int4))
      .collect(),
  ];
  DataChunk::from_column(vec![SqlType::Int4], col_li).expect("chunk")
}

fn selected_rows(mask: &[u64], row_len: usize) -> Vec<usize> {
  (0..row_len)
    .filter(|row| {
      mask
        .get(row / 64)
        .is_some_and(|word| word & (1_u64 << (row % 64)) != 0)
    })
    .collect()
}

#[test]
fn filter_mask_matches_expected_rows() {
  let chunk = int4_chunk(&[Some(1), Some(7), None, Some(9), Some(-2)]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(5),
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: ExprId(0),
      right: ExprId(1),
    },
    ExprNode::Not(ExprId(2)),
  ];
  let ir = ExprIr::from_node_li(&node_li);
  assert!(is_pure_vectorizable(&ir, ExprId(3)));
  let mask = eval_batch_mask(&ir, ExprId(3), &chunk, &[])
    .expect("mask")
    .expect("vector path");
  // `NOT (col > 5)` keeps the `NULL` row `UNKNOWN`, so only the known
  // `TRUE` rows survive the filter.
  assert_eq!(selected_rows(&mask, chunk.row_len()), vec![0, 4]);
}

#[test]
fn filter_mask_respects_sparse_selection() {
  let mut chunk = int4_chunk(&[Some(1), Some(7), Some(2), Some(9)]);
  chunk.select_mask(&[0b0101]).expect("selection");
  assert_eq!(chunk.row_len(), 2);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(0),
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let mask = eval_batch_mask(&ir, ExprId(2), &chunk, &[])
    .expect("mask")
    .expect("vector path");
  assert_eq!(selected_rows(&mask, chunk.row_len()), vec![0, 1]);

  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(2),
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let mask = eval_batch_mask(&ir, ExprId(2), &chunk, &[])
    .expect("mask")
    .expect("vector path");
  assert_eq!(selected_rows(&mask, chunk.row_len()), vec![0]);
}

#[test]
fn project_writes_values_and_nulls() {
  let chunk = int4_chunk(&[Some(1), None, Some(30)]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(10),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let mut sink = CollectSink::default();
  let handled = eval_batch_project_into(&ir, ExprId(2), &chunk, &[], EvalPolicy::PG, &mut sink)
    .expect("project");
  assert!(handled);
  assert_eq!(sink.value_li, vec![Some(11), None, Some(40)]);
}

#[test]
fn project_reports_overflow() {
  let chunk = int4_chunk(&[Some(i32::MAX)]);
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Int4(1),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let mut sink = CollectSink::default();
  assert!(matches!(
    eval_batch_project_into(&ir, ExprId(2), &chunk, &[], EvalPolicy::PG, &mut sink),
    Err(anydb_expr::Error::NumericOutOfRange(_))
  ));
}

#[test]
fn float8_column_compares_wide_lane() {
  let col_li = vec![
    (0..20)
      .map(|index| OwnedDatum::Float8(f64::from(index) + 0.5))
      .collect(),
  ];
  let chunk = DataChunk::from_column(vec![SqlType::Float8], col_li).expect("chunk");
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Float8(9.0),
    ExprNode::Binary {
      op: BinaryOp::Ge,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let mask = eval_batch_mask(&ir, ExprId(2), &chunk, &[])
    .expect("mask")
    .expect("vector path");
  assert_eq!(
    selected_rows(&mask, chunk.row_len()),
    (9..20).collect::<Vec<_>>()
  );
}

#[test]
fn compact_lanes_round_trip() {
  let int128 = i128::MIN + 7;
  let uint128 = u128::MAX - 3;
  let col_li = vec![
    vec![
      OwnedDatum::Int128(int128.into()),
      OwnedDatum::Null,
      OwnedDatum::Null,
    ],
    vec![
      OwnedDatum::Uint128(uint128.into()),
      OwnedDatum::Null,
      OwnedDatum::Null,
    ],
    vec![
      OwnedDatum::TimeTz(3_600_000_000, 28_800),
      OwnedDatum::Null,
      OwnedDatum::Null,
    ],
    vec![
      OwnedDatum::Bool(true),
      OwnedDatum::Null,
      OwnedDatum::Bool(false),
    ],
  ];
  let chunk = DataChunk::from_column(
    vec![
      SqlType::Int128,
      SqlType::Uint128,
      SqlType::TimeTz,
      SqlType::Bool,
    ],
    col_li,
  )
  .expect("chunk");
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int128(int128.into())));
  assert_eq!(chunk.owned(0, 1), Some(OwnedDatum::Uint128(uint128.into())));
  assert_eq!(
    chunk.owned(0, 2),
    Some(OwnedDatum::TimeTz(3_600_000_000, 28_800))
  );
  assert!(matches!(chunk.datum(0, 3), Some(Datum::Bool(true))));
  assert!(matches!(chunk.datum(1, 3), Some(Datum::Null)));
  assert!(matches!(chunk.datum(2, 3), Some(Datum::Bool(false))));
  // Bool values are bit-packed: three rows fit in one value word.
  assert!(chunk.byte_len() < 200);
}

#[test]
fn wide_numeric_falls_back_to_owned_lane() {
  // A coefficient beyond the inline 38-digit decimal range must stay exact.
  let text = "12345678901234567890123456789012345678901234567890";
  let wide: bigdecimal::BigDecimal = text.parse().expect("decimal");
  let value = SqlDecimal::finite(wide);
  assert!(!value.is_small());
  let chunk = DataChunk::from_column(
    vec![SqlType::Numeric],
    vec![vec![OwnedDatum::Numeric(value.clone())]],
  )
  .expect("chunk");
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Numeric(value)));
}

#[test]
fn gv6_99_sparse_bool_eval_batch_mask_uses_physical_rows() {
  // Select only physical rows 2 and 3 (`0b1100`): logical index 0 -> phys 2,
  // logical index 1 -> phys 3. Double indirection would panic (`sel[2]` OOB).
  let mut chunk = DataChunk::from_column(
    vec![SqlType::Bool],
    vec![vec![
      OwnedDatum::Bool(true),
      OwnedDatum::Bool(false),
      OwnedDatum::Bool(false),
      OwnedDatum::Bool(true),
    ]],
  )
  .expect("bool chunk");
  chunk.select_mask(&[0b1100]).expect("select_mask");
  assert_eq!(chunk.row_len(), 2);

  let ir = ExprIr::from_node_li(&[ExprNode::Column(0), ExprNode::Not(ExprId(0))]);
  let mask = eval_batch_mask(&ir, ExprId(1), &chunk, &[])
    .expect("eval_batch_mask")
    .expect("vector path");
  // phys 2 = false -> NOT false = true (logical row 0)
  // phys 3 = true  -> NOT true  = false
  assert_eq!(selected_rows(&mask, chunk.row_len()), vec![0]);

  // Also check sparse bool column with NULLs (`[Some(true), Some(false), None, Some(true)]`).
  let mut nullable_chunk = DataChunk::from_column(
    vec![SqlType::Bool, SqlType::Int4],
    vec![
      vec![
        OwnedDatum::Bool(false),
        OwnedDatum::Bool(true),
        OwnedDatum::Null,
        OwnedDatum::Bool(true),
      ],
      vec![
        OwnedDatum::Int4(10),
        OwnedDatum::Int4(20),
        OwnedDatum::Int4(30),
        OwnedDatum::Int4(40),
      ],
    ],
  )
  .expect("nullable bool chunk");
  nullable_chunk
    .select_mask(&[0b1100])
    .expect("select_mask nullable");
  let ir_and = ExprIr::from_node_li(&[
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Int4(35),
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: ExprId(1),
      right: ExprId(2),
    },
    ExprNode::And(ExprId(0), ExprId(3)),
  ]);
  let and_mask = eval_batch_mask(&ir_and, ExprId(4), &nullable_chunk, &[])
    .expect("and_mask")
    .expect("vector path");
  // logical 0 -> phys 2 (NULL, 30) -> UNKNOWN; logical 1 -> phys 3 (true, 40 > 35) -> true.
  assert_eq!(selected_rows(&and_mask, nullable_chunk.row_len()), vec![1]);
}
