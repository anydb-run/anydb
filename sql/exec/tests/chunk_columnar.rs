//! Typed columnar `DataChunk` storage, cursors and row interop.

use std::error;

use anydb_base::{OwnedDatum, SqlType};
use anydb_exec::DataChunk;

type TestResult = Result<(), Box<dyn error::Error>>;

fn chunk() -> Result<DataChunk, Box<dyn error::Error>> {
  DataChunk::from_column(
    vec![SqlType::Int8, SqlType::Text],
    vec![
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(3),
      ],
      vec![
        OwnedDatum::Text("a".into()),
        OwnedDatum::Text("b".into()),
        OwnedDatum::Text("c".into()),
      ],
    ],
  )
  .map_err(Into::into)
}

#[test]
fn columnar_storage_round_trip() -> TestResult {
  let chunk = chunk()?;
  assert_eq!(chunk.row_len(), 3);
  assert_eq!(chunk.col_len(), 2);
  assert_eq!(chunk.owned(1, 1), Some(OwnedDatum::Text("b".into())));
  assert_eq!(
    chunk.row_iter().collect::<Vec<_>>(),
    vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("a".into())],
      vec![OwnedDatum::Int8(2), OwnedDatum::Text("b".into())],
      vec![OwnedDatum::Int8(3), OwnedDatum::Text("c".into())],
    ]
  );
  Ok(())
}

#[test]
fn split_front_preserves_both_half() -> TestResult {
  let mut chunk = chunk()?;
  let head = chunk.split_off_front(2)?.ok_or("head is missing")?;
  assert_eq!(head.row_len(), 2);
  assert_eq!(head.owned(0, 0), Some(OwnedDatum::Int8(1)));
  assert_eq!(head.owned(1, 0), Some(OwnedDatum::Int8(2)));
  assert_eq!(chunk.row_len(), 1);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int8(3)));
  // The full split hands the whole batch to the head without losing the cursor.
  let mut rest = chunk.clone();
  let head = rest.split_off_front(1)?.ok_or("full head is missing")?;
  assert_eq!(head.row_len(), 1);
  assert!(rest.is_empty());
  Ok(())
}

#[test]
fn push_retain_and_truncate_keep_alignment() -> TestResult {
  let mut chunk = DataChunk::new(vec![SqlType::Int8, SqlType::Bool]);
  chunk.push_row(vec![OwnedDatum::Int8(1), OwnedDatum::Bool(true)])?;
  chunk.push_row(vec![OwnedDatum::Int8(2), OwnedDatum::Bool(false)])?;
  chunk.push_row(vec![OwnedDatum::Int8(3), OwnedDatum::Bool(true)])?;
  assert_eq!(chunk.row_len(), 3);
  chunk.truncate(2);
  assert_eq!(chunk.row_len(), 2);
  assert_eq!(
    (0..chunk.row_len())
      .map(|row| chunk.owned(row, 1).unwrap_or(OwnedDatum::Null))
      .collect::<Vec<_>>(),
    vec![OwnedDatum::Bool(true), OwnedDatum::Bool(false)]
  );
  chunk.retain(|index, _| index == 1)?;
  assert_eq!(chunk.row_len(), 1);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int8(2)));
  Ok(())
}

#[test]
fn zero_width_batch_counts_row() -> TestResult {
  let mut chunk = DataChunk::new(Vec::new());
  chunk.push_row(Vec::new())?;
  chunk.push_row(Vec::new())?;
  assert_eq!(chunk.row_len(), 2);
  assert_eq!(chunk.owned(0, 0), None);
  assert_eq!(
    chunk.row_iter().collect::<Vec<_>>(),
    vec![Vec::new(), Vec::new()]
  );
  Ok(())
}

#[test]
fn selection_narrows_without_copying_value() -> TestResult {
  let mut chunk = chunk()?;
  // Keep the first and the last row through the zero-copy selection path.
  chunk.select_mask(&[0b101])?;
  assert_eq!(chunk.row_len(), 2);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int8(1)));
  assert_eq!(chunk.owned(1, 0), Some(OwnedDatum::Int8(3)));
  assert_eq!(chunk.owned(0, 1), Some(OwnedDatum::Text("a".into())));
  assert_eq!(chunk.owned(1, 1), Some(OwnedDatum::Text("c".into())));
  // Splitting a selected batch keeps the selection order.
  let head = chunk.split_off_front(1)?.ok_or("head is missing")?;
  assert_eq!(head.owned(0, 0), Some(OwnedDatum::Int8(1)));
  assert_eq!(chunk.row_len(), 1);
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int8(3)));
  Ok(())
}

#[test]
fn null_slot_keeps_lane_alignment() -> TestResult {
  let chunk = DataChunk::from_column(
    vec![SqlType::Int8, SqlType::Text],
    vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Null, OwnedDatum::Int8(3)],
      vec![
        OwnedDatum::Null,
        OwnedDatum::Text("b".into()),
        OwnedDatum::Null,
      ],
    ],
  )?;
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int8(1)));
  assert_eq!(chunk.owned(1, 0), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(2, 0), Some(OwnedDatum::Int8(3)));
  assert_eq!(chunk.owned(0, 1), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(1, 1), Some(OwnedDatum::Text("b".into())));
  assert_eq!(chunk.owned(2, 1), Some(OwnedDatum::Null));
  Ok(())
}

#[test]
fn typed_lane_keeps_native_value() -> TestResult {
  let chunk = DataChunk::from_column(
    vec![SqlType::Int2, SqlType::Float8, SqlType::Date, SqlType::Bool],
    vec![
      vec![OwnedDatum::Int2(-7)],
      vec![OwnedDatum::Float8(1.5)],
      vec![OwnedDatum::Date(19_000)],
      vec![OwnedDatum::Bool(true)],
    ],
  )?;
  assert_eq!(chunk.owned(0, 0), Some(OwnedDatum::Int2(-7)));
  assert_eq!(chunk.owned(0, 1), Some(OwnedDatum::Float8(1.5)));
  assert_eq!(chunk.owned(0, 2), Some(OwnedDatum::Date(19_000)));
  assert_eq!(chunk.owned(0, 3), Some(OwnedDatum::Bool(true)));
  Ok(())
}
