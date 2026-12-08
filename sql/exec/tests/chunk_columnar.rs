//! Columnar `DataChunk` storage, cursors and row interop.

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
fn columnar_storage_round_trips_rows() -> TestResult {
  let chunk = chunk()?;
  assert_eq!(chunk.row_len(), 3);
  assert_eq!(chunk.col_len(), 2);
  assert_eq!(
    chunk.col_slice(0).map(<[OwnedDatum]>::len),
    Some(3),
    "first lane holds every row"
  );
  assert_eq!(chunk.value(1, 1), Some(&OwnedDatum::Text("b".into())));
  let row_li = chunk.into_row_li();
  assert_eq!(
    row_li,
    vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("a".into())],
      vec![OwnedDatum::Int8(2), OwnedDatum::Text("b".into())],
      vec![OwnedDatum::Int8(3), OwnedDatum::Text("c".into())],
    ]
  );
  Ok(())
}

#[test]
fn split_front_preserves_both_halves() -> TestResult {
  let mut chunk = chunk()?;
  let head = chunk.split_off_front(2)?.ok_or("head is missing")?;
  assert_eq!(head.row_len(), 2);
  assert_eq!(head.value(0, 0), Some(&OwnedDatum::Int8(1)));
  assert_eq!(head.value(1, 0), Some(&OwnedDatum::Int8(2)));
  assert_eq!(chunk.row_len(), 1);
  assert_eq!(chunk.value(0, 0), Some(&OwnedDatum::Int8(3)));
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
    chunk.col_slice(1),
    Some(&[OwnedDatum::Bool(true), OwnedDatum::Bool(false)][..])
  );
  chunk.retain(|index, _| index == 1);
  assert_eq!(chunk.row_len(), 1);
  assert_eq!(chunk.value(0, 0), Some(&OwnedDatum::Int8(2)));
  Ok(())
}

#[test]
fn zero_width_batch_counts_rows() -> TestResult {
  let mut chunk = DataChunk::new(Vec::new());
  chunk.push_row(Vec::new())?;
  chunk.push_row(Vec::new())?;
  assert_eq!(chunk.row_len(), 2);
  assert!(chunk.col_slice(0).is_none());
  assert_eq!(chunk.into_row_li(), vec![Vec::new(), Vec::new()]);
  Ok(())
}
