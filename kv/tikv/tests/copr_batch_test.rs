//! Flat `CoprBatch` layout invariants and in-place row transforms.

use std::error;

use anydb_kv::{CoprBatch, CoprValue, KvError};

type TestResult = Result<(), Box<dyn error::Error>>;

fn row(index: i64) -> (Vec<u8>, Vec<CoprValue>) {
  (
    format!("h{index}").into_bytes(),
    vec![CoprValue::Int(index), CoprValue::Null],
  )
}

fn batch_of(row_cnt: i64) -> Result<CoprBatch, KvError> {
  let mut batch = CoprBatch::default();
  for index in 0..row_cnt {
    let (handle, col_li) = row(index);
    batch.push_row_owned(handle, col_li)?;
  }
  Ok(batch)
}

fn handle_li(batch: &CoprBatch) -> Vec<&[u8]> {
  batch.row_li_iter().map(|row| row.handle).collect()
}

fn value_li(batch: &CoprBatch) -> Vec<i64> {
  batch
    .row_li_iter()
    .filter_map(|row| row.col_li.first().and_then(CoprValue::as_i64))
    .collect()
}

#[test]
fn push_row_establishes_width_and_accumulates_handle_offsets() -> TestResult {
  let batch = batch_of(3)?;
  assert_eq!(batch.col_cnt, 2);
  assert_eq!(batch.row_cnt(), 3);
  assert_eq!(batch.handle_off, [0, 2, 4, 6]);
  assert_eq!(handle_li(&batch), [b"h0", b"h1", b"h2"]);
  assert_eq!(value_li(&batch), [0, 1, 2]);
  batch.check_layout()?;
  Ok(())
}

#[test]
fn appending_the_first_non_empty_batch_moves_its_rows() -> TestResult {
  let mut out = CoprBatch::default();
  out.append(batch_of(2)?)?;
  assert_eq!(out.col_cnt, 2);
  assert_eq!(out.row_cnt(), 2);
  assert_eq!(handle_li(&out), [b"h0", b"h1"]);

  // A second batch is appended behind the first and keeps every offset valid.
  out.append(batch_of(2)?)?;
  assert_eq!(out.row_cnt(), 4);
  assert_eq!(handle_li(&out), [b"h0", b"h1", b"h0", b"h1"]);
  assert_eq!(out.handle_off, [0, 2, 4, 6, 8]);
  out.check_layout()?;
  Ok(())
}

#[test]
fn appending_an_empty_batch_keeps_the_existing_width() -> TestResult {
  let mut out = batch_of(1)?;
  let empty = CoprBatch::with_col_cnt(7);
  out.append(empty)?;
  assert_eq!(out.col_cnt, 2);
  assert_eq!(out.row_cnt(), 1);

  let mut fresh = CoprBatch::default();
  fresh.append(CoprBatch::with_col_cnt(3))?;
  assert_eq!(fresh.col_cnt, 3);
  assert_eq!(fresh.row_cnt(), 0);

  // A zero-width batch that already holds rows keeps its established width.
  let mut zero = CoprBatch::default();
  zero.push_row(b"z", [])?;
  zero.append(CoprBatch::with_col_cnt(2))?;
  assert_eq!(zero.col_cnt, 0);
  assert_eq!(zero.row_cnt(), 1);
  zero.check_layout()?;
  assert!(matches!(zero.set_col_cnt(2), Err(KvError::Coprocessor(_))));
  assert_eq!(zero.col_cnt, 0);
  Ok(())
}

#[test]
fn cross_width_rows_and_batches_are_rejected() -> TestResult {
  let mut batch = CoprBatch::default();
  batch.push_row(b"a", [CoprValue::Int(1)])?;
  let err = match batch.push_row(b"b", [CoprValue::Int(2), CoprValue::Int(3)]) {
    Err(err) => err,
    Ok(()) => return Err("a wider row must be rejected".into()),
  };
  assert!(matches!(err, KvError::Coprocessor(_)));
  // The rejected row left no partial values behind.
  assert_eq!(batch.row_cnt(), 1);
  assert_eq!(batch.value_li.len(), 1);
  batch.check_layout()?;

  let mut wide = batch_of(1)?;
  let mut one_col = CoprBatch::default();
  one_col.push_row(b"x", [CoprValue::Int(9)])?;
  let err = match wide.append(one_col) {
    Err(err) => err,
    Ok(()) => return Err("cross-width append must be rejected".into()),
  };
  assert!(matches!(err, KvError::Coprocessor(_)));
  Ok(())
}

#[test]
fn zero_width_rows_cannot_be_followed_by_values() -> TestResult {
  let mut batch = CoprBatch::default();
  batch.push_row(b"empty", [])?;
  assert_eq!(batch.row_cnt(), 1);
  assert_eq!(batch.col_cnt, 0);
  let err = match batch.push_row(b"wide", [CoprValue::Int(1)]) {
    Err(err) => err,
    Ok(()) => return Err("a value row after a zero-width row must be rejected".into()),
  };
  assert!(matches!(err, KvError::Coprocessor(_)));
  assert_eq!(batch.row_cnt(), 1);
  assert!(batch.value_li.is_empty());
  Ok(())
}

#[test]
fn truncate_drain_retain_and_reverse_keep_the_layout_flat() -> TestResult {
  let mut batch = batch_of(5)?;
  batch.truncate_row_li(3);
  assert_eq!(value_li(&batch), [0, 1, 2]);
  assert_eq!(batch.handle_off, [0, 2, 4, 6]);
  batch.check_layout()?;

  batch.drain_prefix_row_li(1);
  assert_eq!(value_li(&batch), [1, 2]);
  assert_eq!(batch.handle_off, [0, 2, 4]);
  batch.check_layout()?;

  batch.retain_row_li(|row| row.col_li.first().and_then(CoprValue::as_i64) == Some(2))?;
  assert_eq!(value_li(&batch), [2]);
  assert_eq!(handle_li(&batch), [b"h2"]);
  batch.check_layout()?;

  let mut reversed = batch_of(4)?;
  reversed.reverse_row_li()?;
  assert_eq!(value_li(&reversed), [3, 2, 1, 0]);
  assert_eq!(handle_li(&reversed), [b"h3", b"h2", b"h1", b"h0"]);
  assert_eq!(reversed.handle_off, [0, 2, 4, 6, 8]);
  reversed.check_layout()?;

  let mut emptied = batch_of(2)?;
  emptied.drain_prefix_row_li(2);
  assert_eq!(emptied.row_cnt(), 0);
  assert!(emptied.value_li.is_empty());
  assert!(emptied.handle_off.is_empty());
  emptied.check_layout()?;
  Ok(())
}

#[test]
fn retain_compacts_the_flat_buffers_in_place() -> TestResult {
  let mut batch = batch_of(5)?;
  let value_ptr = batch.value_li.as_ptr();
  let handle_ptr = batch.handle_buf.as_ptr();
  let off_ptr = batch.handle_off.as_ptr();
  batch.retain_row_li(|row| {
    row
      .col_li
      .first()
      .and_then(CoprValue::as_i64)
      .is_some_and(|value| value % 2 == 1)
  })?;
  assert_eq!(value_li(&batch), [1, 3]);
  assert_eq!(handle_li(&batch), [b"h1", b"h3"]);
  assert_eq!(batch.handle_off, [0, 2, 4]);
  // Compaction reuses the original buffers instead of allocating new ones.
  assert_eq!(batch.value_li.as_ptr(), value_ptr);
  assert_eq!(batch.handle_buf.as_ptr(), handle_ptr);
  assert_eq!(batch.handle_off.as_ptr(), off_ptr);
  batch.check_layout()?;
  Ok(())
}

#[test]
fn retain_dropping_every_row_matches_an_empty_batch() -> TestResult {
  let mut truncated = batch_of(3)?;
  truncated.truncate_row_li(0);
  let mut retained = batch_of(3)?;
  retained.retain_row_li(|_| false)?;
  assert_eq!(retained, truncated);
  assert_eq!(retained, CoprBatch::with_col_cnt(2));
  assert!(retained.value_li.is_empty());
  assert!(retained.handle_buf.is_empty());
  assert!(retained.handle_off.is_empty());
  retained.check_layout()?;

  // A zero-width batch clears back to the default empty batch.
  let mut zero = CoprBatch::default();
  zero.push_row(b"a", [])?;
  zero.push_row(b"b", [])?;
  zero.retain_row_li(|_| false)?;
  assert_eq!(zero, CoprBatch::default());
  zero.check_layout()?;
  Ok(())
}

#[test]
fn merge_folds_counters_and_rejects_width_mismatch() -> TestResult {
  let mut out = CoprBatch::default();
  let mut first = batch_of(1)?;
  first.is_cache_hit = true;
  first.cache_last_version = 4;
  first.slow_score = 3;
  first.rtt_us = 9;
  out.merge(first)?;
  let mut second = batch_of(1)?;
  second.cache_last_version = 6;
  second.slow_score = 2;
  out.merge(second)?;
  assert_eq!(out.row_cnt(), 2);
  assert!(out.is_cache_hit);
  assert_eq!(out.cache_last_version, 6);
  assert_eq!(out.slow_score, 3);
  assert_eq!(out.rtt_us, 9);
  out.check_layout()?;

  let mut one_col = CoprBatch::default();
  one_col.push_row(b"x", [CoprValue::Int(1)])?;
  let err = match out.merge(one_col) {
    Err(err) => err,
    Ok(()) => return Err("merge must reject a different column count".into()),
  };
  assert!(matches!(err, KvError::Coprocessor(_)));
  Ok(())
}

#[test]
fn inconsistent_layout_is_reported() -> TestResult {
  let batch = CoprBatch {
    col_cnt: 2,
    value_li: vec![CoprValue::Int(1)],
    handle_buf: b"h".to_vec(),
    handle_off: vec![0, 1],
    ..CoprBatch::default()
  };
  assert!(matches!(batch.check_layout(), Err(KvError::Coprocessor(_))));
  let batch = CoprBatch {
    col_cnt: 1,
    value_li: vec![CoprValue::Int(1)],
    handle_buf: b"h".to_vec(),
    handle_off: vec![1, 1],
    ..CoprBatch::default()
  };
  assert!(matches!(batch.check_layout(), Err(KvError::Coprocessor(_))));
  let mut batch = CoprBatch {
    col_cnt: 1,
    value_li: vec![CoprValue::Int(1), CoprValue::Int(2)],
    handle_buf: b"h".to_vec(),
    handle_off: vec![0, 2, 1],
    ..CoprBatch::default()
  };
  assert!(matches!(batch.check_layout(), Err(KvError::Coprocessor(_))));
  // Row transforms validate the layout before touching the public buffers.
  assert!(matches!(
    batch.retain_row_li(|_| true),
    Err(KvError::Coprocessor(_))
  ));
  assert!(matches!(
    batch.reverse_row_li(),
    Err(KvError::Coprocessor(_))
  ));
  Ok(())
}
