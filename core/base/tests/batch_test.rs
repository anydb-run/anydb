use anydb_base::{BatchChunk, Datum, SelVec, SqlType};
use jiff::Timestamp;
use roaring::RoaringBitmap;
use uuid::Uuid;

#[test]
fn row_round_trip_with_null() {
  let mut chunk = BatchChunk::new(&[SqlType::Int4, SqlType::Bool]).unwrap();
  chunk
    .push_row(&[Datum::Int4(7), Datum::Bool(true)])
    .unwrap();
  chunk.push_row(&[Datum::Null, Datum::Bool(false)]).unwrap();

  assert_eq!(chunk.row_len(), 2);
  assert_eq!(chunk.col_len(), 2);
  assert_eq!(chunk.get(0, 0).unwrap(), Datum::Int4(7));
  assert_eq!(chunk.get(1, 0).unwrap(), Datum::Null);
  assert_eq!(chunk.get(1, 1).unwrap(), Datum::Bool(false));
  assert!(chunk.get(2, 0).is_err());
  assert!(chunk.get(0, 2).is_err());
}

#[test]
fn type_mismatch_leaves_the_chunk_unchanged() {
  let mut chunk = BatchChunk::new(&[SqlType::Int4]).unwrap();
  assert!(chunk.push_row(&[Datum::Text("x")]).is_err());
  assert!(chunk.push_row(&[]).is_err());
  assert_eq!(chunk.row_len(), 0);
}

#[test]
fn variable_width_column_is_rejected() {
  assert!(BatchChunk::new(&[SqlType::Text]).is_err());
  assert!(BatchChunk::new(&[SqlType::Numeric]).is_err());
  assert!(BatchChunk::new(&[SqlType::Timestamp]).is_ok());
}

#[test]
fn fixed_width_without_codec_is_rejected() {
  for kind in [
    SqlType::Year,
    SqlType::Set64,
    SqlType::BinaryFloat,
    SqlType::BinaryDouble,
  ] {
    assert!(BatchChunk::new(&[kind]).is_err(), "{kind:?}");
  }
}

#[test]
fn rejected_row_leaves_every_column_unchanged() {
  let mut chunk = BatchChunk::new(&[SqlType::Int4, SqlType::Int8]).unwrap();
  assert!(chunk.push_row(&[Datum::Int4(1), Datum::Text("x")]).is_err());
  assert_eq!(chunk.row_len(), 0);
  assert_eq!(chunk.column(0).unwrap().row_len(), 0);
  assert_eq!(chunk.column(1).unwrap().row_len(), 0);
}

#[test]
fn date_and_time_round_trip() {
  let date = Datum::Date(-12_345);
  let time = Datum::Time(45_296_123_456);
  let mut chunk = BatchChunk::new(&[SqlType::Date, SqlType::Time]).unwrap();
  chunk.push_row(&[date, time]).unwrap();
  chunk.push_row(&[Datum::Null, Datum::Time(0)]).unwrap();

  assert_eq!(chunk.column(0).unwrap().width(), 4);
  assert_eq!(chunk.column(1).unwrap().width(), 8);
  assert_eq!(chunk.get(0, 0).unwrap(), date);
  assert_eq!(chunk.get(0, 1).unwrap(), time);
  assert_eq!(chunk.get(1, 0).unwrap(), Datum::Null);
  assert_eq!(chunk.get(1, 1).unwrap(), Datum::Time(0));
}

#[test]
fn mask_selection_skips_inactive_row() {
  let mut chunk = BatchChunk::new(&[SqlType::Int4]).unwrap();
  for value in 0..4 {
    chunk.push_row(&[Datum::Int4(value)]).unwrap();
  }
  assert_eq!(chunk.selected().count(), 4);

  chunk.select(SelVec::from_mask(vec![0b1010]));
  assert_eq!(chunk.selected().collect::<Vec<_>>(), vec![1, 3]);
  assert_eq!(chunk.selection().count(4), 2);
  assert!(!chunk.selection().is_all());
}

#[test]
fn roaring_selection_handles_sparse_row() {
  let mut chunk = BatchChunk::new(&[SqlType::Int4]).unwrap();
  for value in 0..8 {
    chunk.push_row(&[Datum::Int4(value)]).unwrap();
  }
  let mut bitmap = RoaringBitmap::new();
  bitmap.insert(0);
  bitmap.insert(7);
  chunk.select(SelVec::from_bitmap(bitmap));
  assert_eq!(chunk.selected().collect::<Vec<_>>(), vec![0, 7]);

  chunk.select(SelVec::All);
  assert_eq!(chunk.selected().count(), 8);
}

#[test]
fn selection_count_and_iter_ignore_row_past_row_len() {
  let mask = SelVec::from_mask(vec![0b1011]);
  assert_eq!(mask.count(0), 0);
  assert_eq!(mask.count(2), 2);
  assert_eq!(mask.count(3), 2);
  assert_eq!(mask.count(4), 3);
  assert_eq!(mask.iter(2).collect::<Vec<_>>(), vec![0, 1]);

  let full = SelVec::from_mask(vec![u64::MAX, u64::MAX]);
  assert_eq!(full.count(64), 64);
  assert_eq!(full.count(70), 70);
  assert_eq!(full.iter(70).count(), 70);

  // Empty word tail jumps to the next word; an all-zero tail stops at
  // `row_len` instead of yielding a bit past it.
  let mixed = SelVec::from_mask(vec![0b10, 0b01]);
  assert_eq!(mixed.iter(128).collect::<Vec<_>>(), vec![1, 64]);
  let tail = SelVec::from_mask(vec![0b1100]);
  assert!(tail.iter(2).next().is_none());

  let mut bitmap = RoaringBitmap::new();
  bitmap.insert(1);
  bitmap.insert(70);
  let sparse = SelVec::from_bitmap(bitmap);
  assert_eq!(sparse.count(64), 1);
  assert_eq!(sparse.iter(64).collect::<Vec<_>>(), vec![1]);
  assert_eq!(sparse.count(71), 2);
}

#[test]
fn timestamp_and_uuid_are_contiguous() {
  let stamp = Timestamp::from_microsecond(1234).unwrap();
  let id = Uuid::from_u128(99);
  let mut chunk = BatchChunk::new(&[SqlType::Timestamp, SqlType::Uuid]).unwrap();
  chunk
    .push_row(&[Datum::Timestamp(stamp), Datum::Uuid(id)])
    .unwrap();
  assert_eq!(chunk.get(0, 0).unwrap(), Datum::Timestamp(stamp));
  assert_eq!(chunk.get(0, 1).unwrap(), Datum::Uuid(id));
  assert_eq!(chunk.column(0).unwrap().width(), 8);
  assert_eq!(chunk.column(1).unwrap().width(), 16);
  assert_eq!(chunk.column(1).unwrap().as_slice().len(), 16);
}

#[test]
fn clear_keeps_the_chunk_reusable() {
  let mut chunk = BatchChunk::new(&[SqlType::Int8]).unwrap();
  chunk.push_row(&[Datum::Int8(1)]).unwrap();
  chunk.select(SelVec::from_mask(vec![0b1]));
  chunk.clear();
  assert_eq!(chunk.row_len(), 0);
  assert!(chunk.selection().is_all());
  chunk.push_row(&[Datum::Int8(2)]).unwrap();
  assert_eq!(chunk.get(0, 0).unwrap(), Datum::Int8(2));
}
