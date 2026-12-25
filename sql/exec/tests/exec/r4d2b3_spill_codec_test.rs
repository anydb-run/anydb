//! r4d2b3 spill codec regression: overflow-safe encoding and a strict tail
//! check on the row decoder.

use anydb_base::{OwnedDatum, SqlDecimal, SqlType};
use anydb_exec::{DataChunk, Error, decode_chunk, encode_chunk_range};

/// Builds one spill payload from the two header words and a raw body.
fn raw_with(col_cnt: u32, row_cnt: u32, body: &[u8]) -> Vec<u8> {
  let mut raw = Vec::with_capacity(body.len() + 8);
  raw.extend_from_slice(&col_cnt.to_le_bytes());
  raw.extend_from_slice(&row_cnt.to_le_bytes());
  raw.extend_from_slice(body);
  raw
}

#[test]
fn round_trip_keeps_text_bytea_vector_and_numeric() {
  let big: SqlDecimal = "999999999999999999999999999999999999999999.125"
    .parse()
    .expect("big decimal parses");
  let row_li = vec![
    vec![
      OwnedDatum::Text("alpha".into()),
      OwnedDatum::Bytea(vec![1u8, 2, 3].into()),
      OwnedDatum::Vector(vec![1.5f32, -2.5]),
      OwnedDatum::Numeric(SqlDecimal::small(123_456, 2)),
    ],
    vec![
      OwnedDatum::Text("beta".into()),
      OwnedDatum::Bytea(Vec::new().into()),
      OwnedDatum::Vector(Vec::new()),
      OwnedDatum::Numeric(SqlDecimal::NaN),
    ],
    vec![
      OwnedDatum::Text("inf".into()),
      OwnedDatum::Bytea(vec![9].into()),
      OwnedDatum::Vector(vec![0.0]),
      OwnedDatum::Numeric(SqlDecimal::Infinity),
    ],
    vec![
      OwnedDatum::Text("ninf".into()),
      OwnedDatum::Bytea(Vec::new().into()),
      OwnedDatum::Vector(Vec::new()),
      OwnedDatum::Numeric(SqlDecimal::NegInfinity),
    ],
    vec![
      OwnedDatum::Text("big".into()),
      OwnedDatum::Bytea(Vec::new().into()),
      OwnedDatum::Vector(Vec::new()),
      OwnedDatum::Numeric(big),
    ],
    vec![
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
    ],
  ];
  let col_ty = [
    SqlType::Text,
    SqlType::Bytea,
    SqlType::Vector,
    SqlType::Numeric,
  ];
  let chunk = DataChunk::from_row_iter(col_ty.to_vec(), row_li.clone()).expect("chunk builds");
  assert_eq!(
    chunk.decimal_lane(3).map(<[SqlDecimal]>::len),
    Some(row_li.len())
  );
  let raw = encode_chunk_range(&col_ty, &chunk, 0, chunk.row_len()).expect("encoding succeeds");
  let back = decode_chunk(&col_ty, &raw, row_li.len()).expect("decoding succeeds");
  assert_eq!(
    back.decimal_lane(3).map(<[SqlDecimal]>::len),
    Some(row_li.len())
  );
  assert_eq!(back.row_iter().collect::<Vec<_>>(), row_li);
}

#[test]
fn trailing_byte_after_the_last_row_is_rejected() {
  let row_li = vec![vec![OwnedDatum::Int8(7)]];
  let chunk = DataChunk::from_row_iter(vec![SqlType::Int8], row_li.clone()).expect("chunk");
  let raw =
    encode_chunk_range(&[SqlType::Int8], &chunk, 0, chunk.row_len()).expect("encoding succeeds");
  let mut padded = raw.clone();
  padded.push(0u8);
  let err = decode_chunk(&[SqlType::Int8], &padded, row_li.len())
    .expect_err("a trailing byte is malformed");
  let Error::CorruptSpill(reason) = err else {
    panic!("expected a corrupt spill error, got {err:?}");
  };
  assert_eq!(reason, "trailing bytes after the last row");
  // The unpadded payload still decodes, so the check only rejects residue.
  let decoded = decode_chunk(&[SqlType::Int8], &raw, row_li.len()).expect("unpadded");
  assert_eq!(decoded.row_iter().collect::<Vec<_>>(), row_li);
}

#[test]
fn truncated_payload_is_rejected() {
  let row_li = vec![vec![OwnedDatum::Text("value".into())]];
  let chunk = DataChunk::from_row_iter(vec![SqlType::Text], row_li.clone()).expect("chunk");
  let raw =
    encode_chunk_range(&[SqlType::Text], &chunk, 0, chunk.row_len()).expect("encoding succeeds");
  let cut = &raw[..raw.len() - 1];
  assert!(matches!(
    decode_chunk(&[SqlType::Text], cut, row_li.len()),
    Err(Error::CorruptSpill(_))
  ));
}

#[test]
fn header_row_count_above_the_payload_is_rejected() {
  let row_li = vec![vec![OwnedDatum::Int8(1)]];
  let chunk = DataChunk::from_row_iter(vec![SqlType::Int8], row_li).expect("chunk");
  let mut raw =
    encode_chunk_range(&[SqlType::Int8], &chunk, 0, chunk.row_len()).expect("encoding succeeds");
  // Overwrite the header row count from one to two.
  raw[4..8].copy_from_slice(&2u32.to_le_bytes());
  assert!(matches!(
    decode_chunk(&[SqlType::Int8], &raw, 2),
    Err(Error::CorruptSpill(_))
  ));
}

#[test]
fn vector_dimension_overrunning_the_payload_is_rejected() {
  // One row of one column: a vector tag claiming four elements, with no
  // element bytes behind it.
  let mut body = vec![2u8]; // TAG_VECTOR
  body.extend_from_slice(&4u32.to_le_bytes());
  let raw = raw_with(1, 1, &body);
  assert!(matches!(
    decode_chunk(&[SqlType::Vector], &raw, 1),
    Err(Error::CorruptSpill(_))
  ));
}

#[test]
fn zero_column_row_leaves_no_trailing_byte() {
  // A row with no projected values is legal and its payload is header-only.
  let raw = raw_with(0, 1, &[]);
  let back = decode_chunk(&[], &raw, 1).expect("a zero-column row decodes");
  assert_eq!(back.row_iter().collect::<Vec<_>>(), vec![Vec::new()]);
}
