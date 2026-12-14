//! r4d2b3 spill codec regression: overflow-safe encoding and a strict tail
//! check on the row decoder.

use anydb_base::{OwnedDatum, SqlDecimal, SqlType};
use anydb_exec::{Error, decode_row_li, encode_row_li};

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
  ];
  let col_ty = [
    SqlType::Text,
    SqlType::Bytea,
    SqlType::Float4,
    SqlType::Numeric,
  ];
  let raw = encode_row_li(&col_ty, &row_li).expect("encoding succeeds");
  let back = decode_row_li(&raw, row_li.len()).expect("decoding succeeds");
  assert_eq!(back, row_li);
}

#[test]
fn trailing_byte_after_the_last_row_is_rejected() {
  let row_li = vec![vec![OwnedDatum::Int8(7)]];
  let raw = encode_row_li(&[SqlType::Int8], &row_li).expect("encoding succeeds");
  let mut padded = raw.clone();
  padded.push(0u8);
  let err = decode_row_li(&padded, row_li.len()).expect_err("a trailing byte is malformed");
  let Error::CorruptSpill(reason) = err else {
    panic!("expected a corrupt spill error, got {err:?}");
  };
  assert_eq!(reason, "trailing bytes after the last row");
  // The unpadded payload still decodes, so the check only rejects residue.
  assert!(decode_row_li(&raw, row_li.len()).is_ok());
}

#[test]
fn truncated_payload_is_rejected() {
  let row_li = vec![vec![OwnedDatum::Text("value".into())]];
  let raw = encode_row_li(&[SqlType::Text], &row_li).expect("encoding succeeds");
  let cut = &raw[..raw.len() - 1];
  assert!(decode_row_li(cut, row_li.len()).is_err());
}

#[test]
fn header_row_count_above_the_payload_is_rejected() {
  let row_li = vec![vec![OwnedDatum::Int8(1)]];
  let mut raw = encode_row_li(&[SqlType::Int8], &row_li).expect("encoding succeeds");
  // Overwrite the header row count from one to two.
  raw[4..8].copy_from_slice(&2u32.to_le_bytes());
  assert!(decode_row_li(&raw, 2).is_err());
}

#[test]
fn vector_dimension_overrunning_the_payload_is_rejected() {
  // One row of one column: a vector tag claiming four elements, with no
  // element bytes behind it.
  let mut body = vec![2u8]; // TAG_VECTOR
  body.extend_from_slice(&4u32.to_le_bytes());
  let raw = raw_with(1, 1, &body);
  assert!(decode_row_li(&raw, 1).is_err());
}

#[test]
fn zero_column_row_leaves_no_trailing_byte() {
  // A row with no projected values is legal and its payload is header-only.
  let raw = raw_with(0, 1, &[]);
  let back = decode_row_li(&raw, 1).expect("a zero-column row decodes");
  assert_eq!(back, vec![Vec::new()]);
}
