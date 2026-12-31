//! r9k18c: spill codec shares the `VectorFloat32` wire codec contract.

use anydb_base::OwnedDatum;
use anydb_exec::{DataChunk, Error, decode_chunk, encode_chunk_range};
use anydb_spi_type::SqlType;

/// Spill tag of one vector datum; kept local so the test asserts the wire layout.
const TAG_VECTOR: u8 = 22;
/// Sentinel byte marking a columnar batch spill payload.
const COLUMNAR_BATCH_TAG: u8 = 0xFE;
/// Column tag routing a lane through the shared datum codec.
const COL_DATUM: u8 = 26;

fn raw_with(col_cnt: u32, row_cnt: u32, body: &[u8]) -> Vec<u8> {
  let mut raw = Vec::with_capacity(body.len() + 8);
  raw.extend_from_slice(&col_cnt.to_le_bytes());
  raw.extend_from_slice(&row_cnt.to_le_bytes());
  raw.extend_from_slice(body);
  raw
}

#[test]
fn r9k18c_spill_vector_round_trips_original_wire_bytes() {
  let row_li = vec![
    vec![OwnedDatum::Vector(vec![1.5_f32, -2.5_f32])],
    vec![OwnedDatum::Vector(Vec::new())],
  ];
  let chunk =
    DataChunk::from_row_iter(vec![SqlType::Vector], row_li.clone()).expect("vector chunk builds");
  let raw =
    encode_chunk_range(&[SqlType::Vector], &chunk, 0, chunk.row_len()).expect("vector rows encode");
  let mut expected = Vec::new();
  expected.extend_from_slice(&1_u32.to_le_bytes());
  expected.extend_from_slice(&2_u32.to_le_bytes());
  expected.push(COLUMNAR_BATCH_TAG);
  expected.push(COL_DATUM);
  expected.push(TAG_VECTOR);
  expected.push(2);
  expected.extend_from_slice(&1.5_f32.to_le_bytes());
  expected.extend_from_slice(&(-2.5_f32).to_le_bytes());
  expected.push(TAG_VECTOR);
  expected.push(0);
  assert_eq!(raw, expected);
  let back = decode_chunk(&[SqlType::Vector], &raw, row_li.len()).expect("vector rows decode");
  assert_eq!(back.row_iter().collect::<Vec<_>>(), row_li);
}

#[test]
fn r9k18c_spill_vector_encoding_rejects_non_finite() {
  for element in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
    let chunk = DataChunk::from_row_iter(
      vec![SqlType::Vector],
      vec![vec![OwnedDatum::Vector(vec![1.0_f32, element])]],
    )
    .expect("vector chunk builds");
    let err = encode_chunk_range(&[SqlType::Vector], &chunk, 0, chunk.row_len())
      .expect_err("a non-finite vector must not encode");
    assert_eq!(err.sqlstate(), "22003", "{element}: {err:?}");
  }
}

#[test]
fn r9k18c_spill_vector_decoding_rejects_malformed_payloads() {
  // Truncated element data behind a two-element varint header.
  let mut body = vec![COLUMNAR_BATCH_TAG, COL_DATUM, TAG_VECTOR, 2];
  body.extend_from_slice(&1.0_f32.to_le_bytes());
  let err = decode_chunk(&[SqlType::Vector], &raw_with(1, 1, &body), 1)
    .expect_err("truncated vector must fail");
  assert!(
    matches!(err, Error::CorruptSpill("malformed vector payload")),
    "{err:?}"
  );

  // Non-finite element.
  let mut body = vec![COLUMNAR_BATCH_TAG, COL_DATUM, TAG_VECTOR, 1];
  body.extend_from_slice(&f32::NAN.to_le_bytes());
  let err = decode_chunk(&[SqlType::Vector], &raw_with(1, 1, &body), 1)
    .expect_err("non-finite vector must fail");
  assert!(
    matches!(err, Error::CorruptSpill("vector element is not finite")),
    "{err:?}"
  );

  // Extra element bytes beyond the declared dimension.
  let mut body = vec![COLUMNAR_BATCH_TAG, COL_DATUM, TAG_VECTOR, 1];
  body.extend_from_slice(&1.0_f32.to_le_bytes());
  body.extend_from_slice(&2.0_f32.to_le_bytes());
  let err = decode_chunk(&[SqlType::Vector], &raw_with(1, 1, &body), 1)
    .expect_err("trailing vector bytes must fail");
  assert!(
    matches!(
      err,
      Error::CorruptSpill("trailing bytes after the last row")
    ),
    "{err:?}"
  );

  // Incomplete, missing, or non-canonical varint dimension header.
  for body in [
    vec![COLUMNAR_BATCH_TAG, COL_DATUM, TAG_VECTOR, 0x80],
    vec![COLUMNAR_BATCH_TAG, COL_DATUM, TAG_VECTOR],
    vec![COLUMNAR_BATCH_TAG, COL_DATUM, TAG_VECTOR, 0x80, 0x00],
  ] {
    let err = decode_chunk(&[SqlType::Vector], &raw_with(1, 1, &body), 1)
      .expect_err("invalid dimension header must fail");
    assert!(
      matches!(err, Error::CorruptSpill("malformed vector payload")),
      "{body:?}: {err:?}"
    );
  }
}

#[test]
fn r9k18c_legacy_row_major_payload_is_rejected() {
  // Legacy body without the columnar batch sentinel must not decode.
  let body = vec![TAG_VECTOR, 1, 0, 0, 0x80, 0x3F];
  let err = decode_chunk(&[SqlType::Vector], &raw_with(1, 1, &body), 1)
    .expect_err("a legacy row-major payload must fail");
  assert!(
    matches!(err, Error::CorruptSpill("missing columnar batch tag")),
    "{err:?}"
  );
}
