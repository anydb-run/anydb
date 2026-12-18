//! Malformed coprocessor responses must be rejected instead of decoded as
//! empty or lossy values.

use std::error;

use anydb_base::SqlType;
use anydb_kv::{CoprBatch, CoprValue, KvError, decode_select, field_type};
use anydb_kv_proto::tipb::{Chunk, EncodeType, FieldType, SelectResponse};
use anydb_tuple::{KeyDatum, encode_value};
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

fn encode_response(resp: &SelectResponse) -> Vec<u8> {
  resp.encode_to_vec()
}

fn text_field() -> FieldType {
  field_type(SqlType::Text)
}

fn vector_field() -> FieldType {
  field_type(SqlType::Vector)
}

/// Builds a complete `VectorFloat32` wire payload from native elements.
fn vector_wire(value_li: &[f32]) -> Vec<u8> {
  let mut raw = (value_li.len() as u32).to_le_bytes().to_vec();
  for value in value_li {
    raw.extend_from_slice(&value.to_le_bytes());
  }
  raw
}

/// Encodes one `TypeDefault` response whose single row holds `raw` as `bytea`.
fn default_vector_response(raw: Vec<u8>) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let mut row_data = Vec::new();
  encode_value(&KeyDatum::Bytea(raw.into()), &mut row_data)?;
  Ok(
    SelectResponse {
      encode_type: EncodeType::TypeDefault as i32,
      chunk_li: vec![Chunk {
        row_data,
        ..Chunk::default()
      }],
      ..SelectResponse::default()
    }
    .encode_to_vec(),
  )
}

#[test]
fn unknown_encode_type_is_rejected() -> TestResult {
  let resp = SelectResponse {
    encode_type: 99,
    ..SelectResponse::default()
  };
  let mut out = CoprBatch::default();
  let err = decode_select(&mut out, &encode_response(&resp), &[text_field()])
    .expect_err("an unknown response encoding must be rejected");
  assert!(matches!(err, KvError::Coprocessor(_)));
  Ok(())
}

#[test]
fn tiflash_block_encoding_is_rejected() -> TestResult {
  let resp = SelectResponse {
    encode_type: EncodeType::TypeChblock as i32,
    ..SelectResponse::default()
  };
  let mut out = CoprBatch::default();
  let err = decode_select(&mut out, &encode_response(&resp), &[text_field()])
    .expect_err("the block encoding is not decodable here");
  assert!(matches!(err, KvError::Coprocessor(_)));
  Ok(())
}

#[test]
fn malformed_default_row_datum_is_rejected() -> TestResult {
  let resp = SelectResponse {
    encode_type: EncodeType::TypeDefault as i32,
    chunk_li: vec![Chunk {
      // A leading tag with no payload leaves the tuple decoder short.
      row_data: vec![0x08],
      ..Chunk::default()
    }],
    ..SelectResponse::default()
  };
  let mut out = CoprBatch::default();
  let err = decode_select(&mut out, &encode_response(&resp), &[text_field()])
    .expect_err("a truncated datum must not decode");
  assert!(matches!(err, KvError::Coprocessor(_)));
  Ok(())
}

#[test]
fn non_utf8_text_chunk_cell_is_rejected() -> TestResult {
  let row_data = non_utf8_text_chunk();
  let resp = SelectResponse {
    encode_type: EncodeType::TypeChunk as i32,
    chunk_li: vec![Chunk {
      row_data,
      ..Chunk::default()
    }],
    ..SelectResponse::default()
  };
  let mut out = CoprBatch::default();
  let err = decode_select(&mut out, &encode_response(&resp), &[text_field()])
    .expect_err("invalid UTF-8 text must not fall back to a lossy value");
  assert!(matches!(err, KvError::Coprocessor(_)));
  Ok(())
}

#[test]
fn valid_default_row_still_decodes_after_strictness() -> TestResult {
  let mut row_data = Vec::new();
  encode_value(&KeyDatum::Bytea(b"hello".to_vec().into()), &mut row_data)?;
  let resp = SelectResponse {
    encode_type: EncodeType::TypeDefault as i32,
    chunk_li: vec![Chunk {
      row_data,
      ..Chunk::default()
    }],
    ..SelectResponse::default()
  };
  let mut out = CoprBatch::default();
  decode_select(&mut out, &encode_response(&resp), &[text_field()])?;
  assert_eq!(out.row_cnt(), 1);
  Ok(())
}

#[test]
fn non_finite_default_vector_is_rejected() -> TestResult {
  for element in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
    let response = default_vector_response(vector_wire(&[1.0, element]))?;
    let mut out = CoprBatch::default();
    let err = decode_select(&mut out, &response, &[vector_field()])
      .expect_err("a non-finite vector element must not decode");
    assert!(matches!(err, KvError::Coprocessor(_)));
  }
  Ok(())
}

#[test]
fn valid_default_vector_decodes() -> TestResult {
  let response = default_vector_response(vector_wire(&[1.5, -2.0]))?;
  let mut out = CoprBatch::default();
  decode_select(&mut out, &response, &[vector_field()])?;
  let Some(row) = out.row_li_iter().next() else {
    return Err("decoded row is missing".into());
  };
  assert_eq!(row.col_li, [CoprValue::Vector(vec![1.5, -2.0])]);
  Ok(())
}

/// One variable-width text column holding two non-UTF-8 bytes.
fn non_utf8_text_chunk() -> Vec<u8> {
  let mut row_data = Vec::new();
  row_data.extend_from_slice(&1_u32.to_le_bytes());
  row_data.extend_from_slice(&0_u32.to_le_bytes());
  row_data.extend_from_slice(&0_i64.to_le_bytes());
  row_data.extend_from_slice(&2_i64.to_le_bytes());
  row_data.extend_from_slice(&[0xFF, 0xFE]);
  row_data
}
