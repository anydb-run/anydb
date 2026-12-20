//! TiKV chunk `Date`/`DateTime` cells use the packed `Time` bit fields, not
//! the MySQL packed `u64` used by row datums.

use std::error;

use anydb_base::SqlType;
use anydb_kv::{CoprBatch, CoprValue, KvError, decode_select, field_type};
use anydb_kv_proto::tipb::{Chunk, EncodeType, FieldType, SelectResponse};
use prost::Message;

/// Epoch day of `2024-02-29`.
const LEAP_DAY: i64 = 19_782;
/// Unix microseconds of `2024-02-29 23:59:58.123456`.
const LEAP_MICRO: i64 = 1_709_251_198_123_456;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Builds the TiKV chunk `Time(u64)` bit layout of one date.
fn pack_date(year: u64, month: u64, day: u64) -> u64 {
  (year << 50) | (month << 46) | (day << 41) | 0b1110
}

/// Builds the TiKV chunk `Time(u64)` bit layout of one datetime.
fn pack_datetime(year: u64, month: u64, day: u64, clock: [u64; 4]) -> u64 {
  let [hour, minute, second, micro] = clock;
  pack_date(year, month, day) | (hour << 36) | (minute << 30) | (second << 24) | (micro << 4)
}

/// Builds one fixed-width chunk with a single column.
fn fixed_chunk(value_li: &[u64]) -> Vec<u8> {
  let mut row_data = Vec::new();
  row_data.extend_from_slice(&u32::try_from(value_li.len()).unwrap_or(0).to_le_bytes());
  row_data.extend_from_slice(&0_u32.to_le_bytes());
  for value in value_li {
    row_data.extend_from_slice(&value.to_le_bytes());
  }
  row_data
}

/// Builds a chunk whose only cell is null.
fn null_chunk() -> Vec<u8> {
  let mut row_data = Vec::new();
  row_data.extend_from_slice(&1_u32.to_le_bytes());
  row_data.extend_from_slice(&1_u32.to_le_bytes());
  // A cleared bitmap bit marks the row as null.
  row_data.push(0);
  row_data.extend_from_slice(&0_u64.to_le_bytes());
  row_data
}

fn date_field() -> FieldType {
  field_type(SqlType::Date)
}

fn timestamp_field() -> FieldType {
  field_type(SqlType::Timestamp)
}

fn decode_chunk(row_data: Vec<u8>, field: FieldType) -> Result<CoprBatch, KvError> {
  let resp = SelectResponse {
    encode_type: EncodeType::TypeChunk as i32,
    chunk_li: vec![Chunk {
      row_data,
      ..Chunk::default()
    }],
    ..SelectResponse::default()
  };
  let mut out = CoprBatch::default();
  decode_select(&mut out, &resp.encode_to_vec(), &[field])?;
  Ok(out)
}

#[test]
fn date_chunk_decodes_the_bit_layout() -> TestResult {
  let out = decode_chunk(fixed_chunk(&[pack_date(2024, 2, 29)]), date_field())?;
  assert_eq!(out.row_cnt(), 1);
  assert_eq!(
    out.row(0).map(|row| row.col_li[0].clone()),
    Some(CoprValue::Int(LEAP_DAY))
  );
  Ok(())
}

#[test]
fn date_chunk_decodes_the_epoch_and_another_year() -> TestResult {
  let out = decode_chunk(
    fixed_chunk(&[pack_date(1970, 1, 1), pack_date(2000, 1, 1)]),
    date_field(),
  )?;
  assert_eq!(out.row_cnt(), 2);
  assert!(out.is_columnar());
  assert_eq!(out.col_i64_slice(0), Some([0_i64, 10_957].as_slice()));
  Ok(())
}

#[test]
fn datetime_chunk_decodes_microseconds() -> TestResult {
  let out = decode_chunk(
    fixed_chunk(&[pack_datetime(2024, 2, 29, [23, 59, 58, 123_456])]),
    timestamp_field(),
  )?;
  assert_eq!(
    out.row(0).map(|row| row.col_li[0].clone()),
    Some(CoprValue::Int(LEAP_MICRO))
  );
  Ok(())
}

#[test]
fn zero_date_is_rejected() -> TestResult {
  let err =
    decode_chunk(fixed_chunk(&[0]), date_field()).expect_err("the zero date has no Unix epoch day");
  assert!(matches!(err, KvError::Coprocessor(_)));
  Ok(())
}

#[test]
fn impossible_civil_date_is_rejected() -> TestResult {
  let err = decode_chunk(fixed_chunk(&[pack_date(2024, 2, 30)]), date_field())
    .expect_err("February 30 must not decode");
  assert!(matches!(err, KvError::Coprocessor(_)));
  Ok(())
}

#[test]
fn null_date_cell_decodes_as_null() -> TestResult {
  let out = decode_chunk(null_chunk(), date_field())?;
  assert_eq!(out.row_cnt(), 1);
  assert_eq!(
    out.row(0).map(|row| row.col_li[0].clone()),
    Some(CoprValue::Null)
  );
  Ok(())
}
