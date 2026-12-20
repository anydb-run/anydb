//! Tests for `r25p7`: `decode_decimal_col` dense (`bitmap == None`) and
//! nullable (`bitmap == Some(...)`) wire decoding.

use std::error;

use anydb_base::{SqlDecimal, SqlType};
use anydb_kv::{CoprBatch, CoprValue, decode_select, field_type};
use anydb_kv_proto::tipb::{self, EncodeType};
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

fn chunk_decimal(int_cnt: u8, frac_cnt: u8, negative: u8, word_li: &[u32]) -> [u8; 40] {
  let mut raw = [0_u8; 40];
  raw[0] = int_cnt;
  raw[1] = frac_cnt;
  raw[3] = negative;
  for (index, word) in word_li.iter().enumerate() {
    let start = 4 + index * 4;
    raw[start..start + 4].copy_from_slice(&word.to_le_bytes());
  }
  raw
}

fn decode_decimal_col(row_data: Vec<u8>) -> Result<Vec<CoprValue>, Box<dyn error::Error>> {
  let resp = tipb::SelectResponse {
    chunk_li: vec![tipb::Chunk {
      row_data,
      row_meta_li: Vec::new(),
    }],
    encode_type: EncodeType::TypeChunk as i32,
    ..Default::default()
  };
  let mut batch = CoprBatch::with_col_cnt(1);
  decode_select(
    &mut batch,
    &resp.encode_to_vec(),
    &[field_type(SqlType::Numeric)],
  )?;
  Ok(batch.row_li_iter().map(|row| row.col_li[0].clone()).collect())
}

#[test]
fn decode_decimal_col_handles_dense_and_nullable_chunks() -> TestResult {
  let d0 = chunk_decimal(3, 2, 0, &[123, 450_000_000]);
  let d1 = chunk_decimal(1, 2, 1, &[9, 990_000_000]);
  let d2 = chunk_decimal(10, 2, 0, &[1, 234_567_890, 50_000_000]);

  let mut dense_data = Vec::new();
  dense_data.extend_from_slice(&3u32.to_le_bytes());
  dense_data.extend_from_slice(&0u32.to_le_bytes());
  dense_data.extend_from_slice(&d0);
  dense_data.extend_from_slice(&d1);
  dense_data.extend_from_slice(&d2);
  let dense_li = decode_decimal_col(dense_data)?;
  assert_eq!(
    dense_li,
    vec![
      CoprValue::Decimal("123.45".parse::<SqlDecimal>()?),
      CoprValue::Decimal("-9.99".parse::<SqlDecimal>()?),
      CoprValue::Decimal("1234567890.05".parse::<SqlDecimal>()?),
    ]
  );

  // Nullable column: bit 0 = 1 (non-null), bit 1 = 0 (null with filler), bit 2 = 1 (non-null).
  let mut null_data = Vec::new();
  null_data.extend_from_slice(&3u32.to_le_bytes());
  null_data.extend_from_slice(&1u32.to_le_bytes());
  null_data.push(0b0000_0101);
  null_data.extend_from_slice(&d0);
  null_data.extend_from_slice(&[0xFF; 40]);
  null_data.extend_from_slice(&d1);
  let null_li = decode_decimal_col(null_data)?;
  assert_eq!(
    null_li,
    vec![
      CoprValue::Decimal("123.45".parse::<SqlDecimal>()?),
      CoprValue::Null,
      CoprValue::Decimal("-9.99".parse::<SqlDecimal>()?),
    ]
  );
  Ok(())
}

#[test]
fn decode_decimal_col_rejects_invalid_cell_in_dense_chunk() {
  let bad = chunk_decimal(2, 0, 0, &[100]);
  let mut data = Vec::new();
  data.extend_from_slice(&1u32.to_le_bytes());
  data.extend_from_slice(&0u32.to_le_bytes());
  data.extend_from_slice(&bad);
  assert!(decode_decimal_col(data).is_err());
}
