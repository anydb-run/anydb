//! Fixed-scale decimal lane promotion, cache invalidation and gather coverage.

use std::error;

use anydb_base::{Datum, OwnedDatum, SqlDecimal};
use anydb_exec::DataChunk;
use anydb_spi_type::SqlType;

type TestResult = Result<(), Box<dyn error::Error>>;

fn numeric(coef: i128, scale: i16) -> OwnedDatum {
  OwnedDatum::Numeric(SqlDecimal::small(coef, scale))
}

fn datum_text(chunk: &DataChunk, row: usize, col: usize) -> String {
  match chunk.datum(row, col) {
    Some(Datum::Numeric(value)) => value.to_string(),
    other => format!("{other:?}"),
  }
}

#[test]
fn fixed_decimal_lanes_promote_gather_and_append_losslessly() -> TestResult {
  let mut chunk = DataChunk::new(vec![SqlType::Numeric]);
  chunk.push_owned_li(&[numeric(125, 2)])?;
  chunk.push_null_row()?;
  chunk.push_owned_li(&[numeric(-450, 2)])?;
  assert_eq!(
    chunk.decimal64_lane(0),
    Some(([125, 0, -450].as_slice(), 2))
  );
  assert_eq!(chunk.byte_len(), 3 * 8 + 8);
  assert_eq!(datum_text(&chunk, 0, 0), "1.25");

  // A push after a borrowed datum must invalidate the materialized cache.
  chunk.push_owned_li(&[numeric(1, 2)])?;
  assert_eq!(datum_text(&chunk, 3, 0), "0.01");

  // Gather copies straight through the fixed lane and adopts its scale.
  let selected = chunk.select(&[3, 0, 2])?;
  assert_eq!(
    selected.decimal64_lane(0),
    Some(([1, 125, -450].as_slice(), 2))
  );
  assert_eq!(selected.owned(1, 0), Some(numeric(125, 2)));

  // Dense append also keeps the fixed lane and preserves the scale.
  let mut other = DataChunk::new(vec![SqlType::Numeric]);
  other.push_owned_li(&[numeric(999, 2)])?;
  let mut appended = selected.clone();
  appended.append(&other)?;
  assert_eq!(
    appended.decimal64_lane(0),
    Some(([1, 125, -450, 999].as_slice(), 2))
  );

  // Exceeding 18 digits promotes to 128 bits; mixing scale drops to legacy.
  let mut wide = DataChunk::new(vec![SqlType::Numeric]);
  wide.push_owned_li(&[numeric(1, 2)])?;
  wide.push_owned_li(&[numeric(12_345_678_901_234_567_890, 2)])?;
  assert!(wide.decimal64_lane(0).is_none());
  assert_eq!(
    wide.decimal128_lane(0),
    Some(([1_i128, 12_345_678_901_234_567_890].as_slice(), 2))
  );
  wide.push_owned_li(&[numeric(1, 1)])?;
  assert!(wide.decimal128_lane(0).is_none());
  assert_eq!(wide.decimal_lane(0).map(|values| values.len()), Some(3));
  assert_eq!(wide.owned(2, 0), Some(numeric(1, 1)));

  // Non-finite values and 39-digit i128 coefficients also fall back losslessly.
  let mut special = DataChunk::new(vec![SqlType::Numeric]);
  special.push_owned_li(&[numeric(123, 2)])?;
  special.push_owned_li(&[OwnedDatum::Numeric(SqlDecimal::NaN)])?;
  assert!(special.decimal64_lane(0).is_none());
  assert_eq!(special.decimal_lane(0).map(|values| values.len()), Some(2));
  assert_eq!(
    special.owned(1, 0),
    Some(OwnedDatum::Numeric(SqlDecimal::NaN))
  );

  let mut huge = DataChunk::new(vec![SqlType::Numeric]);
  huge.push_owned_li(&[numeric(i128::MAX, 0)])?;
  assert!(huge.decimal128_lane(0).is_none());
  assert_eq!(huge.owned(0, 0), Some(numeric(i128::MAX, 0)));
  Ok(())
}
