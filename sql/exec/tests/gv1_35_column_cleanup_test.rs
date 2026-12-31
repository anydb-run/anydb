//! Regression tests for unified `ColumnVec::promote_and_push_decimal`
//! handling fixed-scale 64/128-bit decimal promotions, NULL preservation,
//! mixed-scale fallback, and `split_off_front` / `append` round-trips.

use std::error;

use anydb_base::{OwnedDatum, SqlDecimal};
use anydb_exec::DataChunk;
use anydb_spi_type::SqlType;

type TestResult = Result<(), Box<dyn error::Error>>;

fn dec(coef: i128, scale: i16) -> OwnedDatum {
  OwnedDatum::Numeric(SqlDecimal::small(coef, scale))
}

#[test]
fn decimal64_and_128_promote_cleanly_with_nulls_and_mixed_scales() -> TestResult {
  // Start in Decimal64, preserve NULL slots, promote to Decimal128 on >18 digits,
  // then promote to Decimal via `promote_and_push_decimal` on scale mismatch.
  let mut chunk = DataChunk::new(vec![SqlType::Numeric]);
  chunk.push_owned_li(&[dec(125, 2)])?;
  chunk.push_null_row()?;
  chunk.push_owned_li(&[dec(-450, 2)])?;
  assert_eq!(
    chunk.decimal64_lane(0),
    Some(([125, 0, -450].as_slice(), 2))
  );

  // Trigger 64 -> 128 promotion while retaining the NULL bitmap at row 1.
  chunk.push_owned_li(&[dec(12_345_678_901_234_567_890, 2)])?;
  assert!(chunk.decimal64_lane(0).is_none());
  assert_eq!(
    chunk.decimal128_lane(0),
    Some((
      [125_i128, 0, -450, 12_345_678_901_234_567_890].as_slice(),
      2
    ))
  );
  assert_eq!(chunk.owned(1, 0), Some(OwnedDatum::Null));

  // Scale mismatch promotes 128-bit lane via `promote_and_push_decimal`.
  chunk.push_owned_li(&[dec(7, 3)])?;
  assert!(chunk.decimal128_lane(0).is_none());
  assert_eq!(chunk.decimal_lane(0).map(<[SqlDecimal]>::len), Some(5));
  assert_eq!(chunk.owned(0, 0), Some(dec(125, 2)));
  assert_eq!(chunk.owned(1, 0), Some(OwnedDatum::Null));
  assert_eq!(chunk.owned(2, 0), Some(dec(-450, 2)));
  assert_eq!(chunk.owned(3, 0), Some(dec(12_345_678_901_234_567_890, 2)));
  assert_eq!(chunk.owned(4, 0), Some(dec(7, 3)));

  // Split and append preserve promoted Decimal values and NULL slots.
  let head = chunk.split_off_front(2)?.ok_or("expected split head")?;
  assert_eq!(head.row_len(), 2);
  assert_eq!(head.owned(0, 0), Some(dec(125, 2)));
  assert_eq!(head.owned(1, 0), Some(OwnedDatum::Null));
  let mut merged = head;
  merged.append(&chunk)?;
  assert_eq!(merged.row_len(), 5);
  assert_eq!(merged.owned(4, 0), Some(dec(7, 3)));
  Ok(())
}

#[test]
fn decimal64_direct_fallback_preserves_nulls_and_non_finite_values() -> TestResult {
  // First non-null adopts scale=2, preserving NULL slots in Decimal64 until
  // `NaN` forces promotion via `promote_and_push_decimal`.
  let mut direct = DataChunk::new(vec![SqlType::Money]);
  direct.push_owned_li(&[dec(900, 2)])?;
  direct.push_null_row()?;
  assert_eq!(direct.decimal64_lane(0), Some(([900, 0].as_slice(), 2)));

  direct.push_owned_li(&[OwnedDatum::Numeric(SqlDecimal::NaN)])?;
  assert!(direct.decimal64_lane(0).is_none());
  assert_eq!(direct.decimal_lane(0).map(<[SqlDecimal]>::len), Some(3));
  assert_eq!(direct.owned(0, 0), Some(dec(900, 2)));
  assert_eq!(direct.owned(1, 0), Some(OwnedDatum::Null));
  assert_eq!(
    direct.owned(2, 0),
    Some(OwnedDatum::Numeric(SqlDecimal::NaN))
  );

  // Leading NULL keeps initial scale=0, so non-zero scale promotes cleanly.
  let mut leading_null = DataChunk::new(vec![SqlType::Money]);
  leading_null.push_null_row()?;
  leading_null.push_owned_li(&[dec(900, 2)])?;
  assert!(leading_null.decimal64_lane(0).is_none());
  assert_eq!(
    leading_null.decimal_lane(0).map(<[SqlDecimal]>::len),
    Some(2)
  );
  assert_eq!(leading_null.owned(0, 0), Some(OwnedDatum::Null));
  assert_eq!(leading_null.owned(1, 0), Some(dec(900, 2)));

  // Append a Decimal64 chunk onto a mismatched Decimal64 scale without losing rows.
  let mut left = DataChunk::new(vec![SqlType::Numeric]);
  left.push_owned_li(&[dec(10, 1)])?;
  let mut right = DataChunk::new(vec![SqlType::Numeric]);
  right.push_owned_li(&[dec(25, 2)])?;
  right.push_null_row()?;
  left.append(&right)?;
  assert_eq!(left.decimal_lane(0).map(<[SqlDecimal]>::len), Some(3));
  assert_eq!(left.owned(0, 0), Some(dec(10, 1)));
  assert_eq!(left.owned(1, 0), Some(dec(25, 2)));
  assert_eq!(left.owned(2, 0), Some(OwnedDatum::Null));
  Ok(())
}
