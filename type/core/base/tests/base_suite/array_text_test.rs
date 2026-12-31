//! PostgreSQL array text rendering for temporal and special float elements.

use anydb_base::{OwnedDatum, SqlArray};
use anydb_spi_type::SqlType;
use jiff::Timestamp;

#[test]
fn timestamp_element_use_postgresql_text_format() {
  let stamp = Timestamp::from_microsecond(1_514_808_000_000_000).unwrap();
  let arr =
    SqlArray::from_owned_slice(SqlType::Timestamp, &[OwnedDatum::Timestamp(stamp)]).unwrap();
  assert_eq!(arr.to_string(), "{\"2018-01-01 12:00:00\"}");
}

#[test]
fn float_element_spell_special_value_like_postgresql() {
  let arr = SqlArray::from_owned_slice(
    SqlType::Float4,
    &[
      OwnedDatum::Float4(f32::NAN),
      OwnedDatum::Float4(f32::INFINITY),
      OwnedDatum::Float4(f32::NEG_INFINITY),
    ],
  )
  .unwrap();
  assert_eq!(arr.to_string(), "{NaN,Infinity,-Infinity}");
}
