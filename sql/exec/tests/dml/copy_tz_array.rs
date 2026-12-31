//! `COPY TO` rendering of `timestamptz` arrays under a session time zone.

use anydb_base::{Datum, OwnedDatum, SqlArrayBuilder};
use anydb_exec::{DataRow, copy_to_text, copy_to_text_tz};
use anydb_spi_type::SqlType;
use jiff::{
  Timestamp,
  tz::{Offset, TimeZone},
};

fn ts(micro: i64) -> Datum<'static> {
  Datum::Timestamp(Timestamp::from_microsecond(micro).expect("timestamp"))
}

fn array(dim_li: &[i32], micro_li: &[i64]) -> OwnedDatum {
  let lbound_li = vec![1; dim_li.len()];
  let mut builder = SqlArrayBuilder::with_dim_li(
    SqlType::TimestampTz,
    dim_li,
    &lbound_li,
    false,
    micro_li.len().saturating_mul(8),
  )
  .expect("array builder");
  for micro in micro_li {
    builder.push_datum(ts(*micro)).expect("element");
  }
  OwnedDatum::Array(builder.finish().expect("array"))
}

#[test]
fn copy_to_text_tz_renders_nested_timestamptz_array() {
  let zone = TimeZone::fixed(Offset::from_seconds(19_800).expect("offset"));
  let start = Timestamp::from_microsecond(1_704_067_200_000_000)
    .expect("timestamp")
    .as_microsecond();
  let hour = 3_600_000_000_i64;
  let micro_li = [start, start + hour, start + 2 * hour, start + 3 * hour];
  let row: DataRow = vec![array(&[2, 2], &micro_li)];
  let text = copy_to_text_tz(&[row], '\t', Some(&zone));
  assert_eq!(
    text,
    "{{\"2024-01-01 05:30:00+05:30\",\"2024-01-01 06:30:00+05:30\"},\
     {\"2024-01-01 07:30:00+05:30\",\"2024-01-01 08:30:00+05:30\"}}\n"
  );
}

#[test]
fn copy_to_text_keeps_utc_and_renders_null_element() {
  let mut builder =
    SqlArrayBuilder::with_capacity(SqlType::TimestampTz, 2, true, 0).expect("array builder");
  builder.push_datum(ts(0)).expect("element");
  builder.push_null().expect("null");
  let row: DataRow = vec![OwnedDatum::Array(builder.finish().expect("array"))];
  assert_eq!(
    copy_to_text(&[row], '\t'),
    "{\"1970-01-01 00:00:00+00\",NULL}\n"
  );
}
