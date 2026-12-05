//! PostgreSQL array parsing, comparison, subscript and text-element edge cases.

use anydb_base::{Datum, OwnedDatum, SqlArray, SqlArrayBuilder, SqlInterval, SqlType};

fn parse(ty: SqlType, text: &str) -> SqlArray {
  SqlArray::parse_pg_text(ty, text.as_bytes()).expect("valid array text")
}

#[test]
fn multibyte_escape_and_escaped_literal_are_preserved() {
  let arr = parse(SqlType::Text, r#"{"\你"}"#);
  assert_eq!(arr.as_ref().get_str(0), Some("你"));

  let literal_null = parse(SqlType::Text, r#"{\NULL}"#);
  assert_eq!(literal_null.as_ref().get_str(0), Some("NULL"));

  let trailing_space = parse(SqlType::Text, r#"{a\ }"#);
  assert_eq!(trailing_space.as_ref().get_str(0), Some("a "));
}

#[test]
fn malformed_bound_and_empty_dimension_are_rejected() {
  assert!(SqlArray::parse_pg_text(SqlType::Int4, b"[1:3]={1,2}").is_err());
  assert!(SqlArray::parse_pg_text(SqlType::Int4, b"{{}}").is_err());
  assert!(SqlArray::parse_pg_text(SqlType::Int4, b"{1,2").is_err());
  assert!(SqlArray::parse_pg_text(SqlType::Int4, b"[1:2]={1,2}").is_ok());
}

#[test]
fn position_clamps_start_below_the_lower_bound() {
  let arr = parse(SqlType::Int4, "[5:7]={10,20,30}");
  assert_eq!(arr.as_ref().position(Datum::Int4(20), 1), Some(6));
  assert_eq!(arr.as_ref().position(Datum::Int4(10), 0), Some(5));
  assert_eq!(arr.as_ref().position(Datum::Null, 1), None);
  assert_eq!(arr.as_ref().position(Datum::Int4(99), 1), None);
}

#[test]
fn array_ordering_is_element_first_then_shape() {
  let shorter = SqlArray::from_i32_slice(&[2]).unwrap();
  let longer = SqlArray::from_i32_slice(&[1, 2]).unwrap();
  assert!(shorter > longer);

  let same_prefix_a = SqlArray::from_i32_slice(&[1]).unwrap();
  let same_prefix_b = SqlArray::from_i32_slice(&[1, 2]).unwrap();
  assert!(same_prefix_a < same_prefix_b);
}

#[test]
fn float_array_follow_postgresql_total_order() {
  let nan = SqlArray::from_f64_slice(&[f64::NAN]).unwrap();
  let infinity = SqlArray::from_f64_slice(&[f64::INFINITY]).unwrap();
  let negative_infinity = SqlArray::from_f64_slice(&[f64::NEG_INFINITY]).unwrap();
  assert!(nan > infinity);
  assert!(infinity > negative_infinity);
  assert_eq!(
    SqlArray::from_f64_slice(&[-0.0]).unwrap(),
    SqlArray::from_f64_slice(&[0.0]).unwrap()
  );
}

#[test]
fn temporal_and_vector_element_round_trip_from_text() {
  let date = parse(SqlType::Date, r#"{"2018-01-01"}"#);
  assert!(matches!(
    date.as_ref().get_owned(0),
    Some(OwnedDatum::Date(17_532))
  ));

  let time = parse(SqlType::Time, r#"{"12:34:56"}"#);
  assert!(matches!(
    time.as_ref().get_owned(0),
    Some(OwnedDatum::Time(45_296_000_000))
  ));

  let stamp = parse(SqlType::Timestamp, r#"{"2018-01-01 12:00:00"}"#);
  match stamp.as_ref().get_owned(0) {
    Some(OwnedDatum::Timestamp(value)) => {
      assert_eq!(value.as_microsecond(), 1_514_808_000_000_000);
    }
    other => panic!("unexpected {other:?}"),
  }

  let interval = parse(SqlType::Interval, r#"{"1 year 2 mons 3 days 04:05:06"}"#);
  match interval.as_ref().get_owned(0) {
    Some(OwnedDatum::Interval(value)) => assert_eq!(
      value,
      SqlInterval {
        month: 14,
        day: 3,
        micro: 14_706_000_000,
      }
    ),
    other => panic!("unexpected {other:?}"),
  }

  let vector = parse(SqlType::Vector, r#"{"[1.5,2.5]"}"#);
  match vector.as_ref().get_owned(0) {
    Some(OwnedDatum::Vector(value)) => assert_eq!(value, vec![1.5, 2.5]),
    other => panic!("unexpected {other:?}"),
  }
}

#[test]
fn boolean_text_is_case_insensitive() {
  let arr = parse(SqlType::Bool, "{True,ON,f,yes,off}");
  assert_eq!(arr.as_ref().get_owned(0), Some(OwnedDatum::Bool(true)));
  assert_eq!(arr.as_ref().get_owned(1), Some(OwnedDatum::Bool(true)));
  assert_eq!(arr.as_ref().get_owned(2), Some(OwnedDatum::Bool(false)));
  assert_eq!(arr.as_ref().get_owned(3), Some(OwnedDatum::Bool(true)));
  assert_eq!(arr.as_ref().get_owned(4), Some(OwnedDatum::Bool(false)));
}

#[test]
fn time_literal_rejects_negative_and_fractional_hour_24() {
  assert!(SqlArray::parse_pg_text(SqlType::Time, b"{24:00:00}").is_ok());
  assert!(SqlArray::parse_pg_text(SqlType::Time, b"{24:00:00.5}").is_err());
  assert!(SqlArray::parse_pg_text(SqlType::Time, b"{-01:00:00}").is_err());
}

#[test]
fn float_and_temporal_key_match_comparison() {
  let nan_payload = SqlArray::from_datum_slice(
    SqlType::Float8,
    &[Datum::Float8(f64::from_bits(0x7ff8_0000_0000_0001))],
  )
  .unwrap();
  let nan_std = SqlArray::from_datum_slice(SqlType::Float8, &[Datum::Float8(f64::NAN)]).unwrap();
  assert!(nan_std.as_ref().contains(nan_payload.as_ref()));

  let zero = SqlArray::from_datum_slice(SqlType::Float8, &[Datum::Float8(0.0)]).unwrap();
  let negative_zero = SqlArray::from_datum_slice(SqlType::Float8, &[Datum::Float8(-0.0)]).unwrap();
  assert!(negative_zero.as_ref().contains(zero.as_ref()));

  let utc =
    SqlArray::from_datum_slice(SqlType::TimeTz, &[Datum::TimeTz(3_600_000_000, 3_600)]).unwrap();
  let same_instant = SqlArray::from_datum_slice(SqlType::TimeTz, &[Datum::TimeTz(0, 0)]).unwrap();
  assert!(utc.as_ref().contains(same_instant.as_ref()));
  assert_eq!(utc.as_ref().any_eq(Datum::TimeTz(0, 0)), Some(true));

  let month = SqlArray::from_datum_slice(
    SqlType::Interval,
    &[Datum::Interval(SqlInterval {
      month: 1,
      day: 0,
      micro: 0,
    })],
  )
  .unwrap();
  let thirty_day = SqlArray::from_datum_slice(
    SqlType::Interval,
    &[Datum::Interval(SqlInterval {
      month: 0,
      day: 30,
      micro: 0,
    })],
  )
  .unwrap();
  assert!(month.as_ref().contains(thirty_day.as_ref()));
  assert_eq!(
    month.as_ref().any_eq(Datum::Interval(SqlInterval {
      month: 0,
      day: 30,
      micro: 0,
    })),
    Some(true)
  );
}

#[test]
fn builder_upgrades_to_a_null_bitmap_on_demand() {
  let mut builder = SqlArrayBuilder::with_capacity(SqlType::Int4, 2, false, 0).unwrap();
  builder.push_fixed_bytes(&7_i32.to_le_bytes());
  builder.push_null().unwrap();
  let array = builder.finish().unwrap();
  let reader = array.as_ref();
  assert!(reader.has_null());
  assert_eq!(reader.get_owned(0), Some(OwnedDatum::Int4(7)));
  assert!(reader.is_null(1));
  assert_eq!(reader.get_owned(1), Some(OwnedDatum::Null));
}
