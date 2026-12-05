//! PostgreSQL array parsing, comparison, subscript and text-element edge cases.

use anydb_base::{Datum, OwnedDatum, PgArray, PgArrayBuilder, PgInterval, SqlType};

fn parse(ty: SqlType, text: &str) -> PgArray {
  PgArray::parse_pg_text(ty, text.as_bytes()).expect("valid array text")
}

#[test]
fn multibyte_escapes_and_escaped_literals_are_preserved() {
  let arr = parse(SqlType::Text, r#"{"\你"}"#);
  assert_eq!(arr.as_ref().get_str(0), Some("你"));

  let literal_null = parse(SqlType::Text, r#"{\NULL}"#);
  assert_eq!(literal_null.as_ref().get_str(0), Some("NULL"));

  let trailing_space = parse(SqlType::Text, r#"{a\ }"#);
  assert_eq!(trailing_space.as_ref().get_str(0), Some("a "));
}

#[test]
fn malformed_bounds_and_empty_dimensions_are_rejected() {
  assert!(PgArray::parse_pg_text(SqlType::Int4, b"[1:3]={1,2}").is_err());
  assert!(PgArray::parse_pg_text(SqlType::Int4, b"{{}}").is_err());
  assert!(PgArray::parse_pg_text(SqlType::Int4, b"{1,2").is_err());
  assert!(PgArray::parse_pg_text(SqlType::Int4, b"[1:2]={1,2}").is_ok());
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
  let shorter = PgArray::from_i32_slice(&[2]);
  let longer = PgArray::from_i32_slice(&[1, 2]);
  assert!(shorter > longer);

  let same_prefix_a = PgArray::from_i32_slice(&[1]);
  let same_prefix_b = PgArray::from_i32_slice(&[1, 2]);
  assert!(same_prefix_a < same_prefix_b);
}

#[test]
fn float_arrays_follow_postgresql_total_order() {
  let nan = PgArray::from_f64_slice(&[f64::NAN]);
  let infinity = PgArray::from_f64_slice(&[f64::INFINITY]);
  let negative_infinity = PgArray::from_f64_slice(&[f64::NEG_INFINITY]);
  assert!(nan > infinity);
  assert!(infinity > negative_infinity);
  assert_eq!(
    PgArray::from_f64_slice(&[-0.0]),
    PgArray::from_f64_slice(&[0.0])
  );
}

#[test]
fn temporal_and_vector_elements_round_trip_from_text() {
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
      PgInterval {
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
fn builder_upgrades_to_a_null_bitmap_on_demand() {
  let mut builder = PgArrayBuilder::with_capacity(SqlType::Int4, 2, false, 0).unwrap();
  builder.push_fixed_bytes(&7_i32.to_le_bytes());
  builder.push_null();
  let array = builder.finish().unwrap();
  let reader = array.as_ref();
  assert!(reader.has_null());
  assert_eq!(reader.get_owned(0), Some(OwnedDatum::Int4(7)));
  assert!(reader.is_null(1));
  assert_eq!(reader.get_owned(1), Some(OwnedDatum::Null));
}
