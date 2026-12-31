//! PostgreSQL array parsing, comparison, subscript and text-element edge cases.

use anydb_base::{Datum, Error, MICRO_PER_DAY, OwnedDatum, SqlArray, SqlArrayBuilder, SqlInterval};
use anydb_spi_type::SqlType;
use jiff::Timestamp;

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
  assert!(matches!(
    SqlArray::parse_pg_text(SqlType::Int4, b"[1:3]={1,2}"),
    Err(Error::InvalidText(_))
  ));
  assert!(matches!(
    SqlArray::parse_pg_text(SqlType::Int4, b"{{}}"),
    Err(Error::InvalidText(_))
  ));
  assert!(matches!(
    SqlArray::parse_pg_text(SqlType::Int4, b"{1,2"),
    Err(Error::InvalidText(_))
  ));
  let bounded = SqlArray::parse_pg_text(SqlType::Int4, b"[1:2]={1,2}").expect("valid bounds");
  assert_eq!(bounded.as_ref().ndim(), 1);
  assert_eq!(bounded.as_ref().dim_len(0), Some(2));
  assert_eq!(bounded.as_ref().lbound(0), Some(1));
  assert_eq!(bounded.as_ref().get_i32(0), Some(1));
  assert_eq!(bounded.as_ref().get_i32(1), Some(2));
}

#[test]
fn mixed_depth_ragged_literal_is_rejected() {
  for text in ["{{{1}},{2}}", "{{1},{{2}}}", "{{{1,2}},{3}}"] {
    assert!(
      matches!(
        SqlArray::parse_pg_text(SqlType::Int4, text.as_bytes()),
        Err(Error::InvalidText("ragged multidimensional array"))
      ),
      "{text}"
    );
  }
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
  let end_of_day = SqlArray::parse_pg_text(SqlType::Time, b"{24:00:00}").expect("24:00:00 valid");
  assert_eq!(
    end_of_day.as_ref().get_owned(0),
    Some(OwnedDatum::Time(MICRO_PER_DAY))
  );
  assert!(matches!(
    SqlArray::parse_pg_text(SqlType::Time, b"{24:00:00.5}"),
    Err(Error::InvalidText("invalid time array element"))
  ));
  assert!(matches!(
    SqlArray::parse_pg_text(SqlType::Time, b"{-01:00:00}"),
    Err(Error::InvalidText("invalid time array element"))
  ));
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
  // `timetz` equality includes the zone offset, not only the UTC instant.
  assert!(!utc.as_ref().contains(same_instant.as_ref()));
  assert_eq!(utc.as_ref().any_eq(Datum::TimeTz(0, 0)), Some(false));
  assert!(utc.as_ref().contains(utc.as_ref()));
  assert_eq!(
    utc.as_ref().any_eq(Datum::TimeTz(3_600_000_000, 3_600)),
    Some(true)
  );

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
  builder.push_fixed_bytes(&7_i32.to_le_bytes()).unwrap();
  builder.push_null().unwrap();
  let array = builder.finish().unwrap();
  let reader = array.as_ref();
  assert!(reader.has_null());
  assert_eq!(reader.get_owned(0), Some(OwnedDatum::Int4(7)));
  assert!(reader.is_null(1));
  assert_eq!(reader.get_owned(1), Some(OwnedDatum::Null));
}

#[test]
fn builder_rejects_width_mismatch_and_overflow() {
  let mut fixed = SqlArrayBuilder::with_capacity(SqlType::Int4, 1, false, 0).unwrap();
  assert!(matches!(
    fixed.push_fixed_bytes(&[0_u8; 3]),
    Err(Error::InvalidParameter(
      "fixed array element width mismatch"
    ))
  ));
  assert!(matches!(
    fixed.push_fixed_bytes(&[0_u8; 5]),
    Err(Error::InvalidParameter(
      "fixed array element width mismatch"
    ))
  ));
  assert!(matches!(
    fixed.push_varlen_bytes(b"x"),
    Err(Error::InvalidParameter(
      "varlen element pushed to fixed array"
    ))
  ));
  fixed.push_fixed_bytes(&[0_u8; 4]).unwrap();
  assert!(matches!(
    fixed.push_fixed_bytes(&[0_u8; 4]),
    Err(Error::InvalidParameter(
      "array builder element count overflow"
    ))
  ));
  assert!(matches!(
    fixed.push_null(),
    Err(Error::InvalidParameter(
      "array builder element count overflow"
    ))
  ));

  let mut varlen = SqlArrayBuilder::with_capacity(SqlType::Text, 1, false, 0).unwrap();
  assert!(matches!(
    varlen.push_fixed_bytes(b"x"),
    Err(Error::InvalidParameter(
      "fixed element pushed to varlen array"
    ))
  ));
  varlen.push_varlen_bytes(b"x").unwrap();
  assert!(matches!(
    varlen.push_varlen_bytes(b"y"),
    Err(Error::InvalidParameter(
      "array builder element count overflow"
    ))
  ));
}

#[test]
fn text_backed_array_type_is_byte_comparable() {
  const VALUE_LI: [&str; 17] = [
    "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16",
  ];
  let item_li: Vec<Datum<'_>> = VALUE_LI.iter().map(|value| Datum::Text(value)).collect();
  for ty in [SqlType::Cstring, SqlType::Unknown] {
    let full = SqlArray::from_datum_slice(ty, &item_li).unwrap();
    let sub = SqlArray::from_datum_slice(ty, &[Datum::Text("3"), Datum::Text("11")]).unwrap();
    assert!(full.as_ref().contains(sub.as_ref()), "{ty:?}");
    assert!(sub.as_ref().contained_by(full.as_ref()), "{ty:?}");
    // 17 * 17 > 256 takes the hash-set path for both operators.
    assert!(full.as_ref().contains(full.as_ref()), "{ty:?}");
    assert!(full.as_ref().overlaps(full.as_ref()), "{ty:?}");
  }
}

#[test]
fn timestamp_accepts_bc_and_utc_suffix_and_clock_omits_second() {
  let bc = parse(SqlType::Timestamp, r#"{"0001-01-01 00:00:00 BC"}"#);
  let ad = parse(SqlType::Timestamp, r#"{"0001-01-01 00:00:00"}"#);
  match (bc.as_ref().get_owned(0), ad.as_ref().get_owned(0)) {
    (Some(OwnedDatum::Timestamp(bc)), Some(OwnedDatum::Timestamp(ad))) => {
      // Year zero is a leap year, so 1 BC starts 366 days before 1 AD.
      assert_eq!(
        ad.as_microsecond() - bc.as_microsecond(),
        366 * MICRO_PER_DAY
      );
    }
    other => panic!("unexpected {other:?}"),
  }

  let utc = parse(SqlType::Timestamp, r#"{"2018-01-01T12:00:00Z"}"#);
  let utc_lower = parse(SqlType::Timestamp, r#"{"2018-01-01T12:00:00z"}"#);
  let plain = parse(SqlType::Timestamp, r#"{"2018-01-01 12:00:00"}"#);
  assert_eq!(utc, plain);
  assert_eq!(utc_lower, plain);

  let short = parse(SqlType::Time, r#"{"12:34"}"#);
  assert_eq!(
    short.as_ref().get_owned(0),
    Some(OwnedDatum::Time(45_240_000_000))
  );
  assert_eq!(short, parse(SqlType::Time, r#"{"12:34:00"}"#));
}

#[test]
fn date_clock_and_offset_field_reject_signed_segment() {
  for (ty, text, want) in [
    (
      SqlType::Date,
      r#"{"2024-+01-+01"}"#,
      "invalid date array element",
    ),
    (
      SqlType::Time,
      r#"{"12:+30:00"}"#,
      "invalid time array element",
    ),
    (
      SqlType::TimeTz,
      r#"{"12:00:00++1:+2"}"#,
      "invalid timetz array element",
    ),
    (
      SqlType::Timestamp,
      r#"{"2018-01-01 12:00:00++1:+2"}"#,
      "invalid timestamp array element",
    ),
    (
      SqlType::Interval,
      r#"{"1 day 12:+00:00"}"#,
      "invalid interval array element",
    ),
  ] {
    assert!(
      matches!(
        SqlArray::parse_pg_text(ty, text.as_bytes()),
        Err(Error::InvalidText(msg)) if msg == want
      ),
      "{text}"
    );
  }
  // A sign is only legal once, on the whole offset or interval component.
  let tz = SqlArray::parse_pg_text(SqlType::TimeTz, b"{12:00:00+05:30}").expect("timetz valid");
  assert_eq!(
    tz.as_ref().get_owned(0),
    Some(OwnedDatum::TimeTz(43_200_000_000, 19_800))
  );
  // `timestamp` ignores the offset; `timestamptz` applies it to reach UTC.
  let ts = parse(SqlType::Timestamp, "{2018-01-01 12:00:00-05:30}");
  assert_eq!(
    ts.as_ref().get_owned(0),
    Some(OwnedDatum::Timestamp(
      Timestamp::from_microsecond(1_514_808_000_000_000).unwrap()
    ))
  );
  let ts_tz = parse(SqlType::TimestampTz, "{2018-01-01 12:00:00-05:30}");
  assert_eq!(
    ts_tz.as_ref().get_owned(0),
    Some(OwnedDatum::Timestamp(
      Timestamp::from_microsecond(1_514_827_800_000_000).unwrap()
    ))
  );
}

#[test]
fn extreme_year_literal_is_rejected_without_overflow() {
  for (ty, text, want) in [
    (
      SqlType::Date,
      r#"{"99999999999999999-03-01"}"#,
      "invalid date array element",
    ),
    (
      SqlType::Date,
      r#"{"-9223372036854775808-01-01 BC"}"#,
      "invalid date array element",
    ),
    (
      SqlType::Timestamp,
      r#"{"99999999999999999-03-01 00:00:00"}"#,
      "invalid timestamp array element",
    ),
    (
      SqlType::Timestamp,
      r#"{"-9223372036854775808-01-01 00:00:00 BC"}"#,
      "invalid timestamp array element",
    ),
  ] {
    assert!(
      matches!(
        SqlArray::parse_pg_text(ty, text.as_bytes()),
        Err(Error::InvalidText(msg)) if msg == want
      ),
      "{text}"
    );
  }
}

#[test]
fn vector_element_equality_matches_postgres() {
  assert!(matches!(
    SqlArray::from_datum_slice(
      SqlType::Vector,
      &[Datum::Vector(&[f32::from_bits(0x7fc0_0001)])],
    ),
    Err(Error::NumericNotFinite)
  ));

  let zero = SqlArray::from_datum_slice(SqlType::Vector, &[Datum::Vector(&[0.0, 1.0])]).unwrap();
  assert_eq!(
    zero.as_ref().any_eq(Datum::Vector(&[-0.0, 1.0])),
    Some(true)
  );
  assert_eq!(zero.as_ref().any_eq(Datum::Vector(&[0.0])), Some(false));
  assert_eq!(
    zero.as_ref().any_eq(Datum::Vector(&[0.0, 2.0])),
    Some(false)
  );
}

#[test]
fn inet_array_order_follows_network_prefix() {
  let left = parse(SqlType::Inet, "{10.0.0.1/8}");
  let right = parse(SqlType::Inet, "{10.0.0.0/16}");
  assert!(left < right);
  assert!(right > left);
}

#[test]
fn timetz_array_equality_and_containment_include_offset() {
  let plus_one = parse(SqlType::TimeTz, "{13:00:00+01}");
  let utc = parse(SqlType::TimeTz, "{12:00:00+00}");
  assert!(plus_one < utc);
  assert_ne!(plus_one, utc);
  assert!(!plus_one.as_ref().contains(utc.as_ref()));
  assert!(!utc.as_ref().contains(plus_one.as_ref()));
  assert_eq!(
    plus_one
      .as_ref()
      .any_eq(Datum::TimeTz(46_800_000_000, 3_600)),
    Some(true)
  );
  assert_eq!(
    plus_one.as_ref().any_eq(Datum::TimeTz(43_200_000_000, 0)),
    Some(false)
  );
  assert_eq!(
    utc.as_ref().any_eq(Datum::TimeTz(46_800_000_000, 3_600)),
    Some(false)
  );
}

#[test]
fn vector_array_text_rejects_non_finite_and_normalizes_zero() {
  assert!(matches!(
    SqlArray::parse_pg_text(SqlType::Vector, b"{\"[NaN, Infinity, -0.0]\"}"),
    Err(Error::NumericNotFinite)
  ));
  let normalized = parse(SqlType::Vector, r#"{"[-0.0, 1.5]"}"#);
  let Some(OwnedDatum::Vector(value_li)) = normalized.as_ref().get_owned(0) else {
    panic!("unexpected vector element");
  };
  assert_eq!(value_li, vec![0.0, 1.5]);
  assert_eq!(value_li[0].to_bits(), 0);

  let from_datum =
    SqlArray::from_datum_slice(SqlType::Vector, &[Datum::Vector(&[-0.0, f32::INFINITY])]);
  assert!(matches!(from_datum, Err(Error::NumericNotFinite)));
  let normalized_datum =
    SqlArray::from_datum_slice(SqlType::Vector, &[Datum::Vector(&[-0.0])]).unwrap();
  let Some(OwnedDatum::Vector(value_li)) = normalized_datum.as_ref().get_owned(0) else {
    panic!("unexpected vector element");
  };
  assert_eq!(value_li[0].to_bits(), 0);
}

#[test]
fn dialect_element_array_round_trip_through_text() {
  let year = SqlArray::from_datum_slice(SqlType::Year, &[Datum::Int2(2024), Datum::Null]).unwrap();
  assert_eq!(year.as_ref().get_owned(0), Some(OwnedDatum::Int2(2024)));
  assert_eq!(year.as_ref().get_owned(1), Some(OwnedDatum::Null));
  assert_eq!(year.to_string(), "{2024,NULL}");
  let parsed = SqlArray::parse_pg_text(SqlType::Year, b"{1999,-1}").unwrap();
  assert_eq!(parsed.as_ref().get_owned(0), Some(OwnedDatum::Int2(1999)));
  assert_eq!(parsed.as_ref().get_owned(1), Some(OwnedDatum::Int2(-1)));

  let set = SqlArray::from_datum_slice(SqlType::Set64, &[Datum::Uint8(u64::MAX)]).unwrap();
  assert_eq!(set.as_ref().get_owned(0), Some(OwnedDatum::Uint8(u64::MAX)));
  assert_eq!(set.to_string(), "{18446744073709551615}");

  let binary_float =
    SqlArray::from_datum_slice(SqlType::BinaryFloat, &[Datum::Float4(1.5)]).unwrap();
  assert_eq!(
    binary_float.as_ref().get_owned(0),
    Some(OwnedDatum::Float4(1.5))
  );
  assert_eq!(binary_float.to_string(), "{1.5}");

  let binary_double =
    SqlArray::from_datum_slice(SqlType::BinaryDouble, &[Datum::Float8(2.5)]).unwrap();
  assert_eq!(
    binary_double.as_ref().get_owned(0),
    Some(OwnedDatum::Float8(2.5))
  );
  assert_eq!(binary_double.to_string(), "{2.5}");
}

#[test]
fn byte_and_document_element_array_round_trip() {
  for ty in [SqlType::Bytea, SqlType::Raw, SqlType::Blob] {
    let arr = SqlArray::from_datum_slice(ty, &[Datum::Bytea(b"\x01\xff")]).unwrap();
    match arr.as_ref().get_owned(0) {
      Some(OwnedDatum::Bytea(value)) => assert_eq!(value.as_slice(), b"\x01\xff"),
      other => panic!("unexpected {other:?}"),
    }
    let reparsed = SqlArray::parse_pg_text(ty, arr.to_string().as_bytes()).unwrap();
    assert_eq!(reparsed, arr, "{ty:?}");
  }

  for ty in [SqlType::Clob, SqlType::Json] {
    let arr = SqlArray::from_datum_slice(ty, &[Datum::Text(r#"{"a":1}"#)]).unwrap();
    assert_eq!(arr.as_ref().get_str(0), Some(r#"{"a":1}"#));
    let reparsed = SqlArray::parse_pg_text(ty, arr.to_string().as_bytes()).unwrap();
    assert_eq!(reparsed, arr, "{ty:?}");
  }
}

#[test]
fn date_infinity_sentinel_round_trips_through_text() {
  for (text, day, expected) in [
    ("infinity", i32::MAX, "infinity"),
    ("+infinity", i32::MAX, "infinity"),
    ("-infinity", i32::MIN, "-infinity"),
  ] {
    let arr = SqlArray::parse_pg_text(SqlType::Date, format!("{{{text}}}").as_bytes()).unwrap();
    assert_eq!(
      arr.as_ref().get_owned(0),
      Some(OwnedDatum::Date(day)),
      "{text}"
    );
    assert_eq!(arr.to_string(), format!("{{{expected}}}"), "{text}");
  }
}

#[test]
fn date_boundary_sentinels_match_pg_temporal_wire() {
  // `validate_unix_day` rejects days that collide with the Unix sentinels or
  // with the PostgreSQL epoch `i32` infinity sentinels.
  for text in [
    "{5881580-07-11}",
    "{5877642-06-23 BC}",
    "{5877612-06-22 BC}",
  ] {
    assert!(
      matches!(
        SqlArray::parse_pg_text(SqlType::Date, text.as_bytes()),
        Err(Error::InvalidText("invalid date array element"))
      ),
      "{text}"
    );
  }
  // The adjacent finite days sit on the legal PG-epoch bounds and round-trip through text.
  for (text, day, expected) in [
    (
      "{5877612-06-23 BC}",
      i32::MIN + 10_958,
      r#"{"5877612-06-23 BC"}"#,
    ),
    ("{5881580-07-10}", i32::MAX - 1, "{5881580-07-10}"),
  ] {
    let arr = SqlArray::parse_pg_text(SqlType::Date, text.as_bytes()).unwrap();
    assert_eq!(
      arr.as_ref().get_owned(0),
      Some(OwnedDatum::Date(day)),
      "{text}"
    );
    assert_eq!(arr.to_string(), expected, "{text}");
  }
}

#[test]
fn invalid_utf8_text_array_element_decodes_to_none() {
  let mut builder = SqlArrayBuilder::with_capacity(SqlType::Text, 1, false, 1).unwrap();
  builder.push_varlen_bytes(&[0xff, 0xfe]).unwrap();
  let array = builder.finish().unwrap();
  let reader = array.as_ref();
  assert_eq!(reader.raw_elem_slice(0), Some(&[0xff, 0xfe][..]));
  assert_eq!(reader.get_datum(0), None);
  assert_eq!(reader.get_owned(0), None);
  assert_eq!(reader.get_str(0), None);
}

#[test]
fn int4_and_date_never_cross_match() {
  let day = 17_532;
  let int_arr = SqlArray::from_datum_slice(SqlType::Int4, &[Datum::Int4(day)]).unwrap();
  let date_arr = SqlArray::from_datum_slice(SqlType::Date, &[Datum::Date(day)]).unwrap();
  assert_eq!(int_arr.as_ref().any_eq(Datum::Int4(day)), Some(true));
  assert_eq!(int_arr.as_ref().any_eq(Datum::Date(day)), Some(false));
  assert_eq!(date_arr.as_ref().any_eq(Datum::Date(day)), Some(true));
  assert_eq!(date_arr.as_ref().any_eq(Datum::Int4(day)), Some(false));
}

#[test]
fn whitespace_only_empty_literal_matches_compact_form() {
  for ty in [SqlType::Int4, SqlType::Text] {
    let compact = SqlArray::parse_pg_text(ty, b"{}").unwrap();
    let spaced = SqlArray::parse_pg_text(ty, b"{ }").unwrap();
    assert_eq!(compact, spaced, "{ty:?}");
    assert!(spaced.as_ref().is_empty());
  }
  assert!(matches!(
    SqlArray::parse_pg_text(SqlType::Int4, b"[1:0]={}"),
    Err(Error::InvalidText(
      "non-empty array bounds cannot describe an empty literal"
    ))
  ));
  assert!(matches!(
    SqlArray::parse_pg_text(SqlType::Int4, b"[1:0]={ }"),
    Err(Error::InvalidText(
      "non-empty array bounds cannot describe an empty literal"
    ))
  ));
}

#[test]
fn builder_rejects_pseudo_element_type() {
  for ty in [SqlType::Void, SqlType::Trigger, SqlType::AnyArray] {
    assert!(
      matches!(
        SqlArrayBuilder::with_capacity(ty, 1, false, 0),
        Err(Error::DatumType)
      ),
      "{ty:?}"
    );
    assert!(
      matches!(
        SqlArrayBuilder::with_dim_li(ty, &[1], &[1], false, 0),
        Err(Error::DatumType)
      ),
      "{ty:?}"
    );
  }
}

#[test]
fn empty_pseudo_type_array_uses_a_safe_placeholder() {
  let empty = SqlArray::empty(SqlType::Void);
  assert!(empty.as_ref().is_empty());
  assert!(matches!(
    SqlArray::from_datum_slice(SqlType::Void, &[]),
    Err(Error::DatumType)
  ));
  assert!(matches!(
    SqlArray::from_owned_slice(SqlType::Void, &[]),
    Err(Error::DatumType)
  ));
  assert!(matches!(
    SqlArray::parse_pg_text(SqlType::Void, b"{}"),
    Err(Error::DatumType)
  ));
  assert!(matches!(
    SqlArray::parse_pg_text(SqlType::Void, b"{1}"),
    Err(Error::DatumType)
  ));
}

#[test]
fn year_zero_calendar_literal_is_rejected() {
  // PostgreSQL has no year zero; the calendar jumps from 1 BC to 1 AD.
  for (ty, text, want) in [
    (
      SqlType::Date,
      r#"{0000-01-01}"#,
      "invalid date array element",
    ),
    (
      SqlType::Date,
      r#"{0000-01-01 BC}"#,
      "invalid date array element",
    ),
    (
      SqlType::Timestamp,
      r#"{0000-01-01}"#,
      "invalid timestamp array element",
    ),
    (
      SqlType::Timestamp,
      r#"{0000-01-01 BC}"#,
      "invalid timestamp array element",
    ),
    (
      SqlType::Timestamp,
      r#"{0000-01-01 00:00:00}"#,
      "invalid timestamp array element",
    ),
    (
      SqlType::Timestamp,
      r#"{0000-01-01 00:00:00 BC}"#,
      "invalid timestamp array element",
    ),
  ] {
    assert!(
      matches!(
        SqlArray::parse_pg_text(ty, text.as_bytes()),
        Err(Error::InvalidText(msg)) if msg == want
      ),
      "{ty:?} {text}"
    );
  }
  for (ty, text, want) in [
    (SqlType::Date, r#"{0001-01-01}"#, OwnedDatum::Date(-719_162)),
    (
      SqlType::Date,
      r#"{0001-01-01 BC}"#,
      OwnedDatum::Date(-719_528),
    ),
    (
      SqlType::Timestamp,
      r#"{0001-01-01 00:00:00}"#,
      OwnedDatum::Timestamp(Timestamp::from_microsecond(-719_162 * MICRO_PER_DAY).unwrap()),
    ),
    (
      SqlType::Timestamp,
      r#"{0001-01-01 00:00:00 BC}"#,
      OwnedDatum::Timestamp(Timestamp::from_microsecond(-719_528 * MICRO_PER_DAY).unwrap()),
    ),
  ] {
    let parsed = SqlArray::parse_pg_text(ty, text.as_bytes()).expect("valid year 1 literal");
    assert_eq!(parsed.as_ref().get_owned(0), Some(want), "{ty:?} {text}");
  }
}

#[test]
fn float4_array_prints_the_shortest_single_precision_form() {
  for ty in [SqlType::Float4, SqlType::BinaryFloat] {
    let arr = SqlArray::from_datum_slice(ty, &[Datum::Float4(0.1)]).unwrap();
    assert_eq!(arr.to_string(), "{0.1}", "{ty:?}");
    assert_eq!(arr.as_ref().get_owned(0), Some(OwnedDatum::Float4(0.1)));
  }

  let special = SqlArray::from_datum_slice(
    SqlType::Float4,
    &[
      Datum::Float4(f32::NAN),
      Datum::Float4(f32::INFINITY),
      Datum::Float4(f32::NEG_INFINITY),
    ],
  )
  .unwrap();
  assert_eq!(special.to_string(), "{NaN,Infinity,-Infinity}");
}

#[test]
fn xid_and_cid_array_share_uint4_storage() {
  for ty in [SqlType::Xid, SqlType::Cid] {
    let arr =
      SqlArray::from_datum_slice(ty, &[Datum::Uint4(7), Datum::Null, Datum::Uint4(9)]).unwrap();
    let reader = arr.as_ref();
    assert_eq!(reader.elem_type(), ty);
    assert_eq!(reader.get_owned(0), Some(OwnedDatum::Uint4(7)));
    assert_eq!(reader.get_owned(1), Some(OwnedDatum::Null));
    assert_eq!(reader.get_owned(2), Some(OwnedDatum::Uint4(9)));
    assert_eq!(reader.any_eq(Datum::Uint4(9)), Some(true));
    assert_eq!(reader.any_eq(Datum::Uint4(5)), None);
    assert_eq!(arr.to_string(), "{7,NULL,9}");

    let parsed = parse(ty, "{10,20,30}");
    assert_eq!(parsed.to_string(), "{10,20,30}");
    assert_eq!(parsed.as_ref().get_owned(1), Some(OwnedDatum::Uint4(20)));
    let needle_sub = parse(ty, "{20,30}");
    assert!(parsed.as_ref().contains(needle_sub.as_ref()));
    let needle_overlap = parse(ty, "{30,99}");
    assert!(parsed.as_ref().overlaps(needle_overlap.as_ref()));
    assert!(parse(ty, "{10}") < parse(ty, "{10,20}"));

    let reparsed = SqlArray::parse_pg_text(ty, arr.to_string().as_bytes()).unwrap();
    assert_eq!(reparsed, arr, "{ty:?}");
  }
}
