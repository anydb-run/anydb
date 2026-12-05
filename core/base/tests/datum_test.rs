use core::mem::size_of;

use anydb_base::{
  Datum, OwnedDatum, PG_EPOCH_UNIX_DAY, PgInterval, RowSlice, SqlType, civil_from_day, write_date,
  write_time, write_time_tz,
};
use jiff::Timestamp;
use uuid::Uuid;

#[test]
fn datum_exposes_its_sql_type() {
  assert!(size_of::<OwnedDatum>() <= 32);
  assert!(Datum::Null.is_null());
  assert_eq!(Datum::Null.sql_type(), None);
  assert_eq!(Datum::Bool(true).sql_type(), Some(SqlType::Bool));
  assert_eq!(Datum::Int4(7).sql_type(), Some(SqlType::Int4));
  assert_eq!(Datum::Text("hi").sql_type(), Some(SqlType::Text));
  assert_eq!(Datum::Bytea(b"hi").sql_type(), Some(SqlType::Bytea));
}

#[test]
fn borrowed_and_owned_datum_agree() {
  let borrowed = Datum::Text("payload");
  let owned = borrowed.into_owned();
  assert_eq!(owned, OwnedDatum::Text("payload".into()));
  assert_eq!(owned.as_datum(), borrowed);
  assert_eq!(owned.sql_type(), Some(SqlType::Text));

  let raw = Datum::Bytea(&[1, 2, 3]);
  let raw_owned = raw.into_owned();
  assert_eq!(raw_owned.as_datum(), raw);
}

#[test]
fn fixed_width_value_owns_cleanly() {
  let stamp = Timestamp::from_microsecond(1_000_000).unwrap();
  let id = Uuid::from_u128(42);
  assert_eq!(
    Datum::Timestamp(stamp).into_owned().as_datum(),
    Datum::Timestamp(stamp)
  );
  assert_eq!(Datum::Uuid(id).into_owned().as_datum(), Datum::Uuid(id));
  assert_eq!(
    Datum::Uint128(u128::MAX).into_owned().as_datum(),
    Datum::Uint128(u128::MAX)
  );
}

#[test]
fn row_slice_keeps_inline_order() {
  let mut row = RowSlice::new();
  assert!(row.is_empty());
  row.push(Datum::Int4(1));
  row.push(Datum::Text("x"));
  assert_eq!(row.len(), 2);
  assert_eq!(row.get(0), Some(Datum::Int4(1)));
  assert_eq!(row.get(1), Some(Datum::Text("x")));
  assert_eq!(row.get(2), None);
  assert_eq!(row.iter().count(), 2);
  assert_eq!(row[0], Datum::Int4(1));

  let copied = RowSlice::from_slice(&[Datum::Bool(false)]);
  assert_eq!(copied.get(0), Some(Datum::Bool(false)));
}

#[test]
fn row_slice_spills_past_inline_capacity() {
  let mut row = RowSlice::new();
  for index in 0..=anydb_base::ROW_INLINE_LEN {
    row.push(Datum::Int8(index as i64));
  }
  assert_eq!(row.len(), anydb_base::ROW_INLINE_LEN + 1);
  assert_eq!(row.get(anydb_base::ROW_INLINE_LEN), Some(Datum::Int8(16)));
}

fn assert_copy<T: Copy>() {}

#[test]
fn new_datum_variant_stays_copy() {
  assert_copy::<Datum<'static>>();
  let interval = PgInterval {
    month: 1,
    day: 2,
    micro: 3,
  };
  let datum = Datum::Vector(&[1.0, 2.0]);
  let copied = datum;
  assert_eq!(copied, datum);
  assert_eq!(
    Datum::Interval(interval).sql_type(),
    Some(SqlType::Interval)
  );
}

#[test]
fn new_datum_variant_maps_to_sql_type() {
  assert_eq!(Datum::Date(0).sql_type(), Some(SqlType::Date));
  assert_eq!(Datum::Time(0).sql_type(), Some(SqlType::Time));
  assert_eq!(Datum::TimeTz(0, 0).sql_type(), Some(SqlType::TimeTz));
  assert_eq!(
    Datum::Interval(PgInterval::default()).sql_type(),
    Some(SqlType::Interval)
  );
  assert_eq!(Datum::Vector(&[1.0]).sql_type(), Some(SqlType::Vector));
  assert_eq!(Datum::Oid(26).sql_type(), Some(SqlType::Oid));
  assert_eq!(Datum::Jsonb(b"{}").sql_type(), Some(SqlType::Jsonb));

  assert_eq!(SqlType::VECTOR, SqlType::EXT_BASE + 8);
  assert_eq!(SqlType::Vector.oid().get(), SqlType::VECTOR);
  assert_eq!(
    SqlType::from_oid(SqlType::Vector.oid()),
    Some(SqlType::Vector)
  );
  assert_eq!(SqlType::Vector.name(), "vector");
  assert!(SqlType::Vector.is_extension());
}

#[test]
fn new_datum_variant_round_trips_through_owned() {
  let interval = PgInterval {
    month: -1,
    day: 2,
    micro: -3_000_001,
  };
  assert_eq!(
    Datum::Date(19_723).into_owned().as_datum(),
    Datum::Date(19_723)
  );
  assert_eq!(
    Datum::Time(-4_500).into_owned().as_datum(),
    Datum::Time(-4_500)
  );
  assert_eq!(
    Datum::TimeTz(1_500, -45).into_owned().as_datum(),
    Datum::TimeTz(1_500, -45)
  );
  assert_eq!(
    Datum::Interval(interval).into_owned(),
    OwnedDatum::Interval(interval)
  );
  assert_eq!(
    Datum::Vector(&[1.5, -2.0]).into_owned(),
    OwnedDatum::Vector(vec![1.5, -2.0])
  );
  assert_eq!(
    Datum::Oid(u32::MAX).into_owned().as_datum(),
    Datum::Oid(u32::MAX)
  );
  assert_eq!(
    Datum::Jsonb(br#"{"a":1}"#).into_owned().as_datum(),
    Datum::Jsonb(br#"{"a":1}"#)
  );
}

#[test]
fn civil_and_date_formatting_match_proleptic_gregorian() {
  assert_eq!(civil_from_day(0), (1970, 1, 1));
  assert_eq!(civil_from_day(PG_EPOCH_UNIX_DAY), (2000, 1, 1));
  assert_eq!(civil_from_day(19_723), (2024, 1, 1));
  assert_eq!(civil_from_day(-719_162), (1, 1, 1));
  assert_eq!(civil_from_day(-719_163), (0, 12, 31));

  let mut text = String::new();
  assert_eq!(
    write_date(&mut text, PG_EPOCH_UNIX_DAY).map(|()| text.as_str()),
    Ok("2000-01-01")
  );
  text.clear();
  assert_eq!(
    write_date(&mut text, 19_723).map(|()| text.as_str()),
    Ok("2024-01-01")
  );
  text.clear();
  // Year zero has no representation, so PostgreSQL renders it as 1 BC.
  assert_eq!(
    write_date(&mut text, -719_163).map(|()| text.as_str()),
    Ok("0001-12-31 BC")
  );
}

#[test]
fn time_formatting_handles_sign_and_trims_fraction() {
  let case_li = [
    (0, "00:00:00"),
    (1_000_000, "00:00:01"),
    (1_500_000, "00:00:01.5"),
    (1_000_001, "00:00:01.000001"),
    (3_723_000_000, "01:02:03"),
    (86_399_999_999, "23:59:59.999999"),
    (-1_500_000, "-00:00:01.5"),
    (-86_400_000_000, "-24:00:00"),
  ];
  for (micro, expected) in case_li {
    let mut text = String::new();
    assert_eq!(
      write_time(&mut text, micro).map(|()| text.as_str()),
      Ok(expected)
    );
  }
}

#[test]
fn timetz_formatting_includes_sub_minute_offset() {
  let case_li = [
    ((0, 0), "00:00:00+00:00"),
    ((0, 28_800), "00:00:00+08:00"),
    ((0, -18_000), "00:00:00-05:00"),
    ((0, 90), "00:00:00+00:01:30"),
    ((0, -45), "00:00:00-00:00:45"),
    ((3_723_000_000, 3_630), "01:02:03+01:00:30"),
  ];
  for ((micro, offset), expected) in case_li {
    let mut text = String::new();
    assert_eq!(
      write_time_tz(&mut text, micro, offset).map(|()| text.as_str()),
      Ok(expected)
    );
  }
}

#[test]
fn interval_display_covers_each_field_and_sign() {
  let case_li = [
    (PgInterval::default(), "00:00:00"),
    (
      PgInterval {
        month: 1,
        day: 2,
        micro: 3_723_000_000,
      },
      "1 mon 2 days 01:02:03",
    ),
    (
      PgInterval {
        month: -2,
        day: -1,
        micro: -1_500_000,
      },
      "-2 mons -1 day -00:00:01.5",
    ),
    (
      PgInterval {
        month: 1,
        day: 0,
        micro: 0,
      },
      "1 mon",
    ),
    (
      PgInterval {
        month: 0,
        day: 1,
        micro: 0,
      },
      "1 day",
    ),
    (
      PgInterval {
        month: 0,
        day: 0,
        micro: -3_600_000_000,
      },
      "-01:00:00",
    ),
  ];
  for (interval, expected) in case_li {
    assert_eq!(interval.to_string(), expected);
  }
}

#[test]
fn interval_display_splits_years_and_marks_later_positive_components() {
  let case_li = [
    (
      PgInterval {
        month: 12,
        day: 0,
        micro: 0,
      },
      "1 year",
    ),
    (
      PgInterval {
        month: 14,
        day: 0,
        micro: 0,
      },
      "1 year 2 mons",
    ),
    (
      PgInterval {
        month: -12,
        day: 1,
        micro: 3_600_000_000,
      },
      "-1 year +1 day +01:00:00",
    ),
  ];
  for (interval, expected) in case_li {
    assert_eq!(interval.to_string(), expected);
  }
}
