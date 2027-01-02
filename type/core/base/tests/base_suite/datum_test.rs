use core::cmp::Ordering;

use anydb_base::{
  BitRef, Datum, Hash16, JsonbDoc, MICRO_PER_DAY, OwnedDatum, SqlArray, SqlDecimal, SqlInterval,
  TsQueryRef, TsVectorRef, encode_bit_wire, inet_cmp, write_date, write_time, write_time_tz,
  write_timestamp,
};
use anydb_spi_type::{
  ArrayRef as SpiArrayRef, CompactI128, CompactU128, Datum as SpiDatum,
  DecimalRef as SpiDecimalRef, InetAddr as SpiInetAddr, JsonbRef as SpiJsonbRef,
  SqlInterval as SpiInterval, SqlType, UuidBytes,
};
use ipnet::IpNet;
use jiff::Timestamp;
use uuid::Uuid;

/// The mapping generated for the base-layer datum is also a `const fn`.
const COMPILE_TIME_BASE_TYPE_LI: [Option<SqlType>; 3] = [
  Datum::Null.sql_type(),
  Datum::TimeTz(0, 28_800).sql_type(),
  Datum::Oid(26).sql_type(),
];

#[test]
fn datum_exposes_its_sql_type() {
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
    Datum::Uint128(u128::MAX.into()).into_owned().as_datum(),
    Datum::Uint128(u128::MAX.into())
  );
}

#[test]
fn inet_order_matches_postgres_network_comparison() {
  let net = |text: &str| -> IpNet { text.parse().unwrap() };
  assert_eq!(
    inet_cmp(&net("10.0.0.1/8"), &net("10.0.0.0/32")),
    Ordering::Less
  );
  assert_eq!(
    inet_cmp(&net("10.0.0.2/24"), &net("10.0.0.1/24")),
    Ordering::Greater
  );
  assert_eq!(
    inet_cmp(&net("10.0.0.0/8"), &net("10.0.0.0/16")),
    Ordering::Less
  );
  assert_eq!(
    inet_cmp(&net("10.0.0.0/22"), &net("10.0.0.128/25")),
    Ordering::Less
  );
  assert_eq!(
    inet_cmp(&net("255.255.255.255/32"), &net("::/0")),
    Ordering::Less
  );
  assert_eq!(
    inet_cmp(&net("fd00::1/16"), &net("fd00::/16")),
    Ordering::Greater
  );
  assert_eq!(
    inet_cmp(&net("192.168.1.0/24"), &net("192.168.1.0/24")),
    Ordering::Equal
  );
}

fn assert_copy<T: Copy>() {}

#[test]
fn new_datum_variant_stays_copy() {
  assert_copy::<Datum<'static>>();
  let interval = SqlInterval {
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
    Datum::Interval(SqlInterval::default()).sql_type(),
    Some(SqlType::Interval)
  );
  assert_eq!(Datum::Vector(&[1.0]).sql_type(), Some(SqlType::Vector));
  assert_eq!(Datum::Oid(26).sql_type(), Some(SqlType::Oid));
  let empty = JsonbDoc::from_json_str("{}").unwrap();
  assert_eq!(
    Datum::Jsonb(empty.as_ref()).sql_type(),
    Some(SqlType::Jsonb)
  );

  assert_eq!(
    SqlType::from_type_id(SqlType::Vector.type_id()),
    Some(SqlType::Vector)
  );
  assert_eq!(SqlType::Vector.name(), "vector");
}

#[test]
fn new_datum_variant_round_trips_through_owned() {
  let interval = SqlInterval {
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
  let doc = JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap();
  let view = doc.as_ref();
  assert_eq!(
    Datum::Jsonb(view).into_owned().as_datum(),
    Datum::Jsonb(view)
  );
}

#[test]
fn date_formatting_matches_proleptic_gregorian() {
  let case_li = [
    (0, "1970-01-01"),
    (10_957, "2000-01-01"),
    (19_723, "2024-01-01"),
    (-719_162, "0001-01-01"),
    // Year zero has no representation, so PostgreSQL renders it as 1 BC.
    (-719_163, "0001-12-31 BC"),
    (i32::MAX, "infinity"),
    (i32::MIN, "-infinity"),
  ];
  for (epoch_day, expected) in case_li {
    let mut text = String::new();
    assert_eq!(
      write_date(&mut text, epoch_day).map(|()| text.as_str()),
      Ok(expected)
    );
  }
  assert!(write_date(&mut String::new(), i32::MIN + 1).is_err());
  assert!(write_date(&mut String::new(), i32::MIN + 10_957).is_err());
}

#[test]
fn timestamp_formatting_trims_fraction_and_handles_epoch() {
  let case_li = [
    (0, "1970-01-01 00:00:00"),
    (1_000_000, "1970-01-01 00:00:01"),
    (1_500_000, "1970-01-01 00:00:01.5"),
    (1, "1970-01-01 00:00:00.000001"),
    (1_514_808_000_000_000, "2018-01-01 12:00:00"),
    (-1_500_000, "1969-12-31 23:59:58.5"),
  ];
  for (micro, expected) in case_li {
    let mut text = String::new();
    assert_eq!(
      write_timestamp(&mut text, micro).map(|()| text.as_str()),
      Ok(expected)
    );
  }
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
    (-MICRO_PER_DAY, "-24:00:00"),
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
    (SqlInterval::default(), "00:00:00"),
    (
      SqlInterval {
        month: 1,
        day: 2,
        micro: 3_723_000_000,
      },
      "1 mon 2 days 01:02:03",
    ),
    (
      SqlInterval {
        month: -2,
        day: -1,
        micro: -1_500_000,
      },
      "-2 mons -1 day -00:00:01.5",
    ),
    (
      SqlInterval {
        month: 1,
        day: 0,
        micro: 0,
      },
      "1 mon",
    ),
    (
      SqlInterval {
        month: 0,
        day: 1,
        micro: 0,
      },
      "1 day",
    ),
    (
      SqlInterval {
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
fn interval_display_splits_year_and_marks_later_positive_component() {
  let case_li = [
    (
      SqlInterval {
        month: 12,
        day: 0,
        micro: 0,
      },
      "1 year",
    ),
    (
      SqlInterval {
        month: 14,
        day: 0,
        micro: 0,
      },
      "1 year 2 mons",
    ),
    (
      SqlInterval {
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

#[test]
fn compile_time_type_table_matches_expectations() {
  assert_eq!(
    COMPILE_TIME_BASE_TYPE_LI,
    [None, Some(SqlType::TimeTz), Some(SqlType::Oid)]
  );
}

#[test]
fn every_datum_variant_maps_to_its_sql_type_across_layers() {
  let net: IpNet = "10.0.0.1/24".parse().expect("inet");
  let stamp = Timestamp::from_microsecond(1_000_000).expect("timestamp");
  let uuid = Uuid::from_u128(42);
  let doc = JsonbDoc::from_json_str("{}").expect("jsonb doc");
  let decimal = SqlDecimal::small(15, 1);
  let array = SqlArray::from_i32_slice(&[1, 2]).expect("array");
  let vector = [1.0_f32, 2.5];
  let hash32 = [0x11_u8; 32];
  let bit_wire = encode_bit_wire(3, &[0b1010_0000]).expect("bit wire");
  let bit = BitRef::from_wire(&bit_wire).expect("bit view");
  let tsvector_wire = [1_u8, 3, b'f', b'o', b'o', 0, b'A'];
  let tsquery_wire = [0x01_u8, 3, b'f', b'o', b'o'];
  let tsvector = TsVectorRef::from_wire(&tsvector_wire).expect("tsvector view");
  let tsquery = TsQueryRef::from_wire(&tsquery_wire).expect("tsquery view");
  let base_interval = SqlInterval {
    month: 1,
    day: 2,
    micro: 3,
  };
  let spi_interval = SpiInterval {
    month: 1,
    day: 2,
    micro: 3,
  };
  let spi_inet = SpiInetAddr::v4([10, 0, 0, 1], 24).expect("valid v4");

  let case_li: [(Datum<'_>, SpiDatum<'_>, Option<SqlType>); 35] = [
    (Datum::Null, SpiDatum::Null, None),
    (Datum::Bool(true), SpiDatum::Bool(true), Some(SqlType::Bool)),
    (Datum::Int1(-1), SpiDatum::Int1(-1), Some(SqlType::Int1)),
    (Datum::Uint1(1), SpiDatum::Uint1(1), Some(SqlType::Uint1)),
    (Datum::Int2(-2), SpiDatum::Int2(-2), Some(SqlType::Int2)),
    (Datum::Uint2(2), SpiDatum::Uint2(2), Some(SqlType::Uint2)),
    (Datum::Int4(-4), SpiDatum::Int4(-4), Some(SqlType::Int4)),
    (Datum::Uint4(4), SpiDatum::Uint4(4), Some(SqlType::Uint4)),
    (Datum::Int8(-8), SpiDatum::Int8(-8), Some(SqlType::Int8)),
    (Datum::Uint8(8), SpiDatum::Uint8(8), Some(SqlType::Uint8)),
    (
      Datum::Int128((-16_i128).into()),
      SpiDatum::Int128(CompactI128::from_i128(-16)),
      Some(SqlType::Int128),
    ),
    (
      Datum::Uint128(16_u128.into()),
      SpiDatum::Uint128(CompactU128::from_u128(16)),
      Some(SqlType::Uint128),
    ),
    (
      Datum::Float4(1.5),
      SpiDatum::Float4(1.5),
      Some(SqlType::Float4),
    ),
    (
      Datum::Float8(2.5),
      SpiDatum::Float8(2.5),
      Some(SqlType::Float8),
    ),
    (Datum::Text("hi"), SpiDatum::Text("hi"), Some(SqlType::Text)),
    (
      Datum::Bytea(b"hi"),
      SpiDatum::Bytea(b"hi"),
      Some(SqlType::Bytea),
    ),
    (
      Datum::Uuid(uuid),
      SpiDatum::Uuid(UuidBytes::new([1; 16])),
      Some(SqlType::Uuid),
    ),
    (
      Datum::Hash16(Hash16::new([2; 16])),
      SpiDatum::Hash16(Hash16::new([2; 16])),
      Some(SqlType::Hash16),
    ),
    (
      Datum::Hash32(&hash32),
      SpiDatum::Hash32(&hash32),
      Some(SqlType::Hash32),
    ),
    (
      Datum::Timestamp(stamp),
      SpiDatum::Timestamp(1_000_000),
      Some(SqlType::Timestamp),
    ),
    (
      Datum::Date(19_723),
      SpiDatum::Date(19_723),
      Some(SqlType::Date),
    ),
    (
      Datum::Time(3_600_000_000),
      SpiDatum::Time(3_600_000_000),
      Some(SqlType::Time),
    ),
    (
      Datum::TimeTz(3_600_000_000, 28_800),
      SpiDatum::TimeTz(3_600_000_000, 28_800),
      Some(SqlType::TimeTz),
    ),
    (
      Datum::Interval(base_interval),
      SpiDatum::Interval(spi_interval),
      Some(SqlType::Interval),
    ),
    (
      Datum::Vector(&vector),
      SpiDatum::Vector(&vector),
      Some(SqlType::Vector),
    ),
    (Datum::Oid(26), SpiDatum::Oid(26), Some(SqlType::Oid)),
    (
      Datum::Jsonb(doc.as_ref()),
      SpiDatum::Jsonb(SpiJsonbRef::new(b"{}")),
      Some(SqlType::Jsonb),
    ),
    (
      Datum::Inet(net),
      SpiDatum::Inet(spi_inet),
      Some(SqlType::Inet),
    ),
    (
      Datum::Numeric(&decimal),
      SpiDatum::Numeric(SpiDecimalRef::new(b"\x01")),
      Some(SqlType::Numeric),
    ),
    // Both layers report the `anyarray` family for a packed array payload.
    (
      Datum::Array(array.as_ref()),
      SpiDatum::Array(SpiArrayRef::new(b"\x02")),
      Some(SqlType::AnyArray),
    ),
    (
      Datum::MacAddr([0x02, 0, 0, 0, 0, 1]),
      SpiDatum::MacAddr([0x02, 0, 0, 0, 0, 1]),
      Some(SqlType::MacAddr),
    ),
    (
      Datum::MacAddr8([0x02, 0, 0, 0, 0, 1, 0, 2]),
      SpiDatum::MacAddr8([0x02, 0, 0, 0, 0, 1, 0, 2]),
      Some(SqlType::MacAddr8),
    ),
    // Both layers report `varbit` for the shared `bit` / `varbit` wire layout.
    (Datum::Bit(bit), SpiDatum::Bit(bit), Some(SqlType::VarBit)),
    (
      Datum::TsVector(tsvector),
      SpiDatum::TsVector(tsvector),
      Some(SqlType::TsVector),
    ),
    (
      Datum::TsQuery(tsquery),
      SpiDatum::TsQuery(tsquery),
      Some(SqlType::TsQuery),
    ),
  ];

  for (base_datum, spi_datum, expect) in case_li {
    assert_eq!(base_datum.sql_type(), expect, "{base_datum:?}");
    assert_eq!(spi_datum.sql_type(), expect, "{spi_datum:?}");
    assert_eq!(base_datum.sql_type(), spi_datum.sql_type());

    let base_owned = base_datum.into_owned();
    assert_eq!(base_owned.as_datum(), base_datum);
    assert_eq!(base_owned.sql_type(), expect, "{base_datum:?}");

    let spi_owned = spi_datum.to_owned();
    assert_eq!(spi_owned.as_datum(), spi_datum);
    assert_eq!(spi_owned.sql_type(), expect, "{spi_datum:?}");
  }

  // The non-identical rules stay identical across layers.
  assert_eq!(Datum::Null.sql_type(), None);
  assert_eq!(SpiDatum::Null.sql_type(), None);
  assert_eq!(
    Datum::Array(array.as_ref()).sql_type(),
    Some(SqlType::AnyArray)
  );
  assert_eq!(Datum::Bit(bit).sql_type(), Some(SqlType::VarBit));
  assert_eq!(
    Datum::TimeTz(1_500, 28_800).sql_type(),
    Some(SqlType::TimeTz)
  );
}
