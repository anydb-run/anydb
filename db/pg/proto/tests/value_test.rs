//! Datum text and binary codecs, including extension integers and arrays.

use anydb_base::JsonbRef;
mod common;

use std::net::{IpAddr, Ipv4Addr};

use anydb_base::{Datum, JsonbDoc, MICRO_PER_DAY, OwnedDatum, SqlDecimal, SqlInterval, SqlType};
use anydb_pg_err::OidMap;
use anydb_pg_proto::{
  DecodeBuf, FormatCode, MAX_ARRAY_LEN, PG_EPOCH_UNIX_DAY, PG_EPOCH_UNIX_MICRO, ProtoError,
  array_oid, decode_array_binary, decode_array_text, decode_pg_array_binary, element_oid,
  encode_array_binary, encode_array_text, encode_datum_binary, encode_datum_text,
  encode_datum_typed, type_len, write_pg_array_binary,
};
use ipnet::IpNet;
use jiff::Timestamp;
use uuid::Uuid;

fn text_round_trip(datum: Datum<'_>, sql_type: SqlType) {
  let mut out = Vec::new();
  encode_datum_text(datum, &mut out).unwrap();
  let mut buf = DecodeBuf::new();
  let decoded = buf.decode_text(sql_type, &out).unwrap();
  assert_eq!(decoded, datum);
}

fn binary_round_trip(datum: Datum<'_>, sql_type: SqlType) {
  let mut out = Vec::new();
  encode_datum_binary(datum, &mut out).unwrap();
  let mut buf = DecodeBuf::new();
  let decoded = buf.decode_binary(sql_type, &out).unwrap();
  assert_eq!(decoded, datum);
}

fn numeric(text: &str) -> SqlDecimal {
  text.parse().unwrap()
}

#[test]
fn integer_round_trip() {
  let value_li = [
    (Datum::Int1(i8::MIN), SqlType::Int1),
    (Datum::Int1(i8::MAX), SqlType::Int1),
    (Datum::Uint1(u8::MAX), SqlType::Uint1),
    (Datum::Int2(i16::MIN), SqlType::Int2),
    (Datum::Uint2(u16::MAX), SqlType::Uint2),
    (Datum::Int4(i32::MIN), SqlType::Int4),
    (Datum::Uint4(u32::MAX), SqlType::Uint4),
    (Datum::Int8(i64::MIN), SqlType::Int8),
    (Datum::Uint8(u64::MAX), SqlType::Uint8),
    (Datum::Int128(i128::MIN), SqlType::Int128),
    (Datum::Uint128(u128::MAX), SqlType::Uint128),
  ];
  for (datum, sql_type) in value_li {
    text_round_trip(datum, sql_type);
    binary_round_trip(datum, sql_type);
  }
}

#[test]
fn integer_text_is_exact() {
  let case_li = [
    (Datum::Int1(-128), "-128"),
    (Datum::Uint1(255), "255"),
    (Datum::Int8(i64::MIN), "-9223372036854775808"),
    (Datum::Uint8(u64::MAX), "18446744073709551615"),
    (
      Datum::Int128(i128::MIN),
      "-170141183460469231731687303715884105728",
    ),
    (
      Datum::Uint128(u128::MAX),
      "340282366920938463463374607431768211455",
    ),
  ];
  for (datum, expected) in case_li {
    let mut out = Vec::new();
    encode_datum_text(datum, &mut out).unwrap();
    assert_eq!(out, expected.as_bytes());
  }
}

#[test]
fn scalar_round_trip() {
  text_round_trip(Datum::Bool(true), SqlType::Bool);
  binary_round_trip(Datum::Bool(false), SqlType::Bool);
  text_round_trip(Datum::Float4(1.5), SqlType::Float4);
  binary_round_trip(Datum::Float8(-2.25), SqlType::Float8);
  text_round_trip(Datum::Text("héllo"), SqlType::Text);
  binary_round_trip(Datum::Bytea(&[0, 1, 0xff, 7]), SqlType::Bytea);
  let uuid = Uuid::from_bytes([
    0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0,
  ]);
  text_round_trip(Datum::Uuid(uuid), SqlType::Uuid);
  binary_round_trip(Datum::Uuid(uuid), SqlType::Uuid);
  let net = IpNet::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 0)), 24).unwrap();
  text_round_trip(Datum::Inet(net), SqlType::Inet);
  binary_round_trip(Datum::Inet(net), SqlType::Inet);

  // A full-length netmask is omitted in PostgreSQL text output.
  let host = IpNet::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 32).unwrap();
  let mut out = Vec::new();
  encode_datum_text(Datum::Inet(host), &mut out).unwrap();
  assert_eq!(out, b"127.0.0.1");
  text_round_trip(Datum::Inet(host), SqlType::Inet);

  // cidr keeps the prefix in text and sets the binary `is_cidr` flag.
  let mut out = Vec::new();
  anydb_pg_proto::encode_datum_typed(SqlType::Cidr, Datum::Inet(host), FormatCode::Text, &mut out)
    .unwrap();
  assert_eq!(out, b"127.0.0.1/32");

  // cidr text is the network address, so host bits are cleared.
  let with_host = IpNet::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 5)), 24).unwrap();
  out.clear();
  anydb_pg_proto::encode_datum_typed(
    SqlType::Cidr,
    Datum::Inet(with_host),
    FormatCode::Text,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, b"192.168.1.0/24");

  out.clear();
  anydb_pg_proto::encode_datum_typed(
    SqlType::Cidr,
    Datum::Inet(host),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  assert_eq!(out[2], 1);

  // Arrays use the typed element codec as well.
  let value_li = [Datum::Inet(host)];
  let mut out = Vec::new();
  encode_array_text(SqlType::Cidr, &value_li, &mut out).unwrap();
  assert_eq!(out, b"{127.0.0.1/32}");
  out.clear();
  encode_array_binary(SqlType::Cidr, &value_li, &mut out).unwrap();
  assert_eq!(
    decode_array_binary(SqlType::Cidr, &out).unwrap(),
    vec![OwnedDatum::Inet(host)]
  );
}

#[test]
fn mismatched_array_element_type_is_rejected() {
  let value_li = [Datum::Int8(1)];
  let mut out = Vec::new();
  assert!(encode_array_text(SqlType::Int4, &value_li, &mut out).is_err());
  assert!(encode_array_binary(SqlType::Int4, &value_li, &mut out).is_err());
}

#[test]
fn timestamp_infinity_is_reported_as_unsupported() {
  let mut buf = DecodeBuf::new();
  assert!(matches!(
    buf.decode_text(SqlType::Timestamp, b"infinity"),
    Err(ProtoError::Unsupported(..))
  ));
  let raw = i64::MAX.to_be_bytes();
  assert!(matches!(
    buf.decode_binary(SqlType::Timestamp, &raw),
    Err(ProtoError::Unsupported(..))
  ));
}

#[test]
fn multidimensional_array_is_reported_as_unsupported() {
  let mut raw = Vec::new();
  raw.extend_from_slice(&2_i32.to_be_bytes());
  raw.extend_from_slice(&0_i32.to_be_bytes());
  raw.extend_from_slice(&OidMap::oid(SqlType::Int4).get().to_be_bytes());
  assert!(matches!(
    decode_array_binary(SqlType::Int4, &raw),
    Err(ProtoError::Unsupported(..))
  ));
}

#[test]
fn float_text_matches_postgres() {
  let mut out = Vec::new();
  encode_datum_text(Datum::Float8(1.5), &mut out).unwrap();
  assert_eq!(out, b"1.5");
  out.clear();
  encode_datum_text(Datum::Float4(f32::NAN), &mut out).unwrap();
  assert_eq!(out, b"NaN");
  out.clear();
  encode_datum_text(Datum::Float8(f64::INFINITY), &mut out).unwrap();
  assert_eq!(out, b"Infinity");
  out.clear();
  encode_datum_text(Datum::Float8(f64::NEG_INFINITY), &mut out).unwrap();
  assert_eq!(out, b"-Infinity");

  let mut buf = DecodeBuf::new();
  let decoded = buf.decode_text(SqlType::Float8, b"NaN").unwrap();
  assert!(matches!(decoded, Datum::Float8(value) if value.is_nan()));
}

#[test]
fn timestamp_round_trip() {
  let micro = 1_700_000_000_123_456;
  let timestamp = Timestamp::from_microsecond(micro).unwrap();
  let mut out = Vec::new();
  encode_datum_text(Datum::Timestamp(timestamp), &mut out).unwrap();
  assert_eq!(out, b"2023-11-14 22:13:20.123456");
  text_round_trip(Datum::Timestamp(timestamp), SqlType::Timestamp);
  binary_round_trip(Datum::Timestamp(timestamp), SqlType::Timestamp);

  let mut out = Vec::new();
  encode_datum_binary(Datum::Timestamp(timestamp), &mut out).unwrap();
  let expected = (micro - PG_EPOCH_UNIX_MICRO).to_be_bytes();
  assert_eq!(out, expected);
}

#[test]
fn numeric_binary_rejects_lost_digit() {
  // 0.12345 with dscale 2: the `345000` tail would be dropped.
  let raw = [
    0x00, 0x02, // digit_len
    0xFF, 0xFF, // weight -1
    0x00, 0x00, // positive sign
    0x00, 0x02, // dscale 2
    0x04, 0xD2, // digit 1234
    0x13, 0x88, // digit 5000
  ];
  let mut buf = DecodeBuf::new();
  assert!(matches!(
    buf.decode_binary(SqlType::Numeric, &raw),
    Err(ProtoError::BadValue("numeric"))
  ));

  // The same value already has zeros past the display scale, so truncation is
  // lossless and must still decode.
  let zero_li = [
    0x00, 0x01, // digit_len
    0xFF, 0xFF, // weight -1
    0x00, 0x00, // positive sign
    0x00, 0x02, // dscale 2
    0x04, 0xB0, // digit 1200
  ];
  let decoded = buf.decode_binary(SqlType::Numeric, &zero_li).unwrap();
  assert_eq!(decoded, Datum::Numeric(&numeric("0.12")));
}

#[test]
fn numeric_round_trip() {
  let case_li = [
    "0",
    "0.0000",
    "123.4500",
    "-0.0001",
    "0.00000001",
    "0.0000000000001",
    "0.000000000000000000001",
    "1000",
    "-99999999999999999999.123456789",
    "NaN",
    "Infinity",
    "-Infinity",
  ];
  for text in case_li {
    let value = numeric(text);
    let mut out = Vec::new();
    encode_datum_text(Datum::Numeric(&value), &mut out).unwrap();
    let mut buf = DecodeBuf::new();
    let decoded = buf.decode_text(SqlType::Numeric, &out).unwrap();
    assert_eq!(decoded, Datum::Numeric(&value));

    let mut out = Vec::new();
    encode_datum_binary(Datum::Numeric(&value), &mut out).unwrap();
    let decoded = buf.decode_binary(SqlType::Numeric, &out).unwrap();
    assert_eq!(decoded, Datum::Numeric(&value));
  }

  let mut out = Vec::new();
  encode_datum_text(Datum::Numeric(&numeric("123.4500")), &mut out).unwrap();
  assert_eq!(out, b"123.4500");
  out.clear();
  encode_datum_text(Datum::Numeric(&numeric("1e3")), &mut out).unwrap();
  assert_eq!(out, b"1000");
}

#[test]
fn bytea_text_form() {
  let mut buf = DecodeBuf::new();
  assert_eq!(
    buf.decode_text(SqlType::Bytea, b"\\x00ff").unwrap(),
    Datum::Bytea(&[0, 0xff])
  );
  assert_eq!(
    buf.decode_text(SqlType::Bytea, b"a\\\\b").unwrap(),
    Datum::Bytea(b"a\\b")
  );
  assert_eq!(
    buf.decode_text(SqlType::Bytea, b"\\001").unwrap(),
    Datum::Bytea(&[1])
  );
}

#[test]
fn array_oid_is_distinct() {
  assert_eq!(
    array_oid(SqlType::Int1),
    Some(OidMap::oid(SqlType::Int1Array))
  );
  assert_eq!(
    element_oid(OidMap::oid(SqlType::Int1Array)),
    Some(SqlType::Int1)
  );
  assert_eq!(
    array_oid(SqlType::Uint128),
    Some(OidMap::oid(SqlType::Uint128Array))
  );
  assert_ne!(
    OidMap::oid(SqlType::Int1Array),
    OidMap::oid(SqlType::Uint1Array)
  );
  assert_ne!(OidMap::oid(SqlType::Int1Array).get(), OidMap::EXT_BASE);
  assert_eq!(type_len(SqlType::Int128), 16);
  assert_eq!(type_len(SqlType::Date), 4);
  assert_eq!(type_len(SqlType::Interval), 16);
  assert_eq!(type_len(SqlType::Name), 64);
  assert_eq!(type_len(SqlType::Text), -1);
}

#[test]
fn concrete_array_types_expose_pg_array_oids() {
  use anydb_base::SqlArray;

  for (scalar, array) in [
    (SqlType::Bool, SqlType::BoolArray),
    (SqlType::Int4, SqlType::Int4Array),
    (SqlType::Int8, SqlType::Int8Array),
    (SqlType::Text, SqlType::TextArray),
    (SqlType::Numeric, SqlType::NumericArray),
    (SqlType::Uuid, SqlType::UuidArray),
  ] {
    assert_eq!(scalar.array_of(), array);
    assert_eq!(array.array_element(), Some(scalar));
    assert_eq!(
      OidMap::oid(array),
      OidMap::array_oid(scalar).expect("array OID")
    );
    assert!(array.is_array());
    assert!(!scalar.is_array());
  }

  let arr = SqlArray::from_owned_slice(
    SqlType::Int4,
    &[
      OwnedDatum::Int4(1),
      OwnedDatum::Int4(2),
      OwnedDatum::Int4(3),
    ],
  )
  .unwrap();
  let mut bin = Vec::new();
  encode_datum_typed(
    SqlType::Int4Array,
    Datum::Array(arr.as_ref()),
    FormatCode::Binary,
    &mut bin,
  )
  .unwrap();
  let mut buf = DecodeBuf::new();
  assert_eq!(
    buf.decode_binary(SqlType::Int4Array, &bin).unwrap(),
    Datum::Array(arr.as_ref())
  );
  assert_eq!(
    buf.decode_text(SqlType::Int4Array, b"{1,2,3}").unwrap(),
    Datum::Array(arr.as_ref())
  );
}

#[test]
fn array_text_round_trip() {
  let value_li = [Datum::Int1(-1), Datum::Null, Datum::Int1(127)];
  let mut out = Vec::new();
  encode_array_text(SqlType::Int1, &value_li, &mut out).unwrap();
  assert_eq!(out, b"{-1,NULL,127}");
  let decoded = decode_array_text(SqlType::Int1, &out).unwrap();
  assert_eq!(
    decoded,
    vec![
      OwnedDatum::Int1(-1),
      OwnedDatum::Null,
      OwnedDatum::Int1(127)
    ]
  );

  let text_li = [
    Datum::Text("a,b"),
    Datum::Text("NULL"),
    Datum::Text("a\"b"),
    Datum::Text(""),
    Datum::Null,
  ];
  let mut out = Vec::new();
  encode_array_text(SqlType::Text, &text_li, &mut out).unwrap();
  let decoded = decode_array_text(SqlType::Text, &out).unwrap();
  assert_eq!(
    decoded,
    vec![
      OwnedDatum::Text("a,b".into()),
      OwnedDatum::Text("NULL".into()),
      OwnedDatum::Text("a\"b".into()),
      OwnedDatum::Text("".into()),
      OwnedDatum::Null,
    ]
  );
}

#[test]
fn array_binary_round_trip() {
  let value_li = [
    Datum::Int128(i128::MIN),
    Datum::Null,
    Datum::Int128(i128::MAX),
  ];
  let mut out = Vec::new();
  encode_array_binary(SqlType::Int128, &value_li, &mut out).unwrap();
  let decoded = decode_array_binary(SqlType::Int128, &out).unwrap();
  assert_eq!(
    decoded,
    vec![
      OwnedDatum::Int128(i128::MIN),
      OwnedDatum::Null,
      OwnedDatum::Int128(i128::MAX),
    ]
  );

  let mut out = Vec::new();
  encode_array_binary(SqlType::Uint4, &[], &mut out).unwrap();
  assert!(
    decode_array_binary(SqlType::Uint4, &out)
      .unwrap()
      .is_empty()
  );

  // PostgreSQL also sends an empty array with zero dimensions.
  let mut raw = Vec::new();
  raw.extend_from_slice(&0_i32.to_be_bytes());
  raw.extend_from_slice(&0_i32.to_be_bytes());
  raw.extend_from_slice(&OidMap::oid(SqlType::Uint4).get().to_be_bytes());
  assert!(
    decode_array_binary(SqlType::Uint4, &raw)
      .unwrap()
      .is_empty()
  );
}

#[test]
fn decode_dispatch_matches_format() {
  let mut out = Vec::new();
  anydb_pg_proto::encode_datum(Datum::Int4(7), FormatCode::Text, &mut out).unwrap();
  assert_eq!(out, b"7");
  out.clear();
  anydb_pg_proto::encode_datum(Datum::Int4(7), FormatCode::Binary, &mut out).unwrap();
  assert_eq!(out, 7_i32.to_be_bytes());

  let mut buf = DecodeBuf::new();
  let decoded = buf.decode(SqlType::Int4, FormatCode::Binary, &out).unwrap();
  assert_eq!(decoded, Datum::Int4(7));
}

#[test]
fn date_codec_uses_unix_days_and_converts_to_pg_epoch() {
  let mut out = Vec::new();
  encode_datum_text(Datum::Date(0), &mut out).unwrap();
  assert_eq!(out, b"1970-01-01");
  out.clear();
  encode_datum_text(Datum::Date(PG_EPOCH_UNIX_DAY), &mut out).unwrap();
  assert_eq!(out, b"2000-01-01");
  out.clear();
  encode_datum_text(Datum::Date(-719_163), &mut out).unwrap();
  assert_eq!(out, b"0001-12-31 BC");

  out.clear();
  encode_datum_binary(Datum::Date(PG_EPOCH_UNIX_DAY), &mut out).unwrap();
  assert_eq!(out, 0_i32.to_be_bytes());
  out.clear();
  encode_datum_binary(Datum::Date(0), &mut out).unwrap();
  assert_eq!(out, (-PG_EPOCH_UNIX_DAY).to_be_bytes());

  out.clear();
  encode_datum_typed(
    SqlType::Date,
    Datum::Date(19_723),
    FormatCode::Text,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, b"2024-01-01");
  out.clear();
  encode_datum_typed(
    SqlType::Date,
    Datum::Date(PG_EPOCH_UNIX_DAY),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, 0_i32.to_be_bytes());

  out.clear();
  assert!(
    encode_datum_typed(
      SqlType::Date,
      Datum::Date(i32::MIN),
      FormatCode::Binary,
      &mut out
    )
    .is_err()
  );
  assert!(
    encode_datum_typed(
      SqlType::Timestamp,
      Datum::Date(0),
      FormatCode::Text,
      &mut out
    )
    .is_err()
  );
}

#[test]
fn time_codec_writes_micro_and_signed_text() {
  let mut out = Vec::new();
  encode_datum_text(Datum::Time(3_723_000_000), &mut out).unwrap();
  assert_eq!(out, b"01:02:03");
  out.clear();
  encode_datum_text(Datum::Time(-1_500_000), &mut out).unwrap();
  assert_eq!(out, b"-00:00:01.5");

  out.clear();
  encode_datum_binary(Datum::Time(1_234_567), &mut out).unwrap();
  assert_eq!(out, 1_234_567_i64.to_be_bytes());
  out.clear();
  encode_datum_typed(
    SqlType::Time,
    Datum::Time(3_723_000_000),
    FormatCode::Text,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, b"01:02:03");
  out.clear();
  encode_datum_typed(SqlType::Time, Datum::Time(-1), FormatCode::Binary, &mut out).unwrap();
  assert_eq!(out, (-1_i64).to_be_bytes());
}

#[test]
fn timetz_codec_negates_the_zone_on_the_wire() {
  let mut out = Vec::new();
  encode_datum_text(Datum::TimeTz(3_723_000_000, 3_630), &mut out).unwrap();
  assert_eq!(out, b"01:02:03+01:00:30");
  out.clear();
  encode_datum_text(Datum::TimeTz(0, 90), &mut out).unwrap();
  assert_eq!(out, b"00:00:00+00:01:30");
  out.clear();
  encode_datum_text(Datum::TimeTz(0, -45), &mut out).unwrap();
  assert_eq!(out, b"00:00:00-00:00:45");

  // PostgreSQL sends the zone as seconds west of UTC, so the sign flips.
  for (offset, zone) in [(28_800_i32, -28_800_i32), (-18_000, 18_000), (0, 0)] {
    out.clear();
    encode_datum_binary(Datum::TimeTz(5, offset), &mut out).unwrap();
    let mut expected = Vec::new();
    expected.extend_from_slice(&5_i64.to_be_bytes());
    expected.extend_from_slice(&zone.to_be_bytes());
    assert_eq!(out, expected);
  }

  out.clear();
  encode_datum_typed(
    SqlType::TimeTz,
    Datum::TimeTz(5, 28_800),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  let mut expected = Vec::new();
  expected.extend_from_slice(&5_i64.to_be_bytes());
  expected.extend_from_slice(&(-28_800_i32).to_be_bytes());
  assert_eq!(out, expected);
}

#[test]
fn interval_codec_writes_three_field_li_in_pg_order() {
  let interval = SqlInterval {
    month: 1,
    day: 2,
    micro: 3_723_000_000,
  };
  let mut out = Vec::new();
  encode_datum_text(Datum::Interval(interval), &mut out).unwrap();
  assert_eq!(out, b"1 mon 2 days 01:02:03");
  out.clear();
  encode_datum_text(Datum::Interval(SqlInterval::default()), &mut out).unwrap();
  assert_eq!(out, b"00:00:00");

  out.clear();
  encode_datum_binary(Datum::Interval(interval), &mut out).unwrap();
  let mut expected = Vec::new();
  expected.extend_from_slice(&interval.micro.to_be_bytes());
  expected.extend_from_slice(&interval.day.to_be_bytes());
  expected.extend_from_slice(&interval.month.to_be_bytes());
  assert_eq!(out, expected);

  out.clear();
  encode_datum_typed(
    SqlType::Interval,
    Datum::Interval(interval),
    FormatCode::Text,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, b"1 mon 2 days 01:02:03");
}

#[test]
fn vector_codec_matches_pgvector_text_and_binary() {
  let value = [1.5_f32, -2.5];
  let mut out = Vec::new();
  encode_datum_text(Datum::Vector(&value), &mut out).unwrap();
  assert_eq!(out, b"[1.5,-2.5]");
  out.clear();
  encode_datum_text(Datum::Vector(&[]), &mut out).unwrap();
  assert_eq!(out, b"[]");

  out.clear();
  encode_datum_binary(Datum::Vector(&value), &mut out).unwrap();
  let mut expected = Vec::new();
  expected.extend_from_slice(&2_u16.to_be_bytes());
  expected.extend_from_slice(&0_u16.to_be_bytes());
  expected.extend_from_slice(&value[0].to_bits().to_be_bytes());
  expected.extend_from_slice(&value[1].to_bits().to_be_bytes());
  assert_eq!(out, expected);

  out.clear();
  encode_datum_typed(
    SqlType::Vector,
    Datum::Vector(&value),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, expected);

  out.clear();
  assert!(
    encode_datum_typed(
      SqlType::Int4,
      Datum::Vector(&value),
      FormatCode::Text,
      &mut out
    )
    .is_err()
  );
  let too_long = vec![0.0_f32; usize::from(u16::MAX) + 1];
  out.clear();
  assert!(encode_datum_binary(Datum::Vector(&too_long), &mut out).is_err());
}

#[test]
fn jsonb_codec_prefixes_the_binary_version() {
  let doc = JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap();
  let mut out = Vec::new();
  encode_datum_text(Datum::Jsonb(doc.as_bytes()), &mut out).unwrap();
  assert_eq!(out, br#"{"a":1}"#);

  out.clear();
  encode_datum_binary(Datum::Jsonb(doc.as_bytes()), &mut out).unwrap();
  let mut expected = Vec::with_capacity(doc.as_bytes().len() + 1);
  expected.push(1);
  expected.extend_from_slice(br#"{"a":1}"#);
  assert_eq!(out, expected);

  out.clear();
  encode_datum_typed(
    SqlType::Jsonb,
    Datum::Jsonb(doc.as_bytes()),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, expected);
}

#[test]
fn oid_codec_writes_an_unsigned_word() {
  let mut out = Vec::new();
  encode_datum_text(Datum::Oid(26), &mut out).unwrap();
  assert_eq!(out, b"26");
  out.clear();
  encode_datum_text(Datum::Oid(u32::MAX), &mut out).unwrap();
  assert_eq!(out, b"4294967295");

  out.clear();
  encode_datum_binary(Datum::Oid(26), &mut out).unwrap();
  assert_eq!(out, 26_u32.to_be_bytes());
  out.clear();
  encode_datum_typed(SqlType::Oid, Datum::Oid(26), FormatCode::Binary, &mut out).unwrap();
  assert_eq!(out, 26_u32.to_be_bytes());
  // A raw `u32` datum is still accepted for an `oid` column.
  out.clear();
  encode_datum_typed(SqlType::Oid, Datum::Uint4(7), FormatCode::Text, &mut out).unwrap();
  assert_eq!(out, b"7");
}

#[test]
fn new_type_width_is_reported() {
  assert_eq!(type_len(SqlType::TimeTz), 12);
  assert_eq!(type_len(SqlType::Oid), 4);
  assert_eq!(type_len(SqlType::Vector), -1);
  assert_eq!(type_len(SqlType::Jsonb), -1);
}

#[test]
fn timestamptz_text_carries_the_utc_offset() {
  let micro = 1_700_000_000_123_456;
  let timestamp = Timestamp::from_microsecond(micro).unwrap();
  let mut out = Vec::new();
  encode_datum_typed(
    SqlType::TimestampTz,
    Datum::Timestamp(timestamp),
    FormatCode::Text,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, b"2023-11-14 22:13:20.123456+00");

  let mut buf = DecodeBuf::new();
  assert_eq!(
    buf.decode_text(SqlType::TimestampTz, &out).unwrap(),
    Datum::Timestamp(timestamp)
  );
  binary_round_trip(Datum::Timestamp(timestamp), SqlType::TimestampTz);

  // A non-zero offset is normalized to UTC.
  let raw = b"2023-11-14 22:13:20.123456+05:30";
  let decoded = buf.decode_text(SqlType::TimestampTz, raw).unwrap();
  let expected = Timestamp::from_microsecond(micro - 5 * 3_600_000_000 - 30 * 60_000_000).unwrap();
  assert_eq!(decoded, Datum::Timestamp(expected));
}

#[test]
fn temporal_and_extension_text_decode() {
  let mut buf = DecodeBuf::new();
  assert_eq!(
    buf.decode_text(SqlType::Date, b"1970-01-01").unwrap(),
    Datum::Date(0)
  );
  assert_eq!(
    buf.decode_text(SqlType::Date, b"2000-01-01").unwrap(),
    Datum::Date(PG_EPOCH_UNIX_DAY)
  );
  assert_eq!(
    buf.decode_text(SqlType::Date, b"0001-12-31 BC").unwrap(),
    Datum::Date(-719_163)
  );
  assert_eq!(
    buf.decode_text(SqlType::Time, b"01:02:03").unwrap(),
    Datum::Time(3_723_000_000)
  );
  // `time` is restricted to the PostgreSQL range `00:00:00..=24:00:00`.
  assert!(buf.decode_text(SqlType::Time, b"-00:00:01.5").is_err());
  assert_eq!(
    buf.decode_text(SqlType::Time, b"24:00:00").unwrap(),
    Datum::Time(MICRO_PER_DAY)
  );
  assert_eq!(
    buf
      .decode_text(SqlType::TimeTz, b"01:02:03+01:00:30")
      .unwrap(),
    Datum::TimeTz(3_723_000_000, 3_630)
  );
  let interval = SqlInterval {
    month: 1,
    day: 2,
    micro: 3_723_000_000,
  };
  assert_eq!(
    buf
      .decode_text(SqlType::Interval, b"1 mon 2 days 01:02:03")
      .unwrap(),
    Datum::Interval(interval)
  );
  let vector = [1.5_f32, -2.5];
  assert_eq!(
    buf.decode_text(SqlType::Vector, b"[1.5,-2.5]").unwrap(),
    Datum::Vector(&vector)
  );
  {
    let decoded = buf.decode_text(SqlType::Jsonb, br#"{"a":1}"#).unwrap();
    let Datum::Jsonb(raw) = decoded else {
      panic!("jsonb decoded to a non-jsonb datum");
    };
    let expected = JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap();
    assert_eq!(JsonbRef::from_bytes(raw).unwrap(), expected.as_ref());
  }
  assert_eq!(
    buf.decode_text(SqlType::PgLsn, b"1A2B3C4D/1").unwrap(),
    Datum::Uint8(0x1A2B_3C4D_0000_0001)
  );
  assert_eq!(
    buf.decode_text(SqlType::VarBit, b"10101").unwrap(),
    Datum::Text("10101")
  );
}

#[test]
fn temporal_and_extension_binary_decode() {
  let mut buf = DecodeBuf::new();
  binary_round_trip(Datum::Date(19_723), SqlType::Date);
  binary_round_trip(Datum::Time(1_234_567), SqlType::Time);
  binary_round_trip(Datum::TimeTz(5, 28_800), SqlType::TimeTz);
  binary_round_trip(
    Datum::Interval(SqlInterval {
      month: 1,
      day: 2,
      micro: 3,
    }),
    SqlType::Interval,
  );
  let vector = [1.5_f32, -2.5];
  binary_round_trip(Datum::Vector(&vector), SqlType::Vector);
  let empty = JsonbDoc::from_json_str("{}").unwrap();
  binary_round_trip(Datum::Jsonb(empty.as_bytes()), SqlType::Jsonb);

  assert_eq!(
    buf
      .decode_binary(SqlType::PgLsn, &0x1A2B_3C4D_0000_0001_u64.to_be_bytes())
      .unwrap(),
    Datum::Uint8(0x1A2B_3C4D_0000_0001)
  );

  // `varbit` binary is a bit count followed by MSB-first packed bits.
  let mut raw = Vec::new();
  raw.extend_from_slice(&5_i32.to_be_bytes());
  raw.push(0b1010_1000);
  assert_eq!(
    buf.decode_binary(SqlType::VarBit, &raw).unwrap(),
    Datum::Text("10101")
  );

  // `jsonb` binary starts with its version byte.
  let mut raw = vec![1];
  raw.extend_from_slice(b"{}");
  let decoded = buf.decode_binary(SqlType::Jsonb, &raw).unwrap();
  let Datum::Jsonb(body) = decoded else {
    panic!("jsonb decoded to a non-jsonb datum");
  };
  let expected = JsonbDoc::from_json_str("{}").unwrap();
  assert_eq!(JsonbRef::from_bytes(body).unwrap(), expected.as_ref());
}

#[test]
fn array_decoding_covers_temporal_elements() {
  let value_li = [Datum::Date(0), Datum::Date(PG_EPOCH_UNIX_DAY)];
  let mut out = Vec::new();
  encode_array_binary(SqlType::Date, &value_li, &mut out).unwrap();
  assert_eq!(
    decode_array_binary(SqlType::Date, &out).unwrap(),
    vec![OwnedDatum::Date(0), OwnedDatum::Date(PG_EPOCH_UNIX_DAY)]
  );

  let value_li = [Datum::Time(1_000_000), Datum::Null];
  let mut out = Vec::new();
  encode_array_text(SqlType::Time, &value_li, &mut out).unwrap();
  assert_eq!(
    decode_array_text(SqlType::Time, &out).unwrap(),
    vec![OwnedDatum::Time(1_000_000), OwnedDatum::Null]
  );
}

#[test]
fn packed_array_jsonb_and_small_numeric_round_trip() {
  use anydb_base::{SqlArray, SqlArrayRef};
  use anydb_pg_proto::{
    decode_jsonb_binary, decode_jsonb_text, decode_pg_array_binary, decode_pg_array_text,
  };

  let small = numeric("12345.67890");
  assert!(small.is_small());
  let mut out = Vec::new();
  encode_datum_binary(Datum::Numeric(&small), &mut out).unwrap();
  let mut buf = DecodeBuf::new();
  let decoded = buf.decode_binary(SqlType::Numeric, &out).unwrap();
  assert_eq!(decoded, Datum::Numeric(&small));

  let jb = decode_jsonb_text(br#"{"b": 2, "a": [1, "x"]}"#).unwrap();
  let mut wire_bin = Vec::new();
  encode_datum_binary(Datum::Jsonb(jb.as_bytes()), &mut wire_bin).unwrap();
  let jb2 = decode_jsonb_binary(&wire_bin).unwrap();
  assert_eq!(jb, jb2);

  let arr = SqlArray::from_owned_slice(
    SqlType::Int4,
    &[
      OwnedDatum::Int4(10),
      OwnedDatum::Null,
      OwnedDatum::Int4(-42),
    ],
  )
  .unwrap();
  let mut arr_bin = Vec::new();
  encode_datum_binary(Datum::Array(arr.as_ref()), &mut arr_bin).unwrap();
  let arr_dec = decode_pg_array_binary(&arr_bin).unwrap();
  assert_eq!(arr, arr_dec);
  let buf_dec = buf.decode_binary(SqlType::AnyArray, &arr_bin).unwrap();
  assert_eq!(buf_dec, Datum::Array(arr.as_ref()));

  let t_arr = SqlArray::from_owned_slice(
    SqlType::Text,
    &[
      OwnedDatum::Text("hello, world".into()),
      OwnedDatum::Text("NULL".into()),
      OwnedDatum::Null,
    ],
  )
  .unwrap();
  let mut t_txt = Vec::new();
  encode_datum_text(Datum::Array(t_arr.as_ref()), &mut t_txt).unwrap();
  let t_dec = decode_pg_array_text(SqlType::Text, &t_txt).unwrap();
  assert_eq!(t_arr, t_dec);
  assert_eq!(SqlArrayRef::from_bytes(t_dec.as_bytes()).unwrap().len(), 3);
}

#[test]
fn postgres19_wire_binary_golden_parity() {
  use anydb_base::{SqlArray, SqlArrayBuilder};
  use anydb_pg_proto::decode_pg_array_binary;

  fn hex_encode(raw: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(raw.len() * 2);
    for &b in raw {
      out.push(char::from(HEX[(b >> 4) as usize]));
      out.push(char::from(HEX[(b & 0x0f) as usize]));
    }
    out
  }

  let pg_numeric_cases = [
    ("0", "0000000000000000"),
    ("0.0000", "0000000000000004"),
    ("-123.4500", "0002000040000004007b1194"),
    ("10000", "00010001000000000001"),
    ("0.00001234", "0001fffe0000000804d2"),
    (
      "99999999999999999999999999999999.123456",
      "000a000700000006270f270f270f270f270f270f270f270f04d215e0",
    ),
    ("NaN", "00000000c0000000"),
  ];
  for (lit, expected_hex) in pg_numeric_cases {
    let val = numeric(lit);
    assert!(val.is_small() || lit == "NaN", "{lit}");
    let mut bin = Vec::new();
    encode_datum_binary(Datum::Numeric(&val), &mut bin).unwrap();
    assert_eq!(hex_encode(&bin), expected_hex, "numeric {lit}");
  }

  // `int4[]` wire binary golden vector from PostgreSQL 19.0
  let i_arr = SqlArray::from_owned_slice(
    SqlType::Int4,
    &[
      OwnedDatum::Int4(10),
      OwnedDatum::Null,
      OwnedDatum::Int4(-42),
      OwnedDatum::Int4(0),
    ],
  )
  .unwrap();
  let mut bin = Vec::new();
  encode_datum_binary(Datum::Array(i_arr.as_ref()), &mut bin).unwrap();
  assert_eq!(
    hex_encode(&bin),
    "0000000100000001000000170000000400000001000000040000000affffffff00000004ffffffd60000000400000000"
  );

  // empty `int4[]`
  let empty_i = SqlArray::empty(SqlType::Int4);
  bin.clear();
  encode_datum_binary(Datum::Array(empty_i.as_ref()), &mut bin).unwrap();
  assert_eq!(hex_encode(&bin), "000000000000000000000017");

  // `text[]` wire binary + text golden vector from PostgreSQL 19.0
  let t_arr = SqlArray::from_owned_slice(
    SqlType::Text,
    &[
      OwnedDatum::Text("".into()),
      OwnedDatum::Text("NULL".into()),
      OwnedDatum::Null,
      OwnedDatum::Text("a,b\"c\\d".into()),
    ],
  )
  .unwrap();
  bin.clear();
  encode_datum_binary(Datum::Array(t_arr.as_ref()), &mut bin).unwrap();
  assert_eq!(
    hex_encode(&bin),
    "000000010000000100000019000000040000000100000000000000044e554c4cffffffff00000007612c6222635c64"
  );
  let mut txt = Vec::new();
  encode_datum_text(Datum::Array(t_arr.as_ref()), &mut txt).unwrap();
  assert_eq!(
    String::from_utf8(txt).unwrap(),
    r#"{"","NULL",NULL,"a,b\"c\\d"}"#
  );

  // 2D `int4[][]` golden vector from PostgreSQL 19.0
  let mut b2d = SqlArrayBuilder::with_dim_li(SqlType::Int4, &[2, 2], &[1, 1], false, 0).unwrap();
  for n in 1_i32..=4 {
    b2d.push_fixed_bytes(&n.to_le_bytes()).unwrap();
  }
  let arr2d = b2d.finish().unwrap();
  bin.clear();
  encode_datum_binary(Datum::Array(arr2d.as_ref()), &mut bin).unwrap();
  assert_eq!(
    hex_encode(&bin),
    "000000020000000000000017000000020000000100000002000000010000000400000001000000040000000200000004000000030000000400000004"
  );
  assert_eq!(decode_pg_array_binary(&bin).unwrap(), arr2d);
}

#[test]
fn json_cstring_and_oid_text_round_trip() {
  let mut buf = DecodeBuf::new();
  assert_eq!(
    buf.decode_text(SqlType::Json, br#"{"a":1}"#).unwrap(),
    Datum::Text(r#"{"a":1}"#)
  );
  assert_eq!(
    buf.decode_text(SqlType::Cstring, b"name").unwrap(),
    Datum::Text("name")
  );
  assert_eq!(
    buf.decode_text(SqlType::Unknown, b"?").unwrap(),
    Datum::Text("?")
  );
  assert_eq!(
    buf.decode_text(SqlType::Oid, b"42").unwrap(),
    Datum::Oid(42)
  );
  assert_eq!(
    buf
      .decode_binary(SqlType::Oid, &42_u32.to_be_bytes())
      .unwrap(),
    Datum::Oid(42)
  );
}

#[test]
fn infinite_date_binary_is_reported_as_unsupported() {
  let mut buf = DecodeBuf::new();
  for raw in [i32::MIN.to_be_bytes(), i32::MAX.to_be_bytes()] {
    assert!(matches!(
      buf.decode_binary(SqlType::Date, &raw),
      Err(ProtoError::Unsupported("date", "infinity"))
    ));
  }
}

#[test]
fn bit_and_pg_lsn_typed_encodings_match_postgres() {
  let mut out = Vec::new();
  encode_datum_typed(
    SqlType::Bit,
    Datum::Text("10101"),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, [0, 0, 0, 5, 0b1010_1000]);

  let mut buf = DecodeBuf::new();
  assert_eq!(
    buf.decode_binary(SqlType::Bit, &out).unwrap(),
    Datum::Text("10101")
  );

  out.clear();
  encode_datum_typed(
    SqlType::PgLsn,
    Datum::Uint8(0x1_0000_0002),
    FormatCode::Text,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, b"1/00000002");
}

#[test]
fn cidr_rejects_host_bits_and_encodes_truncated() {
  let host = IpNet::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 24).unwrap();
  let mut buf = DecodeBuf::new();
  assert!(buf.decode_text(SqlType::Cidr, b"127.0.0.1/24").is_err());

  let mut out = Vec::new();
  encode_datum_typed(
    SqlType::Cidr,
    Datum::Inet(host),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  assert_eq!(
    buf.decode_binary(SqlType::Cidr, &out).unwrap(),
    Datum::Inet(host.trunc())
  );
}

#[test]
fn binary_array_rejects_small_packet_with_huge_dimension() {
  let mut raw = Vec::new();
  raw.extend_from_slice(&1_i32.to_be_bytes());
  raw.extend_from_slice(&0_i32.to_be_bytes());
  raw.extend_from_slice(&OidMap::oid(SqlType::Int4).get().to_be_bytes());
  raw.extend_from_slice(&(MAX_ARRAY_LEN as i32).to_be_bytes());
  raw.extend_from_slice(&1_i32.to_be_bytes());
  // No element length words: the decoder must fail before allocating.
  assert!(matches!(
    decode_pg_array_binary(&raw),
    Err(ProtoError::Eof { .. })
  ));
}

#[test]
fn binary_array_rejects_zero_dimension_cap_bypass() {
  let mut raw = Vec::new();
  raw.extend_from_slice(&2_i32.to_be_bytes());
  raw.extend_from_slice(&0_i32.to_be_bytes());
  raw.extend_from_slice(&OidMap::oid(SqlType::Int4).get().to_be_bytes());
  raw.extend_from_slice(&0_i32.to_be_bytes());
  raw.extend_from_slice(&1_i32.to_be_bytes());
  raw.extend_from_slice(&2_000_000_000_i32.to_be_bytes());
  raw.extend_from_slice(&1_i32.to_be_bytes());
  assert!(matches!(
    decode_pg_array_binary(&raw),
    Err(ProtoError::LengthLimit { .. })
  ));
}

#[test]
fn empty_array_is_written_with_zero_dimensions() {
  use anydb_base::SqlArrayBuilder;
  let builder = SqlArrayBuilder::with_dim_li(SqlType::Int4, &[0], &[1], false, 0).unwrap();
  let arr = builder.finish().unwrap();
  let mut out = Vec::new();
  write_pg_array_binary(arr.as_ref(), &mut out).unwrap();
  assert_eq!(&out[..4], &0_i32.to_be_bytes());
}

#[test]
fn typed_array_encoding_checks_element_type() {
  use anydb_base::SqlArray;
  let text_arr = SqlArray::from_text_slice(&["a", "b"]).unwrap();
  let mut out = Vec::new();
  assert!(
    encode_datum_typed(
      SqlType::Int4Array,
      Datum::Array(text_arr.as_ref()),
      FormatCode::Binary,
      &mut out
    )
    .is_err()
  );
}
