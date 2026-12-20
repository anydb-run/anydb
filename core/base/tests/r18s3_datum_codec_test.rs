//! Unified `OwnedDatum` binary wire codec checks for `r18s3`.

use std::error;

use anydb_base::{
  Datum, Error, JsonbDoc, OwnedDatum, SqlArray, SqlDecimal, SqlInterval, decode_datum, encode_datum,
};
use ipnet::IpNet;
use jiff::Timestamp;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn canonical_wire_layout_matches_catalog_big_endian_format() -> TestResult {
  let mut buf = Vec::new();
  encode_datum(Datum::Int2(-7), &mut buf)?;
  assert_eq!(buf, [4, 0xff, 0xff, 0xff, 0xf9]);

  buf.clear();
  encode_datum(Datum::Uint2(0x1234), &mut buf)?;
  assert_eq!(buf, [5, 0x00, 0x00, 0x12, 0x34]);

  buf.clear();
  let ts = Timestamp::from_microsecond(1_700_000_000_123_456)?;
  encode_datum(Datum::Timestamp(ts), &mut buf)?;
  let mut expected = vec![17];
  expected.extend_from_slice(&1_700_000_000_123_456_i64.to_be_bytes());
  assert_eq!(buf, expected);

  buf.clear();
  encode_datum(Datum::Float8(1.5), &mut buf)?;
  let mut expected_f8 = vec![13];
  expected_f8.extend_from_slice(&1.5_f64.to_bits().to_be_bytes());
  assert_eq!(buf, expected_f8);

  buf.clear();
  encode_datum(Datum::Vector(&[1.25_f32, -2.5_f32]), &mut buf)?;
  let mut expected_vec = vec![22];
  expected_vec.extend_from_slice(&2_u32.to_be_bytes());
  expected_vec.extend_from_slice(&1.25_f32.to_le_bytes());
  expected_vec.extend_from_slice(&(-2.5_f32).to_le_bytes());
  assert_eq!(buf, expected_vec);

  let (decoded, used) = decode_datum(&buf, 0)?;
  assert_eq!(used, buf.len());
  assert_eq!(decoded, OwnedDatum::Vector(vec![1.25_f32, -2.5_f32]));
  Ok(())
}

#[test]
fn round_trips_all_datum_variants() -> TestResult {
  let json = JsonbDoc::from_json_str(r#"{"k":1}"#)?;
  let array = SqlArray::from_raw_bytes(vec![0, 0, 0, 0, 0, 0, 0, 0].into());
  let net: IpNet = "10.0.0.0/8".parse()?;
  let uuid = Uuid::from_bytes([0x42; 16]);
  let ts = Timestamp::from_microsecond(9_876_543_210)?;
  let mut sample_li = vec![
    OwnedDatum::Null,
    OwnedDatum::Bool(false),
    OwnedDatum::Bool(true),
    OwnedDatum::Int1(-3),
    OwnedDatum::Uint1(250),
    OwnedDatum::Int2(-12_345),
    OwnedDatum::Uint2(54_321),
    OwnedDatum::Int4(-123_456),
    OwnedDatum::Uint4(654_321),
    OwnedDatum::Int8(-9_876_543_210),
    OwnedDatum::Uint8(9_876_543_210),
    OwnedDatum::Int128(i128::MIN.into()),
    OwnedDatum::Uint128(u128::MAX.into()),
    OwnedDatum::Float4(3.25),
    OwnedDatum::Float8(-6.5),
    OwnedDatum::Text("hello".into()),
    OwnedDatum::Bytea(vec![1, 2, 3].into()),
    OwnedDatum::Uuid(uuid),
    OwnedDatum::Timestamp(ts),
    OwnedDatum::Date(19_000),
    OwnedDatum::Time(42_000),
    OwnedDatum::TimeTz(42_000, -18_000),
    OwnedDatum::Interval(SqlInterval {
      month: 2,
      day: 3,
      micro: 4,
    }),
    OwnedDatum::Vector(vec![0.5, -1.5, 2.0]),
    OwnedDatum::Oid(20_000),
    OwnedDatum::Jsonb(json),
    OwnedDatum::Inet(net),
    OwnedDatum::Numeric(SqlDecimal::small(12_345, 2)),
  ];
  if let Some(arr) = array {
    sample_li.push(OwnedDatum::Array(arr));
  }
  for sample in sample_li {
    let mut raw = Vec::new();
    encode_datum(sample.as_datum(), &mut raw)?;
    let (decoded, used) = decode_datum(&raw, 0)?;
    assert_eq!(used, raw.len());
    assert_eq!(decoded, sample);
  }
  Ok(())
}

#[test]
fn rejects_non_finite_vector_on_encode_and_decode() {
  for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
    let mut out = Vec::new();
    let err = encode_datum(Datum::Vector(&[1.0_f32, bad]), &mut out)
      .expect_err("non-finite vector encode must fail");
    assert!(matches!(err, Error::NumericNotFinite));

    let mut raw = vec![22];
    raw.extend_from_slice(&1_u32.to_be_bytes());
    raw.extend_from_slice(&bad.to_le_bytes());
    let err = decode_datum(&raw, 0).expect_err("non-finite vector decode must fail");
    assert!(matches!(err, Error::Codec("vector element is not finite")));
  }
}

#[test]
fn rejects_invalid_bool_discriminant() {
  let err = decode_datum(&[1, 2], 0).expect_err("bool byte 2 must fail");
  assert!(matches!(err, Error::Codec("bool")));
}
