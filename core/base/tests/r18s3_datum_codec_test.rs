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

#[test]
fn round_trips_binary_numeric_variants_and_rejects_corrupt_tags() -> TestResult {
  let big_pos: SqlDecimal = "123456789012345678901234567890123456789012345.6789".parse()?;
  let big_neg: SqlDecimal = "-987654321098765432109876543210987654321098765.4321".parse()?;
  let neg_scale_big: SqlDecimal = "1234567890123456789012345678901234567890000000000".parse()?;
  assert!(!big_pos.is_small());
  assert!(!big_neg.is_small());

  let small_sample = SqlDecimal::small(-12_345, 2);
  let mut small_raw = Vec::new();
  encode_datum(Datum::Numeric(&small_sample), &mut small_raw)?;
  assert_eq!(small_raw.len(), 1 + 1 + 16 + 2);
  assert_eq!(small_raw[0], 26);
  assert_eq!(small_raw[1], 3);

  let sample_li = [
    SqlDecimal::NaN,
    SqlDecimal::Infinity,
    SqlDecimal::NegInfinity,
    SqlDecimal::small(0, 0),
    small_sample,
    SqlDecimal::small(i128::MAX, 38),
    SqlDecimal::small(i128::MIN, 0),
    big_pos,
    big_neg,
    neg_scale_big,
  ];
  for sample in sample_li {
    let mut raw = Vec::new();
    encode_datum(Datum::Numeric(&sample), &mut raw)?;
    let (decoded, used) = decode_datum(&raw, 0)?;
    assert_eq!(used, raw.len());
    assert_eq!(decoded, OwnedDatum::Numeric(sample));
  }

  let bad_kind = decode_datum(&[26, 9], 0).expect_err("invalid numeric kind must fail");
  assert!(matches!(bad_kind, Error::Codec("unknown numeric kind")));

  let mut bad_scale = vec![26, 3];
  bad_scale.extend_from_slice(&1_i128.to_be_bytes());
  bad_scale.extend_from_slice(&39_i16.to_be_bytes());
  let err = decode_datum(&bad_scale, 0).expect_err("invalid small scale must fail");
  assert!(matches!(
    err,
    Error::Codec("numeric small scale is invalid")
  ));

  let mut bad_sign = vec![26, 4, 7];
  bad_sign.extend_from_slice(&0_i64.to_be_bytes());
  bad_sign.extend_from_slice(&0_u32.to_be_bytes());
  let err = decode_datum(&bad_sign, 0).expect_err("invalid numeric sign must fail");
  assert!(matches!(err, Error::Codec("numeric sign is invalid")));
  Ok(())
}
