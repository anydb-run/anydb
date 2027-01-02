//! Compact `OwnedDatum` binary codec checks for `r18s3`.

use std::error;

use anydb_base::{
  Datum, Error, JsonbDoc, OwnedBit, OwnedDatum, OwnedTsQuery, OwnedTsVector, SqlArray, SqlDecimal,
  SqlInterval, decode_datum, decode_inet_bytes, encode_datum, encode_inet_bytes,
};
use ipnet::IpNet;
use jiff::Timestamp;
use uuid::Uuid;

/// Tag of one vector datum, mirrored locally so the layout stays asserted here.
const TAG_VECTOR: u8 = 22;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Encodes one datum into a fresh buffer.
fn encode(value: Datum<'_>) -> Result<Vec<u8>, Error> {
  let mut out = Vec::new();
  encode_datum(value, &mut out)?;
  Ok(out)
}

/// Encodes and decodes one owned datum, asserting the whole buffer is consumed.
fn assert_round_trip(sample: &OwnedDatum) -> TestResult {
  let mut raw = Vec::new();
  encode_datum(sample.as_datum(), &mut raw)?;
  let (decoded, used) = decode_datum(&raw, 0)?;
  assert_eq!(used, raw.len(), "{sample:?}");
  assert_eq!(&decoded, sample, "{sample:?}");
  Ok(())
}

/// One sample per encoded tag, including extremes and multi-byte varint lengths.
fn sample_li() -> Result<Vec<OwnedDatum>, Box<dyn error::Error>> {
  let json = JsonbDoc::from_json_str(r#"{"k":1}"#)?;
  let array = SqlArray::from_i32_slice(&[1, -2, 3])?;
  let net_v4: IpNet = "10.0.0.0/8".parse()?;
  let net_v6: IpNet = "2001:db8::/32".parse()?;
  let big: SqlDecimal = "123456789012345678901234567890123456789012345.6789".parse()?;
  let long_text = "t".repeat(200);
  let long_bytea = vec![0x5a_u8; 200];
  let long_vector = (0..40)
    .map(|idx| idx as f32 * 0.5 - 3.0)
    .collect::<Vec<f32>>();
  Ok(vec![
    OwnedDatum::Null,
    OwnedDatum::Bool(false),
    OwnedDatum::Bool(true),
    OwnedDatum::Int1(-3),
    OwnedDatum::Uint1(250),
    OwnedDatum::Int2(i16::MIN),
    OwnedDatum::Int2(-12_345),
    OwnedDatum::Uint2(54_321),
    OwnedDatum::Uint2(u16::MAX),
    OwnedDatum::Int4(-123_456),
    OwnedDatum::Uint4(654_321),
    OwnedDatum::Int8(-9_876_543_210),
    OwnedDatum::Uint8(9_876_543_210),
    OwnedDatum::Int128(i128::MIN.into()),
    OwnedDatum::Int128(i128::MAX.into()),
    OwnedDatum::Uint128(u128::MAX.into()),
    OwnedDatum::Float4(3.25),
    OwnedDatum::Float8(-6.5),
    OwnedDatum::Text("hello".into()),
    OwnedDatum::Text(long_text.into()),
    OwnedDatum::Bytea(vec![1, 2, 3].into()),
    OwnedDatum::Bytea(long_bytea.into()),
    OwnedDatum::Uuid(Uuid::from_bytes([0x42; 16])),
    OwnedDatum::Timestamp(Timestamp::from_microsecond(9_876_543_210)?),
    OwnedDatum::Date(19_000),
    OwnedDatum::Time(42_000),
    OwnedDatum::TimeTz(42_000, -18_000),
    OwnedDatum::Interval(SqlInterval {
      month: 2,
      day: 3,
      micro: 4,
    }),
    OwnedDatum::Vector(vec![0.5, -1.5, 2.0]),
    OwnedDatum::Vector(long_vector),
    OwnedDatum::Oid(20_000),
    OwnedDatum::Jsonb(json),
    OwnedDatum::Inet(net_v4),
    OwnedDatum::Inet(net_v6),
    OwnedDatum::Numeric(SqlDecimal::NaN),
    OwnedDatum::Numeric(SqlDecimal::Infinity),
    OwnedDatum::Numeric(SqlDecimal::NegInfinity),
    OwnedDatum::Numeric(SqlDecimal::small(12_345, 2)),
    OwnedDatum::Numeric(SqlDecimal::small(i128::MIN, 0)),
    OwnedDatum::Numeric(SqlDecimal::small(i128::MAX, 38)),
    OwnedDatum::Numeric(big),
    OwnedDatum::Array(array),
    OwnedDatum::MacAddr([0x08, 0x00, 0x2b, 0x01, 0x02, 0x03]),
    OwnedDatum::MacAddr8([0x08, 0x00, 0x2b, 0xff, 0xfe, 0x01, 0x02, 0x03]),
    OwnedDatum::Bit(OwnedBit::from_bits(3, &[0xa0])?),
    OwnedDatum::TsVector(OwnedTsVector::from_wire(
      vec![1, 3, b'f', b'o', b'o', 0, b'A'].into_boxed_slice(),
    )?),
    OwnedDatum::TsQuery(OwnedTsQuery::from_wire(
      vec![0x01, 3, b'f', b'o', b'o'].into_boxed_slice(),
    )?),
  ])
}

#[test]
fn compact_integer_layout_uses_native_width() -> TestResult {
  for value in [i16::MIN, -7, 0, i16::MAX] {
    let raw = encode(Datum::Int2(value))?;
    let mut expected = vec![4];
    expected.extend_from_slice(&value.to_le_bytes());
    assert_eq!(raw, expected);
    assert_eq!(raw.len(), 3);
  }
  for value in [0_u16, 0x1234, u16::MAX] {
    let raw = encode(Datum::Uint2(value))?;
    let mut expected = vec![5];
    expected.extend_from_slice(&value.to_le_bytes());
    assert_eq!(raw, expected);
    assert_eq!(raw.len(), 3);
  }
  Ok(())
}

#[test]
fn compact_text_and_bytea_prefixes_use_varint_lengths() -> TestResult {
  let raw = encode(Datum::Text("hello"))?;
  assert_eq!(raw, [14, 5, b'h', b'e', b'l', b'l', b'o']);

  let raw = encode(Datum::Text(""))?;
  assert_eq!(raw, [14, 0]);

  let ten = String::from("0123456789");
  let raw = encode(Datum::Text(&ten))?;
  assert_eq!(raw[1], 10);
  assert_eq!(raw.len(), 2 + 10);

  let boundary = "a".repeat(127);
  let raw = encode(Datum::Text(&boundary))?;
  assert_eq!(raw[1], 127, "127 bytes still fit one length byte");
  assert_eq!(raw.len(), 2 + 127);

  let over = "b".repeat(128);
  let raw = encode(Datum::Text(&over))?;
  assert!(raw.starts_with(&[14, 0x80, 0x01]));
  assert_eq!(raw.len(), 3 + 128);

  let raw = encode(Datum::Bytea(&[1, 2, 3]))?;
  assert_eq!(raw, [15, 3, 1, 2, 3]);

  let long = vec![0x5a_u8; 200];
  let raw = encode(Datum::Bytea(&long))?;
  assert!(raw.starts_with(&[15, 0xc8, 0x01]));
  assert_eq!(raw.len(), 3 + 200);
  Ok(())
}

#[test]
fn compact_inet_layout_packs_family_prefix_and_address() -> TestResult {
  let v4: IpNet = "10.0.0.0/8".parse()?;
  let raw = encode(Datum::Inet(v4))?;
  assert_eq!(raw, [25, 4, 8, 10, 0, 0, 0]);
  assert!(raw.len() <= 7);

  let v6: IpNet = "2001:db8::/32".parse()?;
  let raw = encode(Datum::Inet(v6))?;
  let mut expected = vec![25, 6, 32, 0x20, 0x01, 0x0d, 0xb8];
  expected.extend_from_slice(&[0_u8; 12]);
  assert_eq!(raw, expected);
  assert!(raw.len() <= 19);

  assert_round_trip(&OwnedDatum::Inet(v4))?;
  assert_round_trip(&OwnedDatum::Inet(v6))?;
  Ok(())
}

#[test]
fn inet_bytes_round_trip_and_reject_trailing_bytes() -> TestResult {
  let v4: IpNet = "10.0.0.0/8".parse()?;
  let mut raw = Vec::new();
  encode_inet_bytes(v4, &mut raw);
  assert_eq!(raw, [4, 8, 10, 0, 0, 0]);
  assert_eq!(decode_inet_bytes(&raw), Some(v4));
  let mut trailing_v4 = raw.clone();
  trailing_v4.push(0);
  assert_eq!(decode_inet_bytes(&trailing_v4), None);
  assert_eq!(decode_inet_bytes(&raw[..raw.len() - 1]), None);

  let v6: IpNet = "2001:db8::/32".parse()?;
  raw.clear();
  encode_inet_bytes(v6, &mut raw);
  assert_eq!(raw.len(), 18);
  assert_eq!(decode_inet_bytes(&raw), Some(v6));
  let mut trailing_v6 = raw.clone();
  trailing_v6.push(0);
  assert_eq!(decode_inet_bytes(&trailing_v6), None);
  assert_eq!(decode_inet_bytes(&raw[..raw.len() - 1]), None);
  Ok(())
}

#[test]
fn compact_small_numeric_uses_zigzag_varint_coefficient() -> TestResult {
  let half = SqlDecimal::small(15, 1);
  let raw = encode(Datum::Numeric(&half))?;
  assert_eq!(raw, [26, 3, 1, 0x1e], "1.5 is scale 1 and zigzag(15)");
  assert!(raw.len() <= 6);

  let zero = SqlDecimal::small(0, 0);
  let raw = encode(Datum::Numeric(&zero))?;
  assert_eq!(raw, [26, 3, 0, 0]);

  for sample in [
    SqlDecimal::small(i128::MIN, 0),
    SqlDecimal::small(i128::MAX, 38),
  ] {
    let raw = encode(Datum::Numeric(&sample))?;
    assert_eq!(
      raw.len(),
      3 + 19,
      "{sample}: a full 128-bit coefficient is 19 bytes"
    );
    let (decoded, used) = decode_datum(&raw, 0)?;
    assert_eq!(used, raw.len());
    assert!(
      matches!(&decoded, OwnedDatum::Numeric(SqlDecimal::Small(_))),
      "{sample} must stay inline"
    );
    assert_eq!(decoded, OwnedDatum::Numeric(sample));
  }
  Ok(())
}

#[test]
fn numeric_big_round_trips_with_varint_magnitude_length() -> TestResult {
  let big_pos: SqlDecimal = "123456789012345678901234567890123456789012345.6789".parse()?;
  let big_neg: SqlDecimal = "-987654321098765432109876543210987654321098765.4321".parse()?;
  let neg_scale_big: SqlDecimal = "1234567890123456789012345678901234567890000000000".parse()?;
  assert!(!big_pos.is_small());
  assert!(!big_neg.is_small());
  assert!(!neg_scale_big.is_small());

  let raw = encode(Datum::Numeric(&big_pos))?;
  assert_eq!(raw.get(..4), Some(&[26_u8, 4, 2, 8][..]));
  let mag_len = usize::from(raw[4]);
  assert!(mag_len < 128, "the 46-digit magnitude fits one length byte");
  assert_eq!(raw.len(), 5 + mag_len);

  for sample in [big_pos, big_neg, neg_scale_big] {
    let mut raw = Vec::new();
    encode_datum(Datum::Numeric(&sample), &mut raw)?;
    let (decoded, used) = decode_datum(&raw, 0)?;
    assert_eq!(used, raw.len());
    assert_eq!(decoded, OwnedDatum::Numeric(sample));
  }
  Ok(())
}

#[test]
fn fixed_width_and_vector_layouts_keep_their_field_order() -> TestResult {
  let ts = Timestamp::from_microsecond(1_700_000_000_123_456)?;
  let raw = encode(Datum::Timestamp(ts))?;
  let mut expected = vec![17];
  expected.extend_from_slice(&1_700_000_000_123_456_i64.to_le_bytes());
  assert_eq!(raw, expected);

  let raw = encode(Datum::Float8(1.5))?;
  let mut expected = vec![13];
  expected.extend_from_slice(&1.5_f64.to_bits().to_le_bytes());
  assert_eq!(raw, expected);

  let raw = encode(Datum::Float4(1.25))?;
  let mut expected = vec![12];
  expected.extend_from_slice(&1.25_f32.to_le_bytes());
  assert_eq!(raw, expected);

  let raw = encode(Datum::TimeTz(42_000, -18_000))?;
  let mut expected = vec![20];
  expected.extend_from_slice(&42_000_i64.to_le_bytes());
  expected.extend_from_slice(&(-18_000_i32).to_le_bytes());
  assert_eq!(raw, expected);

  let raw = encode(Datum::Vector(&[1.25_f32, -2.5_f32]))?;
  let mut expected = vec![TAG_VECTOR, 2];
  expected.extend_from_slice(&1.25_f32.to_le_bytes());
  expected.extend_from_slice(&(-2.5_f32).to_le_bytes());
  assert_eq!(raw, expected);

  let raw = encode(Datum::Vector(&[]))?;
  assert_eq!(raw, [TAG_VECTOR, 0]);
  Ok(())
}

#[test]
fn vector_encoding_stages_multiple_blocks_in_little_endian() -> TestResult {
  let value_li = (0..33).map(|idx| idx as f32 * 0.5).collect::<Vec<f32>>();
  let raw = encode(Datum::Vector(&value_li))?;
  assert_eq!(raw[0], TAG_VECTOR);
  assert_eq!(raw[1], 33);
  assert_eq!(raw.len(), 2 + value_li.len() * 4);
  for (idx, value) in value_li.iter().enumerate() {
    let start = 2 + idx * 4;
    let expected = value.to_le_bytes();
    assert_eq!(raw.get(start..start + 4), Some(expected.as_slice()));
  }
  let (decoded, used) = decode_datum(&raw, 0)?;
  assert_eq!(used, raw.len());
  assert_eq!(decoded, OwnedDatum::Vector(value_li));
  Ok(())
}

#[test]
fn round_trips_every_datum_variant_and_extreme() -> TestResult {
  let samples = sample_li()?;
  assert!(!samples.is_empty());
  for sample in &samples {
    let mut raw = Vec::new();
    encode_datum(sample.as_datum(), &mut raw)?;
    let (decoded, used) = decode_datum(&raw, 0)?;
    assert_eq!(used, raw.len(), "{sample:?}");
    assert_eq!(&decoded, sample, "{sample:?}");
  }
  Ok(())
}

#[test]
fn consecutive_datums_advance_the_decode_offset() -> TestResult {
  let samples = [
    OwnedDatum::Bool(true),
    OwnedDatum::Text("abc".into()),
    OwnedDatum::Int2(-7),
    OwnedDatum::Numeric(SqlDecimal::small(15, 1)),
    OwnedDatum::Inet("2001:db8::/32".parse()?),
    OwnedDatum::Vector((0..33).map(|idx| idx as f32).collect()),
    OwnedDatum::Bytea(vec![0x5a_u8; 200].into()),
    OwnedDatum::Int128(i128::MIN.into()),
  ];
  let mut buf = Vec::new();
  for sample in &samples {
    encode_datum(sample.as_datum(), &mut buf)?;
  }
  let mut offset = 0_usize;
  for sample in &samples {
    let (decoded, used) = decode_datum(&buf, offset)?;
    assert!(used > 0, "{sample:?} consumed nothing");
    assert_eq!(&decoded, sample);
    offset += used;
  }
  assert_eq!(offset, buf.len());

  let err = decode_datum(&buf, buf.len()).expect_err("an exhausted buffer must fail");
  assert!(matches!(err, Error::Codec("value tag")));

  let err = decode_datum(&buf, buf.len() + 1).expect_err("an offset past the end must fail");
  assert!(matches!(err, Error::Codec("value tag")));
  Ok(())
}

#[test]
fn non_finite_vector_encoding_rolls_back_the_whole_datum() {
  for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
    let mut out = Vec::new();
    encode_datum(Datum::Bool(true), &mut out).expect("prefix encodes");
    let prefix = out.clone();

    let err = encode_datum(Datum::Vector(&[1.0_f32, bad]), &mut out)
      .expect_err("non-finite vector encode must fail");
    assert!(matches!(err, Error::NumericNotFinite));
    assert_eq!(out, prefix, "rollback must drop every staged byte");

    let mut late_block = vec![0.5_f32; 20];
    late_block[19] = bad;
    let mut fresh = Vec::new();
    let err = encode_datum(Datum::Vector(&late_block), &mut fresh)
      .expect_err("a late-block non-finite element must fail");
    assert!(matches!(err, Error::NumericNotFinite));
    assert!(fresh.is_empty(), "a late block failure must leave no bytes");
  }
}

#[test]
fn non_finite_vector_decoding_is_rejected() {
  for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
    let mut raw = vec![TAG_VECTOR, 1];
    raw.extend_from_slice(&bad.to_le_bytes());
    let err = decode_datum(&raw, 0).expect_err("non-finite vector decode must fail");
    assert!(matches!(err, Error::Codec("vector element is not finite")));
  }
}

#[test]
fn network_bit_and_text_search_layouts_use_stable_tags() -> TestResult {
  let mac = OwnedDatum::MacAddr([0x08, 0x00, 0x2b, 0x01, 0x02, 0x03]);
  let raw = encode(mac.as_datum())?;
  assert_eq!(raw.len(), 7, "one tag byte plus six address bytes");
  assert_eq!(raw[0], 28);
  assert_eq!(
    raw.get(1..),
    Some(&[0x08, 0x00, 0x2b, 0x01, 0x02, 0x03][..])
  );

  let mac8 = OwnedDatum::MacAddr8([0x08, 0x00, 0x2b, 0xff, 0xfe, 0x01, 0x02, 0x03]);
  let raw = encode(mac8.as_datum())?;
  assert_eq!(raw.len(), 9, "one tag byte plus eight address bytes");
  assert_eq!(raw[0], 29);

  let bit = OwnedBit::from_bits(3, &[0xa0])?;
  let raw = encode(Datum::Bit(bit.as_view()))?;
  assert_eq!(raw, [30, 2, 3, 0xa0]);

  let tv = OwnedTsVector::from_wire(vec![1, 3, b'f', b'o', b'o', 0, b'A'].into_boxed_slice())?;
  let raw = encode(Datum::TsVector(tv.as_view()))?;
  assert_eq!(raw[0], 31);
  assert_eq!(raw.get(..2), Some(&[31_u8, 7][..]));

  let tq = OwnedTsQuery::from_wire(vec![0x01, 3, b'f', b'o', b'o'].into_boxed_slice())?;
  let raw = encode(Datum::TsQuery(tq.as_view()))?;
  assert_eq!(raw[0], 32);
  assert_eq!(raw.get(..2), Some(&[32_u8, 5][..]));
  Ok(())
}

#[test]
fn rejects_invalid_bit_and_text_search_wire_payloads() {
  let err = decode_datum(&[30, 2, 0x80, 0x00], 0).expect_err("non-canonical bit header");
  assert!(matches!(err, Error::Codec("bit is invalid")));
  let err = decode_datum(&[30, 2, 3, 0xa1], 0).expect_err("non-zero bit padding");
  assert!(matches!(err, Error::Codec("bit is invalid")));

  let err = decode_datum(&[31, 1, 0xff], 0).expect_err("truncated tsvector");
  assert!(matches!(err, Error::Codec("tsvector is invalid")));
  let err = decode_datum(&[31, 2, 1, 3], 0).expect_err("truncated tsvector lexeme");
  assert!(matches!(err, Error::Codec("tsvector is invalid")));

  let err = decode_datum(&[32, 1, 0xff], 0).expect_err("unknown tsquery operator");
  assert!(matches!(err, Error::Codec("tsquery is invalid")));
  let err = decode_datum(&[32, 1, 0x01], 0).expect_err("truncated tsquery lexeme");
  assert!(matches!(err, Error::Codec("tsquery is invalid")));
}

#[test]
fn rejects_invalid_bool_discriminant() {
  let err = decode_datum(&[1, 2], 0).expect_err("bool byte 2 must fail");
  assert!(matches!(err, Error::Codec("bool")));

  let err = decode_datum(&[1], 0).expect_err("a missing bool byte must fail");
  assert!(matches!(err, Error::Codec("value truncated")));
}

#[test]
fn rejects_invalid_inet_family_and_prefix() {
  let err = decode_datum(&[25, 5, 8, 10, 0, 0, 0], 0).expect_err("family 5 must fail");
  assert!(matches!(err, Error::Codec("unknown inet family")));

  let err =
    decode_datum(&[25, 4, 33, 10, 0, 0, 0], 0).expect_err("an IPv4 prefix above 32 must fail");
  assert!(matches!(err, Error::Codec("inet prefix is invalid")));

  let mut wide = vec![25, 6, 129];
  wide.extend_from_slice(&[0_u8; 16]);
  let err = decode_datum(&wide, 0).expect_err("an IPv6 prefix above 128 must fail");
  assert!(matches!(err, Error::Codec("inet prefix is invalid")));

  let err = decode_datum(&[25, 4, 8, 10, 0], 0).expect_err("a short IPv4 address must fail");
  assert!(matches!(err, Error::Codec("inet address")));

  let err = decode_datum(&[25], 0).expect_err("a missing family must fail");
  assert!(matches!(err, Error::Codec("inet family")));
}

#[test]
fn rejects_corrupt_numeric_payloads() {
  let err = decode_datum(&[26, 9], 0).expect_err("invalid numeric kind must fail");
  assert!(matches!(err, Error::Codec("unknown numeric kind")));

  for scale in [39_u8, 255] {
    let err = decode_datum(&[26, 3, scale, 0], 0).expect_err("invalid small scale must fail");
    assert!(matches!(
      err,
      Error::Codec("numeric small scale is invalid")
    ));
  }

  let err = decode_datum(&[26, 4, 7, 0, 0], 0).expect_err("invalid numeric sign must fail");
  assert!(matches!(err, Error::Codec("numeric sign is invalid")));

  let err = decode_datum(&[26, 4], 0).expect_err("a missing numeric sign must fail");
  assert!(matches!(err, Error::Codec("numeric sign")));

  // SIGN_ZERO (0) with non-empty mag [1] must fail.
  let err = decode_datum(&[26, 4, 0, 0, 1, 1], 0).expect_err("zero sign with mag must fail");
  assert!(matches!(
    err,
    Error::Codec("numeric zero sign with non-empty magnitude")
  ));
  // SIGN_PLUS (2) with empty mag must fail.
  let err = decode_datum(&[26, 4, 2, 0, 0], 0).expect_err("plus sign with empty mag must fail");
  assert!(matches!(
    err,
    Error::Codec("numeric magnitude is non-canonical")
  ));
  // SIGN_PLUS (2) with leading zero byte [0x00, 0x01] must fail.
  let err = decode_datum(&[26, 4, 2, 0, 2, 0, 1], 0).expect_err("leading zero mag must fail");
  assert!(matches!(
    err,
    Error::Codec("numeric magnitude is non-canonical")
  ));
  // NUMERIC_BIG encoding a value that fits NUMERIC_SMALL must fail.
  let err = decode_datum(&[26, 4, 2, 0, 1, 42], 0).expect_err("small value in big numeric");
  assert!(matches!(err, Error::Codec("non-canonical big numeric")));
}

#[test]
fn rejects_non_canonical_and_oversized_varints() {
  let err = decode_datum(&[14, 0x80, 0x00], 0).expect_err("a redundant zero group must fail");
  assert!(matches!(err, Error::Codec("varint is invalid")));

  let mut huge = vec![14];
  huge.extend_from_slice(&[0xff; 9]);
  huge.push(0x01);
  let err = decode_datum(&huge, 0).expect_err("a u64::MAX text length must fail");
  assert!(matches!(err, Error::Codec("value truncated")));

  let err = decode_datum(&[26, 3, 1, 0x80, 0x00], 0)
    .expect_err("a non-canonical small coefficient must fail");
  assert!(matches!(err, Error::Codec("numeric small coefficient")));

  let mut overflow = vec![26, 3, 1];
  overflow.extend_from_slice(&[0xff; 18]);
  overflow.push(0x7f);
  let err = decode_datum(&overflow, 0).expect_err("an overflowing small coefficient must fail");
  assert!(matches!(err, Error::Codec("numeric small coefficient")));

  let err =
    decode_datum(&[26, 3, 1, 0x80], 0).expect_err("a truncated small coefficient must fail");
  assert!(matches!(err, Error::Codec("numeric small coefficient")));
}

#[test]
fn rejects_every_truncated_prefix() -> TestResult {
  for sample in sample_li()? {
    let mut raw = Vec::new();
    encode_datum(sample.as_datum(), &mut raw)?;
    for cut in 0..raw.len() {
      let err = decode_datum(&raw[..cut], 0).expect_err("a truncated datum must fail");
      assert!(
        matches!(err, Error::Codec(_)),
        "{sample:?} cut {cut} gave {err:?}"
      );
    }
    let err = decode_datum(&raw, raw.len()).expect_err("an exhausted buffer must fail");
    assert!(matches!(err, Error::Codec("value tag")));
  }
  Ok(())
}

#[test]
fn gv10_18_numeric_big_scale_bounds_and_float_canonicalization() -> TestResult {
  // 1. Extreme positive and negative NUMERIC_BIG scales must fail closed.
  fn encode_zigzag_i64(v: i64) -> Vec<u8> {
    let mut zz = ((v << 1) ^ (v >> 63)).cast_unsigned();
    let mut out = Vec::new();
    loop {
      let byte = (zz & 0x7f).to_le_bytes()[0];
      zz >>= 7;
      if zz == 0 {
        out.push(byte);
        return out;
      }
      out.push(byte | 0x80);
    }
  }

  for bad_scale in [16_384_i64, -131_073_i64, i64::MAX, i64::MIN] {
    let mut payload = vec![26_u8, 4, 2]; // TAG_NUMERIC, NUMERIC_BIG, SIGN_PLUS
    payload.extend_from_slice(&encode_zigzag_i64(bad_scale));
    payload.push(1);
    payload.push(1);
    let err = decode_datum(&payload, 0).expect_err("out-of-range NUMERIC_BIG scale must fail");
    assert!(matches!(err, Error::Codec("numeric scale out of range")));
  }

  // Boundary valid wide scale (1e1000) still round-trips.
  let wide: SqlDecimal = "1e1000".parse()?;
  assert_round_trip(&OwnedDatum::Numeric(wide))?;

  // 2. Float4 / Float8 canonicalize -0.0 -> +0.0 and non-canonical NaNs -> canonical qNaN.
  let neg_zero_f4 = encode(Datum::Float4(-0.0_f32))?;
  let pos_zero_f4 = encode(Datum::Float4(0.0_f32))?;
  assert_eq!(neg_zero_f4, pos_zero_f4);
  let (dec_f4, _) = decode_datum(&[12, 0x00, 0x00, 0x00, 0x80], 0)?;
  assert!(matches!(dec_f4, OwnedDatum::Float4(v) if v.to_bits() == 0.0_f32.to_bits()));

  let weird_nan_f4 = f32::from_bits(0xffc0_1234);
  let enc_nan_f4 = encode(Datum::Float4(weird_nan_f4))?;
  assert_eq!(enc_nan_f4, encode(Datum::Float4(f32::NAN))?);
  let mut raw_nan_f4 = vec![12];
  raw_nan_f4.extend_from_slice(&0xffc0_1234_u32.to_le_bytes());
  let (dec_nan_f4, _) = decode_datum(&raw_nan_f4, 0)?;
  assert!(matches!(dec_nan_f4, OwnedDatum::Float4(v) if v.to_bits() == f32::NAN.to_bits()));

  let neg_zero_f8 = encode(Datum::Float8(-0.0_f64))?;
  let pos_zero_f8 = encode(Datum::Float8(0.0_f64))?;
  assert_eq!(neg_zero_f8, pos_zero_f8);
  let mut raw_neg_zero_f8 = vec![13];
  raw_neg_zero_f8.extend_from_slice(&(-0.0_f64).to_bits().to_le_bytes());
  let (dec_f8, _) = decode_datum(&raw_neg_zero_f8, 0)?;
  assert!(matches!(dec_f8, OwnedDatum::Float8(v) if v.to_bits() == 0.0_f64.to_bits()));

  let weird_nan_f8 = f64::from_bits(0xfff8_0000_0000_5678);
  let enc_nan_f8 = encode(Datum::Float8(weird_nan_f8))?;
  assert_eq!(enc_nan_f8, encode(Datum::Float8(f64::NAN))?);
  let mut raw_nan_f8 = vec![13];
  raw_nan_f8.extend_from_slice(&0xfff8_0000_0000_5678_u64.to_le_bytes());
  let (dec_nan_f8, _) = decode_datum(&raw_nan_f8, 0)?;
  assert!(matches!(dec_nan_f8, OwnedDatum::Float8(v) if v.to_bits() == f64::NAN.to_bits()));

  Ok(())
}
