use anydb_base::{Datum, OidMap, OwnedDatum};
use anydb_pg_proto::{
  DecodeBuf, FormatCode, MAX_ARRAY_LEN, PG_EPOCH_UNIX_DAY, ProtoError, decode_array_binary,
  decode_array_text, decode_pg_array_binary, decode_pg_array_binary_with_limit,
  encode_array_binary, encode_array_text, encode_datum_binary, encode_datum_text,
  encode_datum_typed, write_pg_array_binary,
};
use anydb_spi_type::SqlType;

use super::common::numeric;

#[test]
fn mismatched_array_element_type_is_rejected() {
  let value_li = [Datum::Int8(1)];
  let mut out = Vec::new();
  assert!(matches!(
    encode_array_text(SqlType::Int4, &value_li, &mut out),
    Err(ProtoError::BadValue("array"))
  ));
  assert!(matches!(
    encode_array_binary(SqlType::Int4, &value_li, &mut out),
    Err(ProtoError::BadValue("array"))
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
fn array_oid_is_distinct() {
  assert_eq!(
    OidMap::array_oid(SqlType::Int1),
    Some(OidMap::oid(SqlType::Int1Array))
  );
  assert_eq!(
    OidMap::element_type(OidMap::oid(SqlType::Int1Array)),
    Some(SqlType::Int1)
  );
  assert_eq!(
    OidMap::array_oid(SqlType::Uint128),
    Some(OidMap::oid(SqlType::Uint128Array))
  );
  assert_ne!(
    OidMap::oid(SqlType::Int1Array),
    OidMap::oid(SqlType::Uint1Array)
  );
  assert_ne!(OidMap::oid(SqlType::Int1Array).get(), OidMap::EXT_BASE);
  assert_eq!(OidMap::type_len(SqlType::Int128), 16);
  assert_eq!(OidMap::type_len(SqlType::Date), 4);
  assert_eq!(OidMap::type_len(SqlType::Interval), 16);
  assert_eq!(OidMap::type_len(SqlType::Name), 64);
  assert_eq!(OidMap::type_len(SqlType::Text), -1);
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
    Datum::Int128(i128::MIN.into()),
    Datum::Null,
    Datum::Int128(i128::MAX.into()),
  ];
  let mut out = Vec::new();
  encode_array_binary(SqlType::Int128, &value_li, &mut out).unwrap();
  let decoded = decode_array_binary(SqlType::Int128, &out).unwrap();
  assert_eq!(
    decoded,
    vec![
      OwnedDatum::Int128(i128::MIN.into()),
      OwnedDatum::Null,
      OwnedDatum::Int128(i128::MAX.into()),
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
fn postgres19_wire_binary_golden_parity() {
  use anydb_base::{SqlArray, SqlArrayBuilder};
  use anydb_pg_proto::decode_pg_array_binary;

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
    assert_eq!(pg_bytea::encode_hex(&bin), expected_hex, "numeric {lit}");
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
    pg_bytea::encode_hex(&bin),
    "0000000100000001000000170000000400000001000000040000000affffffff00000004ffffffd60000000400000000"
  );

  // empty `int4[]`
  let empty_i = SqlArray::empty(SqlType::Int4);
  bin.clear();
  encode_datum_binary(Datum::Array(empty_i.as_ref()), &mut bin).unwrap();
  assert_eq!(pg_bytea::encode_hex(&bin), "000000000000000000000017");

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
    pg_bytea::encode_hex(&bin),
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
    pg_bytea::encode_hex(&bin),
    "000000020000000000000017000000020000000100000002000000010000000400000001000000040000000200000004000000030000000400000004"
  );
  assert_eq!(decode_pg_array_binary(&bin).unwrap(), arr2d);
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
fn timestamptz_array_text_keeps_each_offset() {
  use anydb_base::SqlArray;
  let value_li = [
    OwnedDatum::Timestamp("2020-01-02T03:04:05Z".parse().expect("timestamp")),
    OwnedDatum::Null,
  ];
  let arr = SqlArray::from_owned_slice(SqlType::TimestampTz, &value_li).expect("array");
  let mut out = Vec::new();
  encode_datum_typed(
    SqlType::TimestampTzArray,
    Datum::Array(arr.as_ref()),
    FormatCode::Text,
    &mut out,
  )
  .expect("encode");
  let text = String::from_utf8(out).expect("utf8");
  assert!(
    text.starts_with("{\"2020-01-02 03:04:05+00\",NULL}"),
    "{text}"
  );
}

#[test]
fn cidr_array_text_truncates_host_bits_per_element() {
  use anydb_base::SqlArray;
  let value_li = [OwnedDatum::Inet("192.168.1.5/24".parse().expect("cidr"))];
  let arr = SqlArray::from_owned_slice(SqlType::Cidr, &value_li).expect("array");
  let mut out = Vec::new();
  encode_datum_typed(
    SqlType::CidrArray,
    Datum::Array(arr.as_ref()),
    FormatCode::Text,
    &mut out,
  )
  .expect("encode");
  assert_eq!(String::from_utf8(out).expect("utf8"), "{192.168.1.0/24}");
}

#[test]
fn text_shaped_scalar_matches_the_engine_text_datum() {
  use anydb_pg_proto::datum_matches;
  for ty in [
    SqlType::Point,
    SqlType::Lseg,
    SqlType::Path,
    SqlType::Box,
    SqlType::Polygon,
    SqlType::Line,
    SqlType::Circle,
    SqlType::MacAddr,
    SqlType::MacAddr8,
    SqlType::Money,
    SqlType::Xml,
    SqlType::AclItem,
    SqlType::Int2Vector,
    SqlType::OidVector,
  ] {
    assert!(datum_matches(ty, SqlType::Text), "{ty:?}");
  }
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

fn numeric_array(elements: &[Option<&[u8]>]) -> Vec<u8> {
  let mut raw = vec![];
  for word in [
    1_i32,
    1,
    OidMap::oid(SqlType::Numeric).get() as i32,
    elements.len() as i32,
    1,
  ] {
    raw.extend_from_slice(&word.to_be_bytes());
  }
  for value in elements {
    if let Some(bytes) = value {
      raw.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
      raw.extend_from_slice(bytes);
    } else {
      raw.extend_from_slice(&(-1_i32).to_be_bytes());
    }
  }
  raw
}

#[test]
fn numeric_array_budget_counts_expanded_text_across_elements() {
  // One significant base-10000 group at the maximum signed weight.
  let huge = [0, 1, 127, 255, 0, 0, 0, 0, 3, 232];
  let raw = numeric_array(&[Some(&huge), Some(&huge)]);
  assert_eq!(raw.len(), 48);
  let resolve = |_| Some(SqlType::Numeric);
  let exact = decode_pg_array_binary_with_limit(&raw, resolve, 262144).unwrap();
  for idx in 0..2 {
    let bytes = exact.as_ref().raw_elem_slice(idx).unwrap();
    assert_eq!(bytes.len(), 131072);
    assert_eq!(bytes[0], b'1');
    assert!(bytes[1..].iter().all(|&b| b == b'0'));
  }
  for limit in [131072, 262143] {
    assert!(matches!(
      decode_pg_array_binary_with_limit(&raw, resolve, limit),
      Err(ProtoError::LengthLimit {
        what: "numeric array bytes",
        len: 262144
      })
    ));
  }
}

#[test]
fn numeric_array_budget_preserves_nulls_scale_and_low_weights() {
  let low = [0, 1, 255, 255, 64, 0, 0, 3, 0, 10];
  let scaled_zero = [0, 0, 127, 255, 64, 0, 0, 2];
  let raw = numeric_array(&[Some(&low), None, Some(&scaled_zero)]);
  let resolve = |_| Some(SqlType::Numeric);
  let exact = decode_pg_array_binary_with_limit(&raw, resolve, 10).unwrap();
  let view = exact.as_ref();
  assert_eq!(view.raw_elem_slice(0), Some(b"-0.001".as_slice()));
  assert!(view.is_null(1));
  assert_eq!(view.raw_elem_slice(2), Some(b"0.00".as_slice()));
  assert!(matches!(
    decode_pg_array_binary_with_limit(&raw, resolve, 9),
    Err(ProtoError::LengthLimit {
      what: "numeric array bytes",
      len: 10
    })
  ));
  assert_eq!(
    decode_pg_array_binary(&raw).unwrap().as_ref().as_bytes(),
    view.as_bytes()
  );
  let null = numeric_array(&[None]);
  assert!(
    decode_pg_array_binary_with_limit(&null, resolve, 0)
      .unwrap()
      .as_ref()
      .is_null(0)
  );
}

#[test]
fn array_decode_verifies_element_type_and_reuses_decode_buf() {
  use anydb_base::SqlArray;
  use uuid::Uuid;

  let text_arr = SqlArray::from_text_slice(&["a", "b"]).unwrap();
  let mut text_bin = Vec::new();
  encode_datum_binary(Datum::Array(text_arr.as_ref()), &mut text_bin).unwrap();

  let mut buf = DecodeBuf::new();
  assert!(matches!(
    buf.decode_binary(SqlType::Int4Array, &text_bin),
    Err(ProtoError::BadValue("array element type"))
  ));

  let u1 = Uuid::from_bytes([1; 16]);
  let u2 = Uuid::from_bytes([2; 16]);
  let uuid_arr =
    SqlArray::from_owned_slice(SqlType::Uuid, &[OwnedDatum::Uuid(u1), OwnedDatum::Uuid(u2)])
      .unwrap();
  let mut uuid_bin = Vec::new();
  encode_datum_binary(Datum::Array(uuid_arr.as_ref()), &mut uuid_bin).unwrap();
  let mut uuid_txt = Vec::new();
  encode_datum_text(Datum::Array(uuid_arr.as_ref()), &mut uuid_txt).unwrap();

  for _ in 0..3 {
    assert_eq!(
      buf.decode_binary(SqlType::UuidArray, &uuid_bin).unwrap(),
      Datum::Array(uuid_arr.as_ref())
    );
    assert_eq!(
      buf.decode_text(SqlType::UuidArray, &uuid_txt).unwrap(),
      Datum::Array(uuid_arr.as_ref())
    );
  }
}

#[test]
fn corrupt_packed_array_element_fails_closed_on_binary_and_text_encode() {
  use anydb_base::SqlArrayBuilder;
  use anydb_pg_proto::write_pg_array_binary_oid;

  // Non-canonical varint (`0x80, 0x00`) inside a packed Bit array makes `get_owned` return `None`.
  let mut builder = SqlArrayBuilder::with_dim_li(SqlType::Bit, &[1], &[1], false, 2).unwrap();
  builder.push_varlen_bytes(&[0x80, 0x00]).unwrap();
  let bad_bit_arr = builder.finish().unwrap();

  let mut out = Vec::from(b"prefix".as_slice());
  assert!(matches!(
    write_pg_array_binary_oid(
      bad_bit_arr.as_ref(),
      OidMap::oid(SqlType::Bit).get(),
      &mut out
    ),
    Err(ProtoError::BadValue("array element"))
  ));
  assert_eq!(out, b"prefix");

  // Invalid UTF-8 in TsVector array fails closed in typed array text encoding too.
  let mut ts_builder =
    SqlArrayBuilder::with_dim_li(SqlType::TsVector, &[1], &[1], false, 2).unwrap();
  ts_builder.push_varlen_bytes(&[0xff, 0xff]).unwrap();
  let bad_ts_arr = ts_builder.finish().unwrap();
  assert!(matches!(
    encode_datum_typed(
      SqlType::AnyArray,
      Datum::Array(bad_ts_arr.as_ref()),
      FormatCode::Text,
      &mut out,
    ),
    Err(ProtoError::BadValue("array element"))
  ));
  assert_eq!(out, b"prefix");
}
