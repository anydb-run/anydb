//! Composite `record` / `_record` binary codecs and parameter type binding.

use anydb_base::{Datum, JsonbDoc, Oid, OwnedDatum, SqlArray, SqlType};
use anydb_pg_err::OidMap;
use anydb_pg_proto::{
  ArrayHead, DecodeBuf, FormatCode, ProtoError, RECORD_ARRAY_OID, RECORD_OID, RecordField,
  decode_pg_array_binary, decode_record_array_binary, decode_record_binary, element_oid,
  encode_datum_typed, encode_record_array_binary, encode_record_binary, is_array_oid,
  write_pg_array_binary,
};

use super::common::{binary_round_trip, text_round_trip};

/// Encodes one nested `text[]` field payload.
fn text_array_payload(item_li: &[&str]) -> Vec<u8> {
  let owned_li: Vec<OwnedDatum> = item_li
    .iter()
    .map(|item| OwnedDatum::Text((*item).into()))
    .collect();
  let arr = SqlArray::from_owned_slice(SqlType::Text, &owned_li).unwrap();
  let mut out = Vec::new();
  write_pg_array_binary(arr.as_ref(), &mut out).unwrap();
  out
}

#[test]
fn record_binary_round_trip_with_nested_array() {
  let mut int4 = Vec::new();
  encode_datum_typed(
    SqlType::Int4,
    Datum::Int4(41),
    FormatCode::Binary,
    &mut int4,
  )
  .unwrap();
  let tags = text_array_payload(&["a", "b"]);
  let field_li = [
    RecordField::new(OidMap::oid(SqlType::Int4), Some(&int4)),
    RecordField::new(OidMap::oid(SqlType::Text), Some(b"alpha")),
    RecordField::new(OidMap::oid(SqlType::TextArray), Some(&tags)),
    RecordField::new(OidMap::oid(SqlType::Int4), None),
  ];
  let mut out = Vec::new();
  encode_record_binary(&field_li, &mut out).unwrap();
  // 4-byte field count, then per field an 8-byte prefix.
  assert_eq!(&out[..4], &4_i32.to_be_bytes());
  assert_eq!(&out[4..8], &OidMap::oid(SqlType::Int4).get().to_be_bytes());

  let decoded = decode_record_binary(&out).unwrap();
  assert_eq!(decoded.len(), 4);
  assert_eq!(decoded[0].oid, OidMap::oid(SqlType::Int4));
  assert_eq!(decoded[0].payload.as_deref(), Some(int4.as_slice()));
  assert_eq!(decoded[1].payload.as_deref(), Some(&b"alpha"[..]));
  assert_eq!(decoded[2].oid, OidMap::oid(SqlType::TextArray));
  assert_eq!(decoded[2].payload.as_deref(), Some(tags.as_slice()));
  assert_eq!(decoded[3].payload, None);
}

#[test]
fn record_array_binary_round_trip() {
  let mut text_a = Vec::new();
  encode_datum_typed(
    SqlType::Text,
    Datum::Text("first"),
    FormatCode::Binary,
    &mut text_a,
  )
  .unwrap();
  let record_a = [RecordField::new(OidMap::oid(SqlType::Text), Some(&text_a))];
  let tags = text_array_payload(&["x", "y"]);
  let record_b = [
    RecordField::new(OidMap::oid(SqlType::Int4), None),
    RecordField::new(OidMap::oid(SqlType::Text), Some(b"second")),
    RecordField::new(OidMap::oid(SqlType::TextArray), Some(&tags)),
  ];
  let mut out = Vec::new();
  encode_record_array_binary(&[&record_a, &record_b], &mut out).unwrap();
  let (head, _) = ArrayHead::read(&out).unwrap();
  assert_eq!(head.ndims(), 1);
  assert_eq!(head.elem_oid(), RECORD_ARRAY_OID);

  let decoded = decode_record_array_binary(&out).unwrap();
  assert_eq!(decoded.len(), 2);
  assert_eq!(decoded[0].len(), 1);
  assert_eq!(decoded[0][0].payload.as_deref(), Some(&b"first"[..]));
  assert_eq!(decoded[1].len(), 3);
  assert_eq!(decoded[1][0].payload, None);
  assert_eq!(decoded[1][1].payload.as_deref(), Some(&b"second"[..]));
  assert_eq!(decoded[1][2].oid, OidMap::oid(SqlType::TextArray));
  let nested = decode_pg_array_binary(decoded[1][2].payload.as_deref().unwrap()).unwrap();
  let nested_view = nested.as_ref();
  assert_eq!(nested_view.len(), 2);
  assert_eq!(nested_view.get_str(0), Some("x"));
  assert_eq!(nested_view.get_str(1), Some("y"));
}

#[test]
fn empty_record_array_uses_zero_dimensions() {
  let mut out = Vec::new();
  encode_record_array_binary(&[], &mut out).unwrap();
  let (head, rest) = ArrayHead::read(&out).unwrap();
  assert_eq!(head.ndims(), 0);
  assert_eq!(head.elem_oid(), RECORD_ARRAY_OID);
  assert!(rest.is_empty());
  assert!(decode_record_array_binary(&out).unwrap().is_empty());
}

#[test]
fn record_array_rejects_a_non_record_element_oid() {
  let mut out = Vec::new();
  encode_record_array_binary(&[], &mut out).unwrap();
  // Patch the element OID to `text`.
  out[8..12].copy_from_slice(&OidMap::oid(SqlType::Text).get().to_be_bytes());
  assert!(matches!(
    decode_record_array_binary(&out),
    Err(ProtoError::BadValue("record[] element OID"))
  ));
}

#[test]
fn record_decoder_rejects_truncation_and_trailing_bytes() {
  assert!(matches!(
    decode_record_binary(&[0, 0]),
    Err(ProtoError::Eof { .. })
  ));
  let mut out = Vec::new();
  encode_record_binary(&[], &mut out).unwrap();
  out.push(7);
  assert!(matches!(
    decode_record_binary(&out),
    Err(ProtoError::Trailing(1))
  ));
}

#[test]
fn unknown_parameters_bind_as_text() {
  let mut buf = DecodeBuf::new();
  assert_eq!(
    buf.decode_text(SqlType::Unknown, b"hello").unwrap(),
    Datum::Text("hello")
  );
  assert_eq!(
    buf.decode_binary(SqlType::Unknown, b"hello").unwrap(),
    Datum::Text("hello")
  );
  let mut out = Vec::new();
  encode_datum_typed(
    SqlType::Unknown,
    Datum::Text("hello"),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, b"hello");
}

#[test]
fn json_and_jsonb_parameters_round_trip() {
  let mut out = Vec::new();
  encode_datum_typed(
    SqlType::Json,
    Datum::Text(r#"{"a":1}"#),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  assert_eq!(out, br#"{"a":1}"#);
  let mut buf = DecodeBuf::new();
  assert_eq!(
    buf.decode_binary(SqlType::Json, &out).unwrap(),
    Datum::Text(r#"{"a":1}"#)
  );

  let doc = JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap();
  out.clear();
  encode_datum_typed(
    SqlType::Jsonb,
    Datum::Jsonb(doc.as_bytes()),
    FormatCode::Binary,
    &mut out,
  )
  .unwrap();
  assert_eq!(out.first(), Some(&1));
  assert_eq!(&out[1..], br#"{"a":1}"#);
  let mut buf = DecodeBuf::new();
  assert_eq!(
    buf.decode_binary(SqlType::Jsonb, &out).unwrap(),
    Datum::Jsonb(doc.as_bytes())
  );

  text_round_trip(Datum::Text(r#"{"b":2}"#), SqlType::Json);
  binary_round_trip(Datum::Jsonb(doc.as_bytes()), SqlType::Jsonb);
}

#[test]
fn record_oid_constants_match_postgresql() {
  assert_eq!(RECORD_OID, 2249);
  assert_eq!(RECORD_ARRAY_OID, 2287);
  assert_eq!(OidMap::oid(SqlType::Record).get(), RECORD_OID);
  assert_eq!(
    element_oid(Oid::new(RECORD_ARRAY_OID)),
    Some(SqlType::Record)
  );
  assert!(is_array_oid(Oid::new(RECORD_ARRAY_OID)));
}
