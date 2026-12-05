//! JSONB validation, semantic equality and SQL-datum conversion boundaries.

use anydb_base::{
  Datum, JsonbDoc, JsonbRef, PgArray, PgArrayBuilder, SqlType, jsonb_from_datum, write_datum_json,
};

#[test]
fn binary_container_rejects_truncation_and_trailing_bytes() {
  let doc = JsonbDoc::from_json_str(r#"{"a":[1,2,3]}"#).unwrap();
  let raw = doc.as_bytes();
  assert!(JsonbRef::from_bytes(raw).is_some());
  assert!(JsonbRef::from_bytes(&raw[..raw.len() - 1]).is_none());

  let mut trailing = raw.to_vec();
  trailing.push(0);
  assert!(JsonbRef::from_bytes(&trailing).is_none());

  // Empty array header only; one extra byte is invalid.
  let empty = [0_u8, 0, 0, 0x40];
  assert!(JsonbRef::from_container(&empty).is_some());
  assert!(JsonbRef::from_container(&[0_u8, 0, 0, 0x40, 0]).is_none());
}

#[test]
fn untrusted_bytes_are_parsed_as_text_not_internal_binary() {
  assert!(JsonbDoc::from_json_bytes(b"\x01\x00\x00\x00\x40GARBAGE").is_err());
  // Valid UTF-8 JSON text still loads.
  assert!(JsonbDoc::from_json_bytes(br#"{"a":1}"#).is_ok());
}

#[test]
fn document_equality_delegates_to_jsonb_semantics() {
  let int = JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap();
  let decimal = JsonbDoc::from_json_str(r#"{"a":1.0}"#).unwrap();
  assert_eq!(int, decimal);

  let short_key = JsonbDoc::from_json_str(r#"{"aa":1}"#).unwrap();
  let long_key = JsonbDoc::from_json_str(r#"{"b":1}"#).unwrap();
  assert!(short_key < long_key);
}

#[test]
fn datum_arrays_keep_nested_dimensions() {
  let mut builder = PgArrayBuilder::with_dim_li(SqlType::Int4, &[2, 2], &[1, 1], false, 0).unwrap();
  for value in 1_i32..=4 {
    builder.push_fixed_bytes(&value.to_le_bytes());
  }
  let array = builder.finish().unwrap();
  let mut out = String::new();
  write_datum_json(Datum::Array(array.as_ref()), &mut out).unwrap();
  assert_eq!(out, "[[1,2],[3,4]]");
}

#[test]
fn wide_integers_keep_full_precision() {
  assert_eq!(
    jsonb_from_datum(Datum::Int128(i128::MAX))
      .unwrap()
      .to_json_string(),
    i128::MAX.to_string()
  );
  assert_eq!(
    jsonb_from_datum(Datum::Uint128(u128::MAX))
      .unwrap()
      .to_json_string(),
    u128::MAX.to_string()
  );
  assert_eq!(
    jsonb_from_datum(Datum::Int128(i128::MIN))
      .unwrap()
      .to_json_string(),
    i128::MIN.to_string()
  );
}

#[test]
fn scalar_array_round_trip_stays_indexed() {
  let array = PgArray::from_i32_slice(&[1, 2, 3]);
  let text = array.to_string();
  let parsed = PgArray::parse_pg_text(SqlType::Int4, text.as_bytes()).unwrap();
  assert_eq!(parsed, array);
}
