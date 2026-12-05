//! JSONB validation, semantic equality and SQL-datum conversion boundaries.

use anydb_base::{
  Datum, JsonbDoc, JsonbRef, SqlArray, SqlArrayBuilder, SqlType, jsonb_build_array,
  jsonb_build_object, jsonb_from_datum, write_datum_json,
};

/// Leading byte of an indexed binary JSONB document.
const JSONB_BIN_MAGIC: u8 = 0x01;

/// Header fields of the indexed binary layout mirrored from the encoder.
const KIND_SHIFT: u32 = 30;
const TAG_SHIFT: u32 = 29;
const KIND_ARRAY: u32 = 1;
const KIND_SCALAR: u32 = 3;
const TAG_INT64: u32 = 3;
const TAG_CONTAINER: u32 = 6;

/// Builds one scalar container block (`KIND_SCALAR | 1`) holding `value`.
fn scalar_container_block(value: i64) -> Vec<u8> {
  let mut block = Vec::with_capacity(16);
  block.extend_from_slice(&((KIND_SCALAR << KIND_SHIFT) | 1).to_le_bytes());
  block.extend_from_slice(&((TAG_INT64 << TAG_SHIFT) | 8).to_le_bytes());
  block.extend_from_slice(&value.to_le_bytes());
  block
}

/// Builds a root binary document whose only block is a scalar container.
fn scalar_document(value: i64) -> Vec<u8> {
  let mut raw = vec![JSONB_BIN_MAGIC];
  raw.extend_from_slice(&scalar_container_block(value));
  raw
}

/// Builds an array document whose sole element is a nested scalar container,
/// a shape the encoder never emits.
fn nested_scalar_array_doc(value: i64) -> Vec<u8> {
  let block = scalar_container_block(value);
  let mut raw = vec![JSONB_BIN_MAGIC];
  raw.extend_from_slice(&((KIND_ARRAY << KIND_SHIFT) | 1).to_le_bytes());
  raw.extend_from_slice(&((TAG_CONTAINER << TAG_SHIFT) | block.len() as u32).to_le_bytes());
  raw.extend_from_slice(&block);
  raw
}

/// Builds a single-scalar binary document carrying `payload` as a number tag.
fn number_scalar_doc(payload: &[u8]) -> Vec<u8> {
  let mut raw = vec![JSONB_BIN_MAGIC];
  raw.extend_from_slice(&((3_u32 << 30) | 1).to_le_bytes());
  raw.extend_from_slice(&((4_u32 << 29) | payload.len() as u32).to_le_bytes());
  raw.extend_from_slice(payload);
  raw
}

#[test]
fn number_scalar_requires_a_complete_json_token() {
  for valid in [b"0".as_slice(), b"-0", b"1.5e+10", b"12.25E-3"] {
    assert!(
      JsonbRef::from_bytes(&number_scalar_doc(valid)).is_some(),
      "{valid:?}"
    );
  }
  for invalid in [b"01".as_slice(), b"+1", b"1 2", b"1.", b".5", b"1e", b"1e+"] {
    assert!(
      JsonbRef::from_bytes(&number_scalar_doc(invalid)).is_none(),
      "{invalid:?}"
    );
  }
}

#[test]
fn nested_container_rejects_scalar_wrapper() {
  // The encoder inlines scalar documents into their parent, so a nested
  // scalar container is malformed and must not validate.
  assert!(JsonbRef::from_bytes(&nested_scalar_array_doc(7)).is_none());
  // The same scalar header remains valid as the document root.
  assert!(JsonbRef::from_bytes(&scalar_document(7)).is_some());
}

#[test]
fn embedded_jsonb_respects_remaining_depth() {
  let deep = format!("{}{}", "[".repeat(64), "]".repeat(64));
  let deep_doc = JsonbDoc::from_json_str(&deep).unwrap();
  assert!(jsonb_build_array(&[Datum::Jsonb(deep_doc.as_bytes())]).is_err());

  let shallow = JsonbDoc::from_json_str("[[1]]").unwrap();
  let array = jsonb_build_array(&[Datum::Jsonb(shallow.as_bytes())]).unwrap();
  assert_eq!(array.to_json_string(), "[[[1]]]");
}

#[test]
fn binary_container_rejects_truncation_and_trailing_byte() {
  let doc = JsonbDoc::from_json_str(r#"{"a":[1,2,3]}"#).unwrap();
  let raw = doc.as_bytes();
  assert!(JsonbRef::from_bytes(raw).is_some());
  assert!(JsonbRef::from_bytes(&raw[..raw.len() - 1]).is_none());

  let mut trailing = raw.to_vec();
  trailing.push(0);
  assert!(JsonbRef::from_bytes(&trailing).is_none());

  // Empty array header only; one extra byte is invalid.
  let empty = [JSONB_BIN_MAGIC, 0, 0, 0, 0x40];
  assert!(JsonbRef::from_bytes(&empty).is_some());
  assert!(JsonbRef::from_bytes(&[JSONB_BIN_MAGIC, 0, 0, 0x40, 0]).is_none());
}

#[test]
fn untrusted_byte_is_parsed_as_text_not_internal_binary() {
  assert!(JsonbDoc::from_json_bytes(b"\x01\x00\x00\x00\x40GARBAGE").is_err());
  // Valid UTF-8 JSON text still loads.
  assert!(JsonbDoc::from_json_bytes(br#"{"a":1}"#).is_ok());
}

#[test]
fn document_equality_delegates_to_jsonb_semantics() {
  let int = JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap();
  let decimal = JsonbDoc::from_json_str(r#"{"a":1.0}"#).unwrap();
  assert_eq!(int, decimal);

  let short_key = JsonbDoc::from_json_str(r#"{"b":1}"#).unwrap();
  let long_key = JsonbDoc::from_json_str(r#"{"aa":1}"#).unwrap();
  assert!(short_key < long_key);
}

#[test]
fn float4_datum_keeps_shortest_single_precision_json() {
  let mut out = String::new();
  write_datum_json(Datum::Float4(0.1), &mut out).unwrap();
  assert_eq!(out, "0.1");

  let mut vector_out = String::new();
  write_datum_json(Datum::Vector(&[0.1]), &mut vector_out).unwrap();
  assert_eq!(vector_out, "[0.1]");

  assert_eq!(
    jsonb_from_datum(Datum::Float4(0.1))
      .unwrap()
      .to_json_string(),
    "0.1"
  );
  assert_eq!(
    jsonb_from_datum(Datum::Vector(&[0.1]))
      .unwrap()
      .to_json_string(),
    "[0.1]"
  );
}

#[test]
fn object_comparison_orders_the_short_key_first() {
  let short_key = JsonbDoc::from_json_str(r#"{"b":1}"#).unwrap();
  let long_key = JsonbDoc::from_json_str(r#"{"aa":1}"#).unwrap();
  assert!(short_key < long_key);
  assert!(long_key > short_key);
}

#[test]
fn datum_array_keep_nested_dimension() {
  let mut builder =
    SqlArrayBuilder::with_dim_li(SqlType::Int4, &[2, 2], &[1, 1], false, 0).unwrap();
  for value in 1_i32..=4 {
    builder.push_fixed_bytes(&value.to_le_bytes()).unwrap();
  }
  let array = builder.finish().unwrap();
  let mut out = String::new();
  write_datum_json(Datum::Array(array.as_ref()), &mut out).unwrap();
  assert_eq!(out, "[[1,2],[3,4]]");
}

#[test]
fn datum_bytea_json_text_escapes_the_hex_prefix_once() {
  let mut out = String::new();
  write_datum_json(
    Datum::Bytea(&[0x00, 0xde, 0xad, 0xbe, 0xef, 0xff]),
    &mut out,
  )
  .unwrap();
  assert_eq!(out, r#""\\x00deadbeefff""#);
}

#[test]
fn wide_integer_keeps_full_precision() {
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
fn embedded_scalar_jsonb_keeps_scalar_semantics() {
  let scalar = JsonbDoc::from_json_str("7").unwrap();
  let obj = jsonb_build_object(&[("n", Datum::Jsonb(scalar.as_bytes()))]).unwrap();
  assert_eq!(obj.to_json_string(), r#"{"n":7}"#);

  // `?` and `->>` see a plain scalar, not a nested scalar container.
  assert!(obj.as_ref().exists_key("n"));
  let mut text = Vec::new();
  assert!(
    obj
      .as_ref()
      .navigate_path(&["n"])
      .unwrap()
      .write_text(&mut text)
  );
  assert_eq!(text, b"7");
  assert!(
    obj
      .as_ref()
      .contains(JsonbDoc::from_json_str(r#"{"n":7}"#).unwrap().as_ref())
  );

  let array = jsonb_build_array(&[
    Datum::Jsonb(obj.as_bytes()),
    Datum::Jsonb(scalar.as_bytes()),
  ])
  .unwrap();
  assert_eq!(array.to_json_string(), r#"[{"n":7},7]"#);
  assert_eq!(array.as_ref().get_index(1).unwrap().as_i64(), Some(7));
  assert!(
    array
      .as_ref()
      .contains(JsonbDoc::from_json_str("[7]").unwrap().as_ref())
  );
  assert!(
    array
      .as_ref()
      .contains(JsonbDoc::from_json_str(r#"[{"n":7}]"#).unwrap().as_ref())
  );
  assert!(array.as_ref() > JsonbDoc::from_json_str(r#"[{"n":6},7]"#).unwrap().as_ref());
}

#[test]
fn scalar_array_round_trip_stays_indexed() {
  let array = SqlArray::from_i32_slice(&[1, 2, 3]).unwrap();
  let text = array.to_string();
  let parsed = SqlArray::parse_pg_text(SqlType::Int4, text.as_bytes()).unwrap();
  assert_eq!(parsed, array);
}
