//! JSONB validation, semantic equality and SQL-datum conversion boundaries.

use std::cmp::Ordering;

use anydb_base::{
  Datum, Error, JsonbDoc, JsonbKind, JsonbRef, SqlArray, SqlArrayBuilder, jsonb_build_array,
  jsonb_build_object, jsonb_from_datum, write_datum_json,
};
use anydb_spi_type::SqlType;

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
    let raw = number_scalar_doc(valid);
    let parsed = JsonbRef::from_bytes(&raw).expect("valid number scalar");
    assert_eq!(parsed.kind(), JsonbKind::Number, "{valid:?}");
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
  let root_raw = scalar_document(7);
  let root = JsonbRef::from_bytes(&root_raw).expect("valid root scalar");
  assert_eq!(root.as_value().as_i64(), Some(7));
}

#[test]
fn embedded_jsonb_respects_remaining_depth() {
  let deep = format!("{}{}", "[".repeat(64), "]".repeat(64));
  let deep_doc = JsonbDoc::from_json_str(&deep).unwrap();
  assert!(matches!(
    jsonb_build_array(&[Datum::Jsonb(deep_doc.as_ref())]),
    Err(Error::LimitExceeded("jsonb nesting exceeds 64 levels"))
  ));

  let shallow = JsonbDoc::from_json_str("[[1]]").unwrap();
  let array = jsonb_build_array(&[Datum::Jsonb(shallow.as_ref())]).unwrap();
  assert_eq!(array.to_json_string(), "[[[1]]]");
}

#[test]
fn jsonb_text_nesting_limit_rejected_before_parsing() {
  let deep = format!("{}{}", "[".repeat(10_000), "]".repeat(10_000));
  assert!(matches!(
    JsonbDoc::from_json_str(&deep),
    Err(Error::LimitExceeded("jsonb nesting exceeds 64 levels"))
  ));

  let mut deep_object = String::new();
  for _ in 0..10_000 {
    deep_object.push_str("{\"a\":");
  }
  deep_object.push_str("null");
  for _ in 0..10_000 {
    deep_object.push('}');
  }
  assert!(matches!(
    JsonbDoc::from_json_str(&deep_object),
    Err(Error::LimitExceeded("jsonb nesting exceeds 64 levels"))
  ));

  // Brackets and braces inside string literals, including after an escaped quote,
  // must not count toward the nesting depth.
  let mut text = "[".repeat(64);
  text.push_str(r#""[[{{]]}}\"[[{{""#);
  text.push_str(&"]".repeat(64));
  assert!(JsonbDoc::from_json_str(&text).is_ok());
}

#[test]
fn binary_container_rejects_truncation_and_trailing_byte() {
  let doc = JsonbDoc::from_json_str(r#"{"a":[1,2,3]}"#).unwrap();
  let raw = doc.as_bytes();
  assert_eq!(JsonbRef::from_bytes(raw), Some(doc.as_ref()));
  assert!(JsonbRef::from_bytes(&raw[..raw.len() - 1]).is_none());

  let mut trailing = raw.to_vec();
  trailing.push(0);
  assert!(JsonbRef::from_bytes(&trailing).is_none());

  // Empty array header only; one extra byte is invalid.
  let empty = [JSONB_BIN_MAGIC, 0, 0, 0, 0x40];
  let parsed_empty = JsonbRef::from_bytes(&empty).expect("empty array valid");
  assert_eq!(parsed_empty.kind(), JsonbKind::Array);
  assert_eq!(parsed_empty.array_len(), Some(0));
  assert!(JsonbRef::from_bytes(&[JSONB_BIN_MAGIC, 0, 0, 0x40, 0]).is_none());
}

#[test]
fn untrusted_byte_is_parsed_as_text_not_internal_binary() {
  assert!(matches!(
    JsonbDoc::from_json_bytes(b"\x01\x00\x00\x00\x40GARBAGE"),
    Err(Error::InvalidText("invalid jsonb text document"))
  ));
  // Valid UTF-8 JSON text still loads.
  let loaded = JsonbDoc::from_json_bytes(br#"{"a":1}"#).expect("valid json text");
  assert_eq!(loaded.to_json_string(), r#"{"a":1}"#);
}

#[test]
fn document_equality_delegates_to_jsonb_semantics() {
  let int = JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap();
  let decimal = JsonbDoc::from_json_str(r#"{"a":1.0}"#).unwrap();
  assert_eq!(int, decimal);

  let short_key = JsonbDoc::from_json_str(r#"{"b":1}"#).unwrap();
  let long_key = JsonbDoc::from_json_str(r#"{"aa":1}"#).unwrap();
  assert!(short_key > long_key);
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
fn object_comparison_uses_string_order_without_reordering_storage() {
  for (left, right) in [
    (r#"{"b":1}"#, r#"{"aa":1}"#),
    (r#"{"b":0}"#, r#"{"aa":0}"#),
    (r#"{"b":1}"#, r#"{"a":1}"#),
    (r#"{"b":1,"aaa":0}"#, r#"{"aa":1,"zzz":0}"#),
    (r#"{"a":1,"c":0}"#, r#"{"a":1,"bb":0}"#),
    (r#"{"a":1,"b":2}"#, r#"{"z":9}"#),
    (r#"{"x":{"b":0}}"#, r#"{"x":{"aa":0}}"#),
    (r#"{"x":{"a":1,"c":0}}"#, r#"{"x":{"a":1,"bb":0}}"#),
    (r#"[{"b":1}]"#, r#"[{"aa":1}]"#),
  ] {
    let a = JsonbDoc::from_json_str(left).unwrap();
    let b = JsonbDoc::from_json_str(right).unwrap();
    // Symmetry across the owned document, borrowed reference and container.
    assert_eq!(a.cmp(&b), Ordering::Greater, "{left} vs {right}");
    assert_eq!(b.cmp(&a), Ordering::Less, "{left} vs {right}");
    assert_eq!(
      a.as_ref().cmp(&b.as_ref()),
      Ordering::Greater,
      "{left} vs {right}"
    );
    assert_eq!(
      b.as_ref().cmp(&a.as_ref()),
      Ordering::Less,
      "{left} vs {right}"
    );
    assert_eq!(
      a.as_ref().container().cmp(&b.as_ref().container()),
      Ordering::Greater,
      "{left} vs {right}"
    );
    assert_eq!(
      b.as_ref().container().cmp(&a.as_ref().container()),
      Ordering::Less,
      "{left} vs {right}"
    );
  }

  let sample = [
    r#"{"b":1}"#,
    r#"{"aa":1}"#,
    r#"{"a":1}"#,
    r#"{"a":1,"b":2}"#,
  ]
  .map(|raw| JsonbDoc::from_json_str(raw).unwrap());
  let expected = [
    r#"{"a":1}"#,
    r#"{"aa":1}"#,
    r#"{"b":1}"#,
    r#"{"a":1,"b":2}"#,
  ]
  .map(|raw| JsonbDoc::from_json_str(raw).unwrap());
  let mut ascending = sample.to_vec();
  ascending.sort();
  assert_eq!(ascending, expected);
  let mut descending = sample.to_vec();
  descending.sort_by(|a, b| b.cmp(a));
  let mut expected_descending = expected.to_vec();
  expected_descending.reverse();
  assert_eq!(descending, expected_descending);

  let int_obj = JsonbDoc::from_json_str(r#"{"b":1}"#).unwrap();
  let decimal_obj = JsonbDoc::from_json_str(r#"{"b":1.0}"#).unwrap();
  assert_eq!(int_obj, decimal_obj);
  assert_eq!(int_obj.cmp(&decimal_obj), Ordering::Equal);
  assert_eq!(int_obj.as_ref().cmp(&decimal_obj.as_ref()), Ordering::Equal);
  assert_eq!(
    int_obj
      .as_ref()
      .container()
      .cmp(&decimal_obj.as_ref().container()),
    Ordering::Equal
  );

  let a = JsonbDoc::from_json_str(r#"{"aa":0,"b":1,"aa":2}"#).unwrap();
  let b = JsonbDoc::from_json_str(r#"{"b":1,"aa":2}"#).unwrap();
  assert_eq!(a.as_ref().as_bytes(), b.as_ref().as_bytes());
  assert_eq!(a.as_ref().get_key("b").unwrap().as_i64(), Some(1));
  assert_eq!(a.as_ref().get_key("aa").unwrap().as_i64(), Some(2));
  let first = a.as_ref().object_pair(0).unwrap();
  assert_eq!((first.0, first.1.as_i64()), ("b", Some(1)));
  let second = a.as_ref().object_pair(1).unwrap();
  assert_eq!((second.0, second.1.as_i64()), ("aa", Some(2)));
}

#[test]
fn empty_array_precedes_scalars_only_at_the_root() {
  let ordered = ["[]", "null", r#""x""#, "1", "false", "[1]", "{}"]
    .map(|raw| JsonbDoc::from_json_str(raw).unwrap());
  for (i, a) in ordered.iter().enumerate() {
    for (j, b) in ordered.iter().enumerate() {
      assert_eq!(a.cmp(b), i.cmp(&j));
      assert_eq!(a.as_ref().cmp(&b.as_ref()), i.cmp(&j));
      assert_eq!(
        a.as_ref().container().cmp(&b.as_ref().container()),
        i.cmp(&j)
      );
    }
  }

  let empty = JsonbDoc::from_json_str("[]").unwrap();
  let truth = JsonbDoc::from_json_str("true").unwrap();
  assert!(empty < truth && truth > empty);
  assert!(empty.as_ref() < truth.as_ref() && truth.as_ref() > empty.as_ref());

  let array = JsonbDoc::from_json_str("[[]]").unwrap();
  let scalar = JsonbDoc::from_json_str("[null]").unwrap();
  assert!(array > scalar && scalar < array);
  assert!(array.as_ref() > scalar.as_ref() && scalar.as_ref() < array.as_ref());

  let nested_array = JsonbDoc::from_json_str(r#"{"a":[]}"#).unwrap();
  let nested_null = JsonbDoc::from_json_str(r#"{"a":null}"#).unwrap();
  assert!(nested_array > nested_null && nested_null < nested_array);
  assert!(
    nested_array.as_ref() > nested_null.as_ref() && nested_null.as_ref() < nested_array.as_ref()
  );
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
    jsonb_from_datum(Datum::Int128(i128::MAX.into()))
      .unwrap()
      .to_json_string(),
    i128::MAX.to_string()
  );
  assert_eq!(
    jsonb_from_datum(Datum::Uint128(u128::MAX.into()))
      .unwrap()
      .to_json_string(),
    u128::MAX.to_string()
  );
  assert_eq!(
    jsonb_from_datum(Datum::Int128(i128::MIN.into()))
      .unwrap()
      .to_json_string(),
    i128::MIN.to_string()
  );
}

#[test]
fn embedded_scalar_jsonb_keeps_scalar_semantics() {
  let scalar = JsonbDoc::from_json_str("7").unwrap();
  let obj = jsonb_build_object(&[("n", Datum::Jsonb(scalar.as_ref()))]).unwrap();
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

  let array =
    jsonb_build_array(&[Datum::Jsonb(obj.as_ref()), Datum::Jsonb(scalar.as_ref())]).unwrap();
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

/// Joins already-encoded JSON tokens into one array document text.
fn array_text(text_li: impl IntoIterator<Item = impl AsRef<str>>) -> String {
  let mut out = String::from("[");
  for (idx, text) in text_li.into_iter().enumerate() {
    if idx != 0 {
      out.push(',');
    }
    out.push_str(text.as_ref());
  }
  out.push(']');
  out
}

fn jsonb(text: &str) -> JsonbDoc {
  JsonbDoc::from_json_str(text).unwrap()
}

#[test]
fn large_array_contains_indexed_number() {
  let mut left_li: Vec<String> = (0..300).map(|value| value.to_string()).collect();
  left_li.push("1e50000".to_owned());
  let left = jsonb(&array_text(left_li));

  let mut needle_li: Vec<String> = (0..18).map(|idx| (idx * 7).to_string()).collect();
  needle_li.push("1.0".to_owned());
  needle_li.push("10e49999".to_owned());
  // 301 * 20 exceeds 256, so the indexed branch handles the needle.
  assert!(left.as_ref().array_len().unwrap() * needle_li.len() > 256);
  assert!(
    left
      .as_ref()
      .contains(jsonb(&array_text(needle_li)).as_ref())
  );

  // A single absent scalar still takes the indexed branch (301 * 1 > 256).
  assert!(!left.as_ref().contains(jsonb("[1.5]").as_ref()));
  // Numbers and strings never match across kinds.
  assert!(!left.as_ref().contains(jsonb(r#"["1"]"#).as_ref()));
}

#[test]
fn large_array_contains_indexed_mixed_value() {
  let mut left_li: Vec<String> = (0..292).map(|value| value.to_string()).collect();
  left_li.extend(
    [
      r#""alpha""#,
      "true",
      "false",
      "null",
      r#"{"k":1}"#,
      "[1,2]",
      "1e50000",
      "1.0",
    ]
    .map(str::to_owned),
  );
  let left = jsonb(&array_text(left_li));

  let needle_li = [
    "0",
    "31",
    "287",
    "1.0",
    "10e49999",
    r#""alpha""#,
    "true",
    "false",
    "null",
    r#"{"k":1.0}"#,
    "[1,2]",
    "[1.0,2.0]",
    r#"{"k":1}"#,
    "6",
    "100",
    "150",
    "200",
    "291",
    "42",
    "84",
  ];
  // 300 * 20 exceeds 256, so the indexed branch handles the needle.
  assert!(left.as_ref().array_len().unwrap() * needle_li.len() > 256);
  assert!(
    left
      .as_ref()
      .contains(jsonb(&array_text(needle_li)).as_ref())
  );

  // A JSON string never matches JSON null or a number with the same spelling.
  assert!(!left.as_ref().contains(jsonb(r#"["null"]"#).as_ref()));
  assert!(!left.as_ref().contains(jsonb(r#"["1"]"#).as_ref()));
  // One absent element rejects the whole needle.
  assert!(!left.as_ref().contains(jsonb(r#"["alpha",9999]"#).as_ref()));
}
