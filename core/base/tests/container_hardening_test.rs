//! Strict container validation for packed arrays, binary JSONB and numeric.

use std::str::FromStr;

use anydb_base::{
  Datum, JSONB_BIN_MAGIC, JsonbDoc, JsonbRef, SqlArray, SqlArrayBuilder, SqlArrayRef, SqlDecimal,
  SqlType,
};

fn array_buffer(flag: u8, ndim: u8, width: u16, type_id: u32, len: u32) -> Vec<u8> {
  let mut raw = Vec::new();
  raw.push(flag);
  raw.push(ndim);
  raw.extend_from_slice(&width.to_le_bytes());
  raw.extend_from_slice(&type_id.to_le_bytes());
  raw.extend_from_slice(&len.to_le_bytes());
  raw
}

#[test]
fn array_reader_rejects_unknown_flag_and_mismatched_payload() {
  let mut unknown_flag = array_buffer(2, 1, 4, SqlType::Int4.type_id(), 0);
  unknown_flag[0] |= 0x80;
  assert!(SqlArrayRef::from_bytes(&unknown_flag).is_none());

  let mut fixed = array_buffer(2, 1, 4, SqlType::Int4.type_id(), 1);
  fixed.extend_from_slice(&7_i32.to_le_bytes());
  assert!(SqlArrayRef::from_bytes(&fixed).is_some());

  let mut width_mismatch = array_buffer(2, 1, 3, SqlType::Int4.type_id(), 1);
  width_mismatch.extend_from_slice(&[1, 2, 3]);
  assert!(SqlArrayRef::from_bytes(&width_mismatch).is_none());

  let mut trailing = fixed.clone();
  trailing.push(0);
  assert!(SqlArrayRef::from_bytes(&trailing).is_none());
}

#[test]
fn array_reader_rejects_bad_offset_and_zero_dimension() {
  let mut first_offset = array_buffer(0, 1, 0, SqlType::Text.type_id(), 1);
  first_offset.extend_from_slice(&1_u32.to_le_bytes());
  first_offset.extend_from_slice(&1_u32.to_le_bytes());
  first_offset.push(b'a');
  assert!(SqlArrayRef::from_bytes(&first_offset).is_none());

  let mut non_monotonic = array_buffer(0, 1, 0, SqlType::Text.type_id(), 2);
  non_monotonic.extend_from_slice(&0_u32.to_le_bytes());
  non_monotonic.extend_from_slice(&2_u32.to_le_bytes());
  non_monotonic.extend_from_slice(&1_u32.to_le_bytes());
  non_monotonic.extend_from_slice(b"ab");
  assert!(SqlArrayRef::from_bytes(&non_monotonic).is_none());

  let mut zero_dim = array_buffer(2 | 4, 1, 4, SqlType::Int4.type_id(), 0);
  zero_dim.extend_from_slice(&0_i32.to_le_bytes());
  zero_dim.extend_from_slice(&1_i32.to_le_bytes());
  assert!(SqlArrayRef::from_bytes(&zero_dim).is_none());
}

#[test]
fn array_reader_rejects_fixed_and_unknown_type_in_varlen_layout() {
  // A fixed-width type must not pass through the varlen branch.
  let mut fixed_as_varlen = array_buffer(0, 0, 0, SqlType::Int4.type_id(), 0);
  fixed_as_varlen.extend_from_slice(&0_u32.to_le_bytes());
  assert!(SqlArrayRef::from_bytes(&fixed_as_varlen).is_none());

  // An id outside the SqlType table is unknown, not an implicit bytea.
  let mut unknown_type = array_buffer(0, 0, 0, u32::MAX, 0);
  unknown_type.extend_from_slice(&0_u32.to_le_bytes());
  assert!(SqlArrayRef::from_bytes(&unknown_type).is_none());
}

#[test]
fn direct_jsonb_encoding_preserves_array_dimension() {
  let mut builder =
    SqlArrayBuilder::with_dim_li(SqlType::Int4, &[2, 2], &[1, 1], false, 0).unwrap();
  for value in 1_i32..=4 {
    builder.push_fixed_bytes(&value.to_le_bytes()).unwrap();
  }
  let array = builder.finish().unwrap();
  let doc = anydb_base::jsonb_from_datum(Datum::Array(array.as_ref())).unwrap();
  assert_eq!(doc.to_json_string(), "[[1,2],[3,4]]");
}

#[test]
fn builder_finish_detects_unwritten_slot() {
  let mut builder = SqlArrayBuilder::with_capacity(SqlType::Int4, 2, false, 0).unwrap();
  builder.push_fixed_bytes(&1_i32.to_le_bytes()).unwrap();
  assert!(builder.finish().is_err());
}

#[test]
fn array_text_parser_reject_out_of_range_field_and_dimension() {
  assert!(SqlArray::parse_pg_text(SqlType::Time, b"{25:00:00}").is_err());
  assert!(SqlArray::parse_pg_text(SqlType::Time, b"{12:61:00}").is_err());
  assert!(SqlArray::parse_pg_text(SqlType::Time, b"{12:00:61}").is_err());
  assert!(SqlArray::parse_pg_text(SqlType::Int4, b"[1:2]={}").is_err());
  assert!(
    SqlArray::parse_pg_text(SqlType::Int4, b"[1:1][1:1][1:1][1:1][1:1][1:1][1:1]={1}").is_err()
  );
}

#[test]
fn jsonb_validation_rejects_bad_scalar_and_unsorted_key() {
  // Scalar container holding an int64 tag with a four-byte payload.
  let mut bad_int = Vec::new();
  bad_int.extend_from_slice(&((3_u32 << 30) | 1).to_le_bytes());
  bad_int.extend_from_slice(&((3_u32 << 29) | 4).to_le_bytes());
  bad_int.extend_from_slice(&[1, 2, 3, 4]);
  assert!(JsonbRef::from_container(&bad_int).is_none());

  // Null tag must carry an empty payload.
  let mut bad_null = Vec::new();
  bad_null.extend_from_slice(&((3_u32 << 30) | 1).to_le_bytes());
  bad_null.extend_from_slice(&(1_u32).to_le_bytes());
  bad_null.push(0);
  assert!(JsonbRef::from_container(&bad_null).is_none());

  // Object keys `b`, `a` are not in canonical `(length, bytes)` order.
  let mut unordered = Vec::new();
  unordered.extend_from_slice(&((2_u32 << 30) | 2).to_le_bytes());
  for value in [1_u32, 2, 2, 2] {
    unordered.extend_from_slice(&((5_u32 << 29) | value).to_le_bytes());
  }
  unordered.extend_from_slice(b"ba");
  assert!(JsonbRef::from_container(&unordered).is_none());
}

#[test]
fn jsonb_number_ordering_falls_back_for_huge_exponent() {
  let huge = JsonbDoc::from_json_str("1e999999999999999999999").unwrap();
  let one = JsonbDoc::from_json_str("1").unwrap();
  assert!(huge > one);
  assert!(one < huge);
}

#[test]
fn huge_exponent_orders_the_mantissa_tail() {
  let longer = JsonbDoc::from_json_str("1.5001e99999999999999999999").unwrap();
  let shorter = JsonbDoc::from_json_str("1.5e99999999999999999999").unwrap();
  assert!(longer > shorter);
  assert!(shorter < longer);
  assert_eq!(
    JsonbDoc::from_json_str("1.5000e99999999999999999999").unwrap(),
    shorter
  );
}

#[test]
fn jsonb_validation_rejects_excessive_nesting() {
  let mut nested = Vec::new();
  nested.extend_from_slice(&((3_u32 << 30) | 1).to_le_bytes());
  nested.extend_from_slice(&0_u32.to_le_bytes());
  for _ in 0..70 {
    let mut wrapped = Vec::new();
    wrapped.extend_from_slice(&((1_u32 << 30) | 1).to_le_bytes());
    wrapped.extend_from_slice(&((6_u32 << 29) | nested.len() as u32).to_le_bytes());
    wrapped.extend_from_slice(&nested);
    nested = wrapped;
  }
  let mut raw = vec![JSONB_BIN_MAGIC];
  raw.extend_from_slice(&nested);
  assert!(JsonbRef::from_bytes(&raw).is_none());
}

#[test]
fn numeric_scale_is_clamped_and_negative_fraction_truncates_to_zero() {
  let rounded = SqlDecimal::from_str("1.5").unwrap().with_scale(i64::MAX);
  assert!(rounded.is_finite());
  assert!(rounded.to_string().len() < 20_000);

  let small_negative = SqlDecimal::from_str("-0.5").unwrap();
  assert_eq!(small_negative.to_u128_trunc(), Some(0));

  let wide_negative = SqlDecimal::from_str(&format!("-0.5{}", "0".repeat(48))).unwrap();
  assert!(!wide_negative.is_small());
  assert_eq!(wide_negative.to_u128_trunc(), Some(0));
}

#[test]
fn jsonb_document_reject_unvalidated_text_in_datum_json() {
  let doc = JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap();
  let mut out = String::new();
  anydb_base::write_datum_json(Datum::Jsonb(doc.as_bytes()), &mut out).unwrap();
  assert_eq!(out, r#"{"a":1}"#);

  let err = anydb_base::write_datum_json(Datum::Jsonb(br#"{"a":1}"#), &mut out);
  assert!(err.is_err());
}
