//! Strict container validation for packed arrays, binary JSONB and numeric.

use std::str::FromStr;

use anydb_base::{
  Datum, Error, JsonbDoc, JsonbKind, JsonbRef, OwnedDatum, SqlArray, SqlArrayBuilder, SqlArrayRef,
  SqlDecimal, fixed_elem_width, is_text_like_elem, jsonb_strip_nulls,
};
use anydb_spi_type::SqlType;

/// Leading byte of an indexed binary JSONB document.
const JSONB_BIN_MAGIC: u8 = 0x01;

/// Binary header of a one-element array container.
const ARRAY_ONE_HEADER: u32 = (1_u32 << 30) | 1;

/// `JEntry` tag of a nested container.
const CONTAINER_TAG: u32 = 6_u32 << 29;

/// Builds `layer` nested JSON arrays around the `leaf` text.
fn nested_json_text(layer: usize, leaf: &str) -> String {
  let mut text = String::with_capacity(layer * 2 + leaf.len());
  text.push_str(&"[".repeat(layer));
  text.push_str(leaf);
  text.push_str(&"]".repeat(layer));
  text
}

/// Builds `layer` nested single-element array containers around a null scalar.
fn nested_jsonb_container(layer: usize) -> Vec<u8> {
  let mut container = Vec::new();
  container.extend_from_slice(&ARRAY_ONE_HEADER.to_le_bytes());
  container.extend_from_slice(&0_u32.to_le_bytes());
  for _ in 1..layer {
    let mut wrapped = Vec::with_capacity(container.len() + 8);
    wrapped.extend_from_slice(&ARRAY_ONE_HEADER.to_le_bytes());
    wrapped.extend_from_slice(&(CONTAINER_TAG | container.len() as u32).to_le_bytes());
    wrapped.extend_from_slice(&container);
    container = wrapped;
  }
  container
}

fn jsonb_doc(container: &[u8]) -> Vec<u8> {
  let mut raw = vec![JSONB_BIN_MAGIC];
  raw.extend_from_slice(container);
  raw
}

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
  let checked = SqlArrayRef::from_bytes(&fixed).expect("valid fixed array");
  assert_eq!(checked.get_i32(0), Some(7));

  let mut width_mismatch = array_buffer(2, 1, 3, SqlType::Int4.type_id(), 1);
  width_mismatch.extend_from_slice(&[1, 2, 3]);
  assert!(SqlArrayRef::from_bytes(&width_mismatch).is_none());

  let mut trailing = fixed.clone();
  trailing.push(0);
  assert!(SqlArrayRef::from_bytes(&trailing).is_none());
}

#[test]
fn array_reader_rejects_bad_offset_and_zero_dimension() {
  let mut valid_varlen = array_buffer(0, 1, 0, SqlType::Text.type_id(), 2);
  valid_varlen.extend_from_slice(&0_u32.to_le_bytes());
  valid_varlen.extend_from_slice(&1_u32.to_le_bytes());
  valid_varlen.extend_from_slice(&2_u32.to_le_bytes());
  valid_varlen.extend_from_slice(b"ab");
  let valid_ref = SqlArrayRef::from_bytes(&valid_varlen).expect("valid monotonic offsets");
  assert_eq!(valid_ref.len(), 2);
  assert_eq!(valid_ref.get_owned(0), Some(OwnedDatum::Text("a".into())));
  assert_eq!(valid_ref.get_owned(1), Some(OwnedDatum::Text("b".into())));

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
  assert_eq!(fixed_elem_width(SqlType::Int4), Some(4));
  assert_eq!(SqlType::from_type_id(u32::MAX), None);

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
fn array_reader_rejects_pseudo_and_array_element_type() {
  // Pseudo types and array type ids have no varlen element representation.
  for ty in [
    SqlType::Void,
    SqlType::Trigger,
    SqlType::Any,
    SqlType::AnyElement,
    SqlType::AnyArray,
    SqlType::Int4Array,
    SqlType::TextArray,
  ] {
    assert_eq!(fixed_elem_width(ty), None, "{ty:?}");
    assert!(!is_text_like_elem(ty), "{ty:?}");
    let mut raw = array_buffer(0, 0, 0, ty.type_id(), 0);
    raw.extend_from_slice(&0_u32.to_le_bytes());
    assert!(SqlArrayRef::from_bytes(&raw).is_none(), "{ty:?}");
  }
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
  assert!(matches!(
    builder.finish(),
    Err(Error::InvalidParameter("array element count mismatch"))
  ));
}

#[test]
fn array_text_parser_reject_out_of_range_field_and_dimension() {
  for bad_time in [b"{25:00:00}".as_slice(), b"{12:61:00}", b"{12:00:61}"] {
    assert!(matches!(
      SqlArray::parse_pg_text(SqlType::Time, bad_time),
      Err(Error::InvalidText("invalid time array element"))
    ));
  }
  assert!(matches!(
    SqlArray::parse_pg_text(SqlType::Int4, b"[1:2]={}"),
    Err(Error::InvalidText(
      "non-empty array bounds cannot describe an empty literal"
    ))
  ));
  assert!(matches!(
    SqlArray::parse_pg_text(SqlType::Int4, b"[1:1][1:1][1:1][1:1][1:1][1:1][1:1]={1}"),
    Err(Error::LimitExceeded("array exceeds maximum dimensionality"))
  ));
}

#[test]
fn jsonb_validation_rejects_bad_scalar_and_unsorted_key() {
  let valid_sorted = JsonbDoc::from_json_str(r#"{"b":null,"a":null}"#).expect("valid object");
  assert_eq!(valid_sorted.to_json_string(), r#"{"a":null,"b":null}"#);

  // Scalar container holding an int64 tag with a four-byte payload.
  let mut bad_int = Vec::new();
  bad_int.extend_from_slice(&((3_u32 << 30) | 1).to_le_bytes());
  bad_int.extend_from_slice(&((3_u32 << 29) | 4).to_le_bytes());
  bad_int.extend_from_slice(&[1, 2, 3, 4]);
  assert!(JsonbRef::from_bytes(&jsonb_doc(&bad_int)).is_none());

  // Null tag must carry an empty payload.
  let mut bad_null = Vec::new();
  bad_null.extend_from_slice(&((3_u32 << 30) | 1).to_le_bytes());
  bad_null.extend_from_slice(&(1_u32).to_le_bytes());
  bad_null.push(0);
  assert!(JsonbRef::from_bytes(&jsonb_doc(&bad_null)).is_none());

  // Object keys `b`, `a` are not in canonical `(length, bytes)` order.
  let mut unordered = Vec::new();
  unordered.extend_from_slice(&((2_u32 << 30) | 2).to_le_bytes());
  for value in [1_u32, 2, 2, 2] {
    unordered.extend_from_slice(&((5_u32 << 29) | value).to_le_bytes());
  }
  unordered.extend_from_slice(b"ba");
  assert!(JsonbRef::from_bytes(&jsonb_doc(&unordered)).is_none());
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
fn huge_exponent_compares_exactly_without_saturation() {
  // 20 and 21 nines both overflow `i64` but still fit `i128`.
  let twenty = JsonbDoc::from_json_str(&format!("1e{}", "9".repeat(20))).unwrap();
  let twenty_one = JsonbDoc::from_json_str(&format!("1e{}", "9".repeat(21))).unwrap();
  assert!(twenty_one > twenty);
  assert!(twenty < twenty_one);

  // 44 and 45 nines exceed `i128` and go through the canonical decimal digits.
  let forty_four = JsonbDoc::from_json_str(&format!("1e{}", "9".repeat(44))).unwrap();
  let forty_five = JsonbDoc::from_json_str(&format!("1e{}", "9".repeat(45))).unwrap();
  assert!(forty_five > forty_four);
  assert!(forty_four < forty_five);

  // A negative exponent reverses the order of the same magnitudes.
  let neg_twenty = JsonbDoc::from_json_str(&format!("1e-{}", "9".repeat(20))).unwrap();
  let neg_twenty_one = JsonbDoc::from_json_str(&format!("1e-{}", "9".repeat(21))).unwrap();
  assert!(neg_twenty > neg_twenty_one);
  assert!(neg_twenty_one < neg_twenty);
}

#[test]
fn huge_exponent_carry_and_borrow_stay_exact() {
  let pow37 = format!("1{}", "0".repeat(37));
  // `10^37 - 1` plus the single integer digit carries into `10^37`.
  let carry = JsonbDoc::from_json_str(&format!("1e{}", "9".repeat(37))).unwrap();
  let plain = JsonbDoc::from_json_str(&format!("0.1e{pow37}")).unwrap();
  assert_eq!(carry, plain);

  // `10^37` minus the two-digit fraction shift borrows below the threshold.
  let borrow = JsonbDoc::from_json_str(&format!("0.01e{pow37}")).unwrap();
  let shorter = JsonbDoc::from_json_str(&format!("1e{}8", "9".repeat(36))).unwrap();
  assert_eq!(borrow, shorter);
}

#[test]
fn jsonb_validation_rejects_excessive_nesting() {
  let valid_nested = jsonb_doc(&nested_jsonb_container(32));
  let valid_ref = JsonbRef::from_bytes(&valid_nested).expect("32 nested arrays must validate");
  assert_eq!(valid_ref.kind(), JsonbKind::Array);
  assert_eq!(valid_ref.array_len(), Some(1));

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
  let rounded = SqlDecimal::from_str("1.5").unwrap().round(i64::MAX);
  assert!(rounded.is_finite());
  assert!(rounded.to_string().len() < 20_000);

  let small_negative = SqlDecimal::from_str("-0.5").unwrap();
  assert_eq!(small_negative.to_u128_trunc(), Some(0));

  let wide_negative = SqlDecimal::from_str(&format!("-0.5{}", "0".repeat(48))).unwrap();
  assert!(!wide_negative.is_small());
  assert_eq!(wide_negative.to_u128_trunc(), Some(0));
}

#[test]
fn jsonb_document_renders_validated_binary_datum() {
  let doc = JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap();
  let mut out = String::new();
  anydb_base::write_datum_json(Datum::Jsonb(doc.as_ref()), &mut out).unwrap();
  assert_eq!(out, r#"{"a":1}"#);
}

#[test]
fn zero_with_huge_exponent_orders_between_negative_and_positive() {
  let zero = JsonbDoc::from_json_str("0e999999999999999999999").unwrap();
  let one = JsonbDoc::from_json_str("1e999999999999999999999").unwrap();
  let neg_one = JsonbDoc::from_json_str("-1e999999999999999999999").unwrap();
  assert!(zero < one);
  assert!(zero > neg_one);
}

#[test]
fn jsonb_nesting_at_limit_round_trip() {
  let deep_one = JsonbDoc::from_json_str(&nested_json_text(64, "1")).unwrap();
  let deep_two = JsonbDoc::from_json_str(&nested_json_text(64, "2")).unwrap();

  assert_eq!(
    JsonbRef::from_bytes(deep_one.as_bytes()),
    Some(deep_one.as_ref())
  );
  assert_eq!(
    jsonb_strip_nulls(deep_one.as_ref(), false).unwrap(),
    deep_one
  );

  assert_ne!(deep_one, deep_two);
  assert!(deep_one < deep_two);
  let reader = deep_one.as_ref();
  assert!(reader.contains(deep_one.as_ref()));
  assert!(!reader.contains(deep_two.as_ref()));
}

#[test]
fn jsonb_nesting_over_limit_is_rejected() {
  // Encoding refuses the 65th container level before any document exists.
  assert!(matches!(
    JsonbDoc::from_json_str(&nested_json_text(65, "1")),
    Err(Error::LimitExceeded("jsonb nesting exceeds 64 levels"))
  ));

  // Binary validation accepts 64 containers and rejects the 65th.
  let mut at_limit = vec![JSONB_BIN_MAGIC];
  at_limit.extend_from_slice(&nested_jsonb_container(64));
  let parsed = JsonbRef::from_bytes(&at_limit).expect("64 levels valid");
  assert_eq!(parsed.kind(), JsonbKind::Array);
  assert_eq!(parsed.array_len(), Some(1));

  let mut over_limit = vec![JSONB_BIN_MAGIC];
  over_limit.extend_from_slice(&nested_jsonb_container(65));
  assert!(JsonbRef::from_bytes(&over_limit).is_none());
}
