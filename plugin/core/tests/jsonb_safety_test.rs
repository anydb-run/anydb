use anydb_plugin_core::{
  MAX_JSONB_DEPTH, SQLSTATE_DATA_EXCEPTION, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INVALID_TEXT_REPRESENTATION, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SqlArray, SqlArrayRef,
  err_sqlstate, jsonb_build_object, jsonb_from_json_str, try_jsonb_from_vec, try_jsonb_to_string,
  write_datum_json,
};
use anydb_spi_type::{Datum, DecimalRef, JsonbRef, OwnedDatum, OwnedJsonb, SqlType};

const COUNT_MASK: u32 = (1 << 30) - 1;
const OFF_MASK: u32 = (1 << 29) - 1;
const TAG_SHIFT: u32 = 29;
const KIND_ARRAY: u32 = 1;
const KIND_OBJECT: u32 = 2;
const KIND_SCALAR: u32 = 3;
const TAG_INT64: u32 = 3;
const TAG_NUMBER: u32 = 4;
const TAG_STRING: u32 = 5;
const TAG_CONTAINER: u32 = 6;

fn build_deep_array_json(depth: usize) -> String {
  let mut out = String::with_capacity(depth * 2);
  for _ in 0..depth {
    out.push('[');
  }
  for _ in 0..depth {
    out.push(']');
  }
  out
}

fn build_deep_object_json(depth: usize) -> String {
  let mut out = String::with_capacity(depth * 7);
  for _ in 0..depth {
    out.push_str("{\"a\":");
  }
  out.push_str("null");
  for _ in 0..depth {
    out.push('}');
  }
  out
}

fn build_deep_binary_container(depth: usize) -> Vec<u8> {
  // Innermost empty array `[0x01 << 30]` wrapped inside `depth - 1` outer single-element arrays.
  let mut inner = (KIND_ARRAY << 30).to_le_bytes().to_vec();
  for _ in 1..depth {
    let mut wrapped = Vec::with_capacity(8 + inner.len());
    let hdr = (KIND_ARRAY << 30) | 1;
    let entry_len = u32::try_from(inner.len()).unwrap_or(u32::MAX);
    let entry = (TAG_CONTAINER << TAG_SHIFT) | entry_len;
    wrapped.extend_from_slice(&hdr.to_le_bytes());
    wrapped.extend_from_slice(&entry.to_le_bytes());
    wrapped.extend_from_slice(&inner);
    inner = wrapped;
  }
  let mut doc = Vec::with_capacity(1 + inner.len());
  doc.push(0x01);
  doc.extend_from_slice(&inner);
  doc
}

fn parse_bin(raw: Vec<u8>) -> Option<OwnedJsonb> {
  try_jsonb_from_vec(raw).ok()
}

fn parse_bin_err_sqlstate(raw: Vec<u8>) -> Option<&'static str> {
  try_jsonb_from_vec(raw).err().map(|e| err_sqlstate(&e))
}

fn parse_doc(raw: &str) -> Option<OwnedJsonb> {
  jsonb_from_json_str(raw).ok()
}

fn parse_err_sqlstate(raw: &str) -> Option<&'static str> {
  jsonb_from_json_str(raw).err().map(|e| err_sqlstate(&e))
}

fn render_err_sqlstate(raw: &[u8]) -> Option<&'static str> {
  try_jsonb_to_string(JsonbRef::new(raw))
    .err()
    .map(|e| err_sqlstate(&e))
}

fn render_doc(raw: &[u8]) -> Option<String> {
  try_jsonb_to_string(JsonbRef::new(raw)).ok()
}

#[test]
fn r2l8_03_rejects_excessive_nesting_without_stack_overflow() {
  // Exact MAX_JSONB_DEPTH nested arrays and objects remain accepted.
  let ok_arr = build_deep_array_json(MAX_JSONB_DEPTH);
  let doc_arr = parse_doc(&ok_arr);
  assert!(doc_arr.is_some(), "depth 256 arrays should parse");
  if let Some(doc) = doc_arr {
    assert_eq!(render_doc(doc.as_view().as_bytes()), Some(ok_arr));
  }

  let ok_obj = build_deep_object_json(MAX_JSONB_DEPTH);
  let doc_obj = parse_doc(&ok_obj);
  assert!(doc_obj.is_some(), "depth 256 objects should parse");
  if let Some(doc) = doc_obj {
    assert_eq!(render_doc(doc.as_view().as_bytes()), Some(ok_obj));
  }

  // Depth > MAX_JSONB_DEPTH (including 1,000 and 10,000 nesting) fails cleanly with SQLSTATE_DATA_EXCEPTION.
  for bad_depth in [MAX_JSONB_DEPTH + 1, 1_000, 10_000] {
    let deep_arr = build_deep_array_json(bad_depth);
    assert_eq!(parse_err_sqlstate(&deep_arr), Some(SQLSTATE_DATA_EXCEPTION));

    let deep_obj = build_deep_object_json(bad_depth);
    assert_eq!(parse_err_sqlstate(&deep_obj), Some(SQLSTATE_DATA_EXCEPTION));
  }

  // Binary container nesting up to MAX_JSONB_DEPTH round-trips.
  let ok_bin = build_deep_binary_container(MAX_JSONB_DEPTH);
  let ok_bin_doc = parse_bin(ok_bin.clone());
  assert!(ok_bin_doc.is_some());
  assert_eq!(
    render_doc(&ok_bin),
    Some(build_deep_array_json(MAX_JSONB_DEPTH))
  );

  // Binary container nesting past MAX_JSONB_DEPTH is rejected by both try_jsonb_from_vec and try_jsonb_to_string.
  for bad_depth in [MAX_JSONB_DEPTH + 1, 1_000, 10_000] {
    let deep_bin = build_deep_binary_container(bad_depth);
    assert_eq!(
      parse_bin_err_sqlstate(deep_bin.clone()),
      Some(SQLSTATE_DATA_EXCEPTION)
    );
    assert_eq!(
      render_err_sqlstate(&deep_bin),
      Some(SQLSTATE_DATA_EXCEPTION)
    );
  }
}

#[test]
fn r2l8_03_object_dedup_key_order_and_roundtrip_consistency() {
  let parsed = parse_doc("{\"zz\": 1, \"a\": \"hi\\n\", \"zz\": 3, \"b\": true}");
  assert!(parsed.is_some(), "dedup object should parse");
  if let Some(parsed) = parsed {
    assert_eq!(
      render_doc(parsed.as_view().as_bytes()),
      Some(String::from("{\"a\":\"hi\\n\",\"b\":true,\"zz\":3}"))
    );
  }

  let built = jsonb_build_object(&[
    ("zz", Datum::Int8(1)),
    ("a", Datum::Bool(false)),
    ("zz", Datum::Int4(9)),
    ("mid", Datum::Null),
  ])
  .ok();
  assert!(built.is_some(), "build object should succeed");
  if let Some(built) = built {
    assert_eq!(
      render_doc(built.as_view().as_bytes()),
      Some(String::from("{\"a\":false,\"zz\":9,\"mid\":null}"))
    );
  }
}

#[test]
fn r2l8_03_valid_scalar_and_empty_containers_roundtrip() {
  let mut int_doc = vec![0x01];
  int_doc.extend_from_slice(&((KIND_SCALAR << 30) | 1).to_le_bytes());
  int_doc.extend_from_slice(&((TAG_INT64 << TAG_SHIFT) | 8).to_le_bytes());
  int_doc.extend_from_slice(&42_i64.to_le_bytes());
  assert!(parse_bin(int_doc.clone()).is_some());
  assert_eq!(render_doc(&int_doc), Some(String::from("42")));

  let mut empty_arr = vec![0x01];
  empty_arr.extend_from_slice(&(KIND_ARRAY << 30).to_le_bytes());
  assert!(parse_bin(empty_arr.clone()).is_some());
  assert_eq!(render_doc(&empty_arr), Some(String::from("[]")));

  let mut empty_obj = vec![0x01];
  empty_obj.extend_from_slice(&(KIND_OBJECT << 30).to_le_bytes());
  assert!(parse_bin(empty_obj.clone()).is_some());
  assert_eq!(render_doc(&empty_obj), Some(String::from("{}")));
}

#[test]
fn r2l8_03_rejects_malformed_containers_without_partial_output() {
  // Invalid magic byte.
  assert_eq!(
    parse_bin_err_sqlstate(vec![0x02, 0, 0, 0, 64]),
    Some(SQLSTATE_DATA_EXCEPTION)
  );

  // Truncated container header.
  assert_eq!(
    parse_bin_err_sqlstate(vec![0x01]),
    Some(SQLSTATE_DATA_EXCEPTION)
  );
  assert_eq!(render_err_sqlstate(&[0x01]), Some(SQLSTATE_DATA_EXCEPTION));

  // Object with unsorted keys (`"bb"` before `"a"`).
  let mut unsorted = vec![0x01];
  unsorted.extend_from_slice(&((KIND_OBJECT << 30) | 2).to_le_bytes());
  unsorted.extend_from_slice(&((TAG_STRING << TAG_SHIFT) | 2).to_le_bytes()); // "bb"
  unsorted.extend_from_slice(&((TAG_STRING << TAG_SHIFT) | 3).to_le_bytes()); // "a"
  unsorted.extend_from_slice(&3_u32.to_le_bytes()); // null
  unsorted.extend_from_slice(&3_u32.to_le_bytes()); // null
  unsorted.extend_from_slice(b"bba");
  assert_eq!(
    parse_bin_err_sqlstate(unsorted),
    Some(SQLSTATE_DATA_EXCEPTION)
  );

  // Object whose first key slot exceeds the final key slot offset.
  let mut key_beyond_zone = vec![0x01];
  key_beyond_zone.extend_from_slice(&((KIND_OBJECT << 30) | 2).to_le_bytes());
  key_beyond_zone.extend_from_slice(&((TAG_STRING << TAG_SHIFT) | 3).to_le_bytes());
  key_beyond_zone.extend_from_slice(&((TAG_STRING << TAG_SHIFT) | 2).to_le_bytes());
  key_beyond_zone.extend_from_slice(&3_u32.to_le_bytes());
  key_beyond_zone.extend_from_slice(&3_u32.to_le_bytes());
  key_beyond_zone.extend_from_slice(b"abc");
  assert_eq!(
    parse_bin_err_sqlstate(key_beyond_zone.clone()),
    Some(SQLSTATE_DATA_EXCEPTION)
  );
  assert_eq!(
    render_err_sqlstate(&key_beyond_zone),
    Some(SQLSTATE_DATA_EXCEPTION)
  );

  // Object key slot carrying a non-string tag.
  let mut bad_key_tag = vec![0x01];
  bad_key_tag.extend_from_slice(&((KIND_OBJECT << 30) | 1).to_le_bytes());
  bad_key_tag.extend_from_slice(&0_u32.to_le_bytes());
  bad_key_tag.extend_from_slice(&0_u32.to_le_bytes());
  assert_eq!(
    parse_bin_err_sqlstate(bad_key_tag.clone()),
    Some(SQLSTATE_DATA_EXCEPTION)
  );
  assert_eq!(
    render_err_sqlstate(&bad_key_tag),
    Some(SQLSTATE_DATA_EXCEPTION)
  );

  // Array with non-monotonic offsets (entry 0 ends at 3, entry 1 ends at 1).
  let mut non_mono = vec![0x01];
  non_mono.extend_from_slice(&((KIND_ARRAY << 30) | 2).to_le_bytes());
  non_mono.extend_from_slice(&((TAG_STRING << TAG_SHIFT) | 3).to_le_bytes());
  non_mono.extend_from_slice(&((TAG_STRING << TAG_SHIFT) | 1).to_le_bytes());
  non_mono.extend_from_slice(b"abc");
  assert_eq!(
    parse_bin_err_sqlstate(non_mono.clone()),
    Some(SQLSTATE_DATA_EXCEPTION)
  );
  assert_eq!(
    render_err_sqlstate(&non_mono),
    Some(SQLSTATE_DATA_EXCEPTION)
  );

  // Trailing bytes after empty object.
  let mut trailing = vec![0x01];
  trailing.extend_from_slice(&(KIND_OBJECT << 30).to_le_bytes());
  trailing.extend_from_slice(b"junk");
  assert_eq!(
    parse_bin_err_sqlstate(trailing.clone()),
    Some(SQLSTATE_DATA_EXCEPTION)
  );
  assert_eq!(
    render_err_sqlstate(&trailing),
    Some(SQLSTATE_DATA_EXCEPTION)
  );

  // Huge object count overflowing entry table calculation without panicking.
  let mut huge_count = vec![0x01];
  huge_count.extend_from_slice(&((KIND_OBJECT << 30) | COUNT_MASK).to_le_bytes());
  assert_eq!(
    parse_bin_err_sqlstate(huge_count.clone()),
    Some(SQLSTATE_DATA_EXCEPTION)
  );
  assert_eq!(
    render_err_sqlstate(&huge_count),
    Some(SQLSTATE_DATA_EXCEPTION)
  );

  // Huge array count at the 30-bit ceiling rejecting the truncated entry table.
  let mut huge_array = vec![0x01];
  huge_array.extend_from_slice(&((KIND_ARRAY << 30) | COUNT_MASK).to_le_bytes());
  assert_eq!(
    parse_bin_err_sqlstate(huge_array.clone()),
    Some(SQLSTATE_DATA_EXCEPTION)
  );
  assert_eq!(
    render_err_sqlstate(&huge_array),
    Some(SQLSTATE_DATA_EXCEPTION)
  );

  // Scalar wrapper whose payload end hits the 29-bit offset ceiling.
  let mut scalar_overflow = vec![0x01];
  scalar_overflow.extend_from_slice(&((KIND_SCALAR << 30) | 1).to_le_bytes());
  scalar_overflow.extend_from_slice(&((TAG_STRING << TAG_SHIFT) | OFF_MASK).to_le_bytes());
  scalar_overflow.extend_from_slice(b"abc");
  assert_eq!(
    parse_bin_err_sqlstate(scalar_overflow.clone()),
    Some(SQLSTATE_DATA_EXCEPTION)
  );
  assert_eq!(
    render_err_sqlstate(&scalar_overflow),
    Some(SQLSTATE_DATA_EXCEPTION)
  );

  // Scalar int64 payload with a short length.
  let mut short_int = vec![0x01];
  short_int.extend_from_slice(&((KIND_SCALAR << 30) | 1).to_le_bytes());
  short_int.extend_from_slice(&((TAG_INT64 << TAG_SHIFT) | 4).to_le_bytes());
  short_int.extend_from_slice(&[1, 2, 3, 4]);
  assert_eq!(
    parse_bin_err_sqlstate(short_int.clone()),
    Some(SQLSTATE_DATA_EXCEPTION)
  );
  assert_eq!(
    render_err_sqlstate(&short_int),
    Some(SQLSTATE_DATA_EXCEPTION)
  );

  // Array element carrying invalid UTF-8 bytes.
  let mut bad_utf8 = vec![0x01];
  bad_utf8.extend_from_slice(&((KIND_ARRAY << 30) | 1).to_le_bytes());
  bad_utf8.extend_from_slice(&((TAG_STRING << TAG_SHIFT) | 2).to_le_bytes());
  bad_utf8.extend_from_slice(&[0xff, 0xfe]);
  assert_eq!(
    parse_bin_err_sqlstate(bad_utf8.clone()),
    Some(SQLSTATE_DATA_EXCEPTION)
  );
  assert_eq!(
    render_err_sqlstate(&bad_utf8),
    Some(SQLSTATE_DATA_EXCEPTION)
  );
}

fn scalar_number_doc(payload: &[u8]) -> Vec<u8> {
  let mut doc = vec![0x01];
  doc.extend_from_slice(&((KIND_SCALAR << 30) | 1).to_le_bytes());
  let entry_len = u32::try_from(payload.len()).unwrap_or(u32::MAX);
  doc.extend_from_slice(&((TAG_NUMBER << TAG_SHIFT) | entry_len).to_le_bytes());
  doc.extend_from_slice(payload);
  doc
}

#[test]
fn r2l8_03_rejects_malformed_number_payloads_and_text() {
  for bad in [&b"NaN"[..], b"inf", b"+1", b"01", b"1.", b".5"] {
    let doc = scalar_number_doc(bad);
    assert_eq!(
      parse_bin_err_sqlstate(doc.clone()),
      Some(SQLSTATE_DATA_EXCEPTION)
    );
    assert_eq!(render_err_sqlstate(&doc), Some(SQLSTATE_DATA_EXCEPTION));
  }

  for good in [&b"0"[..], b"-0", b"42", b"1.5", b"-2.25e+10", b"3E-4"] {
    let doc = scalar_number_doc(good);
    assert!(parse_bin(doc.clone()).is_some());
    assert_eq!(render_doc(&doc), String::from_utf8(good.to_vec()).ok());
  }

  for bad_text in ["01", "+1", "1.", ".5"] {
    assert_eq!(parse_err_sqlstate(bad_text), Some(SQLSTATE_DATA_EXCEPTION));
  }
  for good_text in ["0", "-0", "42", "1.5", "-2.25e+10", "3E-4"] {
    assert!(parse_doc(good_text).is_some());
  }
}

#[test]
fn gv7_33_array_text_preserves_utf8_and_enforces_depth_and_shape() {
  let utf8_arr = SqlArray::from_text(SqlType::Text, "{\"中\", \"αβ\"}")
    .expect("quoted multi-byte UTF-8 array elements must decode cleanly");
  let view = SqlArrayRef::from_ref(utf8_arr.as_view()).expect("array view");
  assert_eq!(view.get_owned(0), Some(OwnedDatum::Text("中".into())));
  assert_eq!(view.get_owned(1), Some(OwnedDatum::Text("αβ".into())));

  let deep_err = SqlArray::from_text(SqlType::Int4, "{{{{{{{1}}}}}}}")
    .expect_err("nesting beyond MAX_ARRAY_DIM (6) must fail");
  assert_eq!(err_sqlstate(&deep_err), SQLSTATE_PROGRAM_LIMIT_EXCEEDED);

  let mixed_err = SqlArray::from_text(SqlType::Int4, "{{1}, 2}")
    .expect_err("mixed subarray and scalar elements must fail");
  assert_eq!(
    err_sqlstate(&mixed_err),
    SQLSTATE_INVALID_TEXT_REPRESENTATION
  );
}

#[test]
fn gv7_72_write_datum_json_avoids_debug_exposure() {
  let mut out = String::new();
  write_datum_json(Datum::Bytea(&[0xde, 0xad, 0xbe, 0xef]), &mut out)
    .expect("bytea renders as escaped pg hex");
  assert_eq!(out, "\"\\\\xdeadbeef\"");

  out.clear();
  write_datum_json(Datum::Date(0), &mut out).expect("date renders as ISO text");
  assert_eq!(out, "\"1970-01-01\"");

  let err = write_datum_json(Datum::Numeric(DecimalRef::new(&[1, 2, 3])), &mut out)
    .expect_err("opaque numeric without formatter must return explicit error");
  assert_eq!(err_sqlstate(&err), SQLSTATE_FEATURE_NOT_SUPPORTED);
}
