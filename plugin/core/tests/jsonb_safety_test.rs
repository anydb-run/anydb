use anydb_plugin_core::{
  err_sqlstate,
  jsonb::{
    MAX_JSONB_DEPTH, jsonb_build_object, jsonb_from_json_str, jsonb_from_vec, jsonb_to_string,
    try_jsonb_to_string,
  },
  sqlstate::SQLSTATE_DATA_EXCEPTION,
};
use anydb_spi_type::{Datum, JsonbRef};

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
  let mut inner = (1_u32 << 30).to_le_bytes().to_vec();
  for _ in 1..depth {
    let mut wrapped = Vec::with_capacity(8 + inner.len());
    let hdr = (1_u32 << 30) | 1;
    let entry = (6_u32 << 29) | (inner.len() as u32);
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

#[test]
fn r2l8_03_rejects_excessive_nesting_without_stack_overflow() {
  // Exact MAX_JSONB_DEPTH nested arrays and objects remain accepted.
  let ok_arr = build_deep_array_json(MAX_JSONB_DEPTH);
  let doc_arr = jsonb_from_json_str(&ok_arr).expect("depth 256 arrays should succeed");
  assert_eq!(try_jsonb_to_string(doc_arr.as_view()).unwrap(), ok_arr);

  let ok_obj = build_deep_object_json(MAX_JSONB_DEPTH);
  let doc_obj = jsonb_from_json_str(&ok_obj).expect("depth 256 objects should succeed");
  assert_eq!(try_jsonb_to_string(doc_obj.as_view()).unwrap(), ok_obj);

  // Depth > MAX_JSONB_DEPTH (including 1,000 and 10,000 nesting) fails cleanly with SQLSTATE_DATA_EXCEPTION.
  for bad_depth in [MAX_JSONB_DEPTH + 1, 1_000, 10_000] {
    let deep_arr = build_deep_array_json(bad_depth);
    let err = jsonb_from_json_str(&deep_arr).unwrap_err();
    assert_eq!(err_sqlstate(&err), SQLSTATE_DATA_EXCEPTION);

    let deep_obj = build_deep_object_json(bad_depth);
    let err_obj = jsonb_from_json_str(&deep_obj).unwrap_err();
    assert_eq!(err_sqlstate(&err_obj), SQLSTATE_DATA_EXCEPTION);
  }

  // Binary container nesting past MAX_JSONB_DEPTH is rejected by both jsonb_from_vec and try_jsonb_to_string.
  let deep_bin = build_deep_binary_container(MAX_JSONB_DEPTH + 2);
  assert!(jsonb_from_vec(deep_bin.clone()).is_none());
  let doc_ref = JsonbRef::new(&deep_bin);
  let err = try_jsonb_to_string(doc_ref).unwrap_err();
  assert_eq!(err_sqlstate(&err), SQLSTATE_DATA_EXCEPTION);
  assert_eq!(jsonb_to_string(doc_ref), "");
}

#[test]
fn r2l8_03_object_dedup_key_order_and_roundtrip_consistency() {
  let parsed = jsonb_from_json_str("{\"zz\": 1, \"a\": \"hi\\n\", \"zz\": 3, \"b\": true}")
    .expect("dedup object");
  assert_eq!(
    try_jsonb_to_string(parsed.as_view()).unwrap(),
    "{\"a\":\"hi\\n\",\"b\":true,\"zz\":3}"
  );

  let built = jsonb_build_object(&[
    ("zz", Datum::Int8(1)),
    ("a", Datum::Bool(false)),
    ("zz", Datum::Int4(9)),
    ("mid", Datum::Null),
  ])
  .expect("build object");
  assert_eq!(
    try_jsonb_to_string(built.as_view()).unwrap(),
    "{\"a\":false,\"zz\":9,\"mid\":null}"
  );
}

#[test]
fn r2l8_03_rejects_malformed_containers_without_partial_output() {
  // Invalid magic byte.
  assert!(jsonb_from_vec(vec![0x02, 0, 0, 0, 64]).is_none());

  // Object with unsorted keys (`"bb"` before `"a"`).
  let mut unsorted = vec![0x01];
  unsorted.extend_from_slice(&((2_u32 << 30) | 2).to_le_bytes());
  unsorted.extend_from_slice(&((5_u32 << 29) | 2).to_le_bytes()); // "bb"
  unsorted.extend_from_slice(&((5_u32 << 29) | 3).to_le_bytes()); // "a"
  unsorted.extend_from_slice(&3_u32.to_le_bytes()); // null
  unsorted.extend_from_slice(&3_u32.to_le_bytes()); // null
  unsorted.extend_from_slice(b"bba");
  assert!(jsonb_from_vec(unsorted).is_none());

  // Array with non-monotonic offsets (entry 0 ends at 3, entry 1 ends at 1).
  let mut non_mono = vec![0x01];
  non_mono.extend_from_slice(&((1_u32 << 30) | 2).to_le_bytes());
  non_mono.extend_from_slice(&((5_u32 << 29) | 3).to_le_bytes());
  non_mono.extend_from_slice(&((5_u32 << 29) | 1).to_le_bytes());
  non_mono.extend_from_slice(b"abc");
  assert!(jsonb_from_vec(non_mono.clone()).is_none());
  let view = JsonbRef::new(&non_mono);
  let err = try_jsonb_to_string(view).unwrap_err();
  assert_eq!(err_sqlstate(&err), SQLSTATE_DATA_EXCEPTION);
  assert_eq!(jsonb_to_string(view), "");

  // Trailing bytes after empty object.
  let mut trailing = vec![0x01];
  trailing.extend_from_slice(&(2_u32 << 30).to_le_bytes());
  trailing.extend_from_slice(b"junk");
  assert!(jsonb_from_vec(trailing).is_none());

  // Huge count overflowing entry table calculation without panicking.
  let mut huge_count = vec![0x01];
  huge_count.extend_from_slice(&((2_u32 << 30) | ((1_u32 << 30) - 1)).to_le_bytes());
  assert!(jsonb_from_vec(huge_count.clone()).is_none());
  let huge_ref = JsonbRef::new(&huge_count);
  assert_eq!(
    err_sqlstate(&try_jsonb_to_string(huge_ref).unwrap_err()),
    SQLSTATE_DATA_EXCEPTION
  );
}
