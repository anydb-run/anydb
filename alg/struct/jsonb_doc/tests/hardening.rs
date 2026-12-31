use jsonb_doc::{
  JSONB_BIN_MAGIC, JsonbDoc, JsonbError, JsonbKind, JsonbRef, JsonbTag, MAX_CONTAINER_COUNT,
  MAX_CONTAINER_PAYLOAD, MAX_JSON_DEPTH, build_array_with, build_array_with_depth,
  build_object_with_depth, encode_jentry, jsonb_strip_nulls_with_depth, render_raw_to_string,
  render_raw_to_string_with_depth, write_array_with, write_embedded_jsonb,
  write_embedded_jsonb_with_depth,
};

const KIND_SHIFT: u32 = 30;
const TAG_SHIFT: u32 = 29;
const KIND_ARRAY: u32 = 1;
const KIND_OBJECT: u32 = 2;
const KIND_SCALAR: u32 = 3;
const TAG_INT64: u32 = 3;
const TAG_NUMBER: u32 = 4;
const TAG_STRING: u32 = 5;
const TAG_CONTAINER: u32 = 6;

fn checked_u32(val: usize) -> u32 {
  let Ok(v) = u32::try_from(val) else {
    panic!("test length {val} exceeds u32");
  };
  v
}

fn build_deep_binary_array(levels: usize) -> Vec<u8> {
  let mut inner = Vec::new();
  inner.extend_from_slice(&(KIND_ARRAY << KIND_SHIFT).to_le_bytes());
  for _ in 1..levels {
    let mut outer = Vec::with_capacity(8 + inner.len());
    outer.extend_from_slice(&((KIND_ARRAY << KIND_SHIFT) | 1).to_le_bytes());
    let len_u32 = checked_u32(inner.len());
    outer.extend_from_slice(&((TAG_CONTAINER << TAG_SHIFT) | len_u32).to_le_bytes());
    outer.extend_from_slice(&inner);
    inner = outer;
  }
  let mut doc = Vec::with_capacity(1 + inner.len());
  doc.push(JSONB_BIN_MAGIC);
  doc.extend_from_slice(&inner);
  doc
}

fn scalar_container_block(value: i64) -> Vec<u8> {
  let mut block = Vec::with_capacity(16);
  block.extend_from_slice(&((KIND_SCALAR << KIND_SHIFT) | 1).to_le_bytes());
  block.extend_from_slice(&((TAG_INT64 << TAG_SHIFT) | 8).to_le_bytes());
  block.extend_from_slice(&value.to_le_bytes());
  block
}

fn number_scalar_doc(payload: &[u8]) -> Vec<u8> {
  let mut raw = vec![JSONB_BIN_MAGIC];
  raw.extend_from_slice(&((KIND_SCALAR << KIND_SHIFT) | 1).to_le_bytes());
  let len_u32 = checked_u32(payload.len());
  raw.extend_from_slice(&((TAG_NUMBER << TAG_SHIFT) | len_u32).to_le_bytes());
  raw.extend_from_slice(payload);
  raw
}

#[test]
fn depth_limit_rejects_deep_json_and_binary_without_stack_overflow() {
  let ok_64 = format!(
    "{}{}",
    "[".repeat(MAX_JSON_DEPTH),
    "]".repeat(MAX_JSON_DEPTH)
  );
  let doc_64 = match JsonbDoc::from_json_str(&ok_64) {
    Ok(doc) => doc,
    Err(err) => panic!("depth {MAX_JSON_DEPTH} should succeed: {err}"),
  };
  assert_eq!(doc_64.as_ref().depth(), MAX_JSON_DEPTH);

  let bad_65 = format!(
    "{}{}",
    "[".repeat(MAX_JSON_DEPTH + 1),
    "]".repeat(MAX_JSON_DEPTH + 1)
  );
  assert_eq!(
    JsonbDoc::from_json_str(&bad_65),
    Err(JsonbError::DepthExceeded)
  );

  for depth in [1_000_usize, 10_000_usize] {
    let deep_arr = format!("{}{}", "[".repeat(depth), "]".repeat(depth));
    assert_eq!(
      JsonbDoc::from_json_str(&deep_arr),
      Err(JsonbError::DepthExceeded)
    );

    let deep_obj = format!("{{\"a\":{}}}", "{\"a\":".repeat(depth - 1))
      .replace("{\"a\":}", "{\"a\":1}")
      + &"}".repeat(depth - 1);
    assert_eq!(
      JsonbDoc::from_json_str(&deep_obj),
      Err(JsonbError::DepthExceeded)
    );

    let deep_bin = build_deep_binary_array(depth);
    assert_eq!(
      JsonbRef::try_from_bytes(&deep_bin).unwrap_err(),
      JsonbError::DepthExceeded
    );
    assert_eq!(
      JsonbDoc::from_vec(deep_bin.clone()),
      Err(JsonbError::DepthExceeded)
    );
    assert_eq!(
      render_raw_to_string(&deep_bin),
      Err(JsonbError::DepthExceeded)
    );
  }
}

#[test]
fn embedded_jsonb_respects_remaining_depth() {
  let deep = format!(
    "{}{}",
    "[".repeat(MAX_JSON_DEPTH),
    "]".repeat(MAX_JSON_DEPTH)
  );
  let Ok(deep_doc) = JsonbDoc::from_json_str(&deep) else {
    panic!("depth {MAX_JSON_DEPTH} should build");
  };
  let err = build_array_with(1, |_, out, depth| {
    write_embedded_jsonb(deep_doc.as_ref(), out, depth)
  });
  assert_eq!(err, Err(JsonbError::DepthExceeded));

  let Ok(shallow) = JsonbDoc::from_json_str("[[1]]") else {
    panic!("shallow doc should build");
  };
  let Ok(wrapped) = build_array_with(1, |_, out, depth| {
    write_embedded_jsonb(shallow.as_ref(), out, depth)
  }) else {
    panic!("shallow embed should succeed");
  };
  assert_eq!(wrapped.to_json_string(), "[[[1]]]");
}

#[test]
fn count_and_offset_limits_reject_without_truncation() {
  let count_err = build_array_with(MAX_CONTAINER_COUNT + 1, |_, _, _| {
    Ok::<_, JsonbError>(JsonbTag::Null)
  });
  assert_eq!(count_err, Err(JsonbError::CountOverflow));

  let mut buf = Vec::new();
  let write_count_err = write_array_with(MAX_CONTAINER_COUNT + 1, &mut buf, 0, |_, _, _| {
    Ok::<_, JsonbError>(JsonbTag::Null)
  });
  assert_eq!(write_count_err, Err(JsonbError::CountOverflow));
  assert!(buf.is_empty());

  let Ok(max_entry) = encode_jentry(JsonbTag::String, MAX_CONTAINER_PAYLOAD) else {
    panic!("MAX_CONTAINER_PAYLOAD should encode cleanly");
  };
  assert_eq!(
    max_entry & (MAX_CONTAINER_PAYLOAD as u32),
    MAX_CONTAINER_PAYLOAD as u32
  );
  assert_eq!(
    encode_jentry(JsonbTag::String, MAX_CONTAINER_PAYLOAD + 1),
    Err(JsonbError::OffsetOverflow)
  );
  assert_eq!(
    encode_jentry(JsonbTag::Number, usize::MAX),
    Err(JsonbError::OffsetOverflow)
  );
}

#[test]
fn write_root_bin_ref_ignores_dirty_prefix_bytes() -> Result<(), JsonbError> {
  let doc = JsonbDoc::from_json_str("null")?;
  let dirty_prefix = [0xAA_u8, 0x01, 0x00, 0x00, 0x40, 0x01, 0x00, 0x00, 0xC0];
  let mut buf = dirty_prefix.to_vec();
  let view = doc.as_ref().as_value().write_root_bin_ref(&mut buf)?;
  assert_eq!(view.kind(), JsonbKind::Null);
  assert_eq!(view.depth(), 1);
  assert_eq!(view.try_to_json_string()?, "null");
  assert_eq!(&buf[..dirty_prefix.len()], &dirty_prefix);

  let nested = JsonbDoc::from_json_str(r#"{"k":[1,2]}"#)?;
  let Some(arr_val) = nested.as_ref().get_key("k") else {
    panic!("expected array value");
  };
  let nested_view = arr_val.write_root_bin_ref(&mut buf)?;
  assert_eq!(nested_view.kind(), JsonbKind::Array);
  assert_eq!(nested_view.depth(), 1);
  assert_eq!(nested_view.try_to_json_string()?, "[1,2]");
  assert_eq!(arr_val.to_doc()?.to_json_string(), "[1,2]");
  Ok(())
}

#[test]
fn deep_64_level_large_array_containment_handles_edge_depth() -> Result<(), JsonbError> {
  let prefix = "[".repeat(MAX_JSON_DEPTH);
  let suffix = "]".repeat(MAX_JSON_DEPTH);
  let nums_left: Vec<String> = (0..300).map(|i| i.to_string()).collect();
  let nums_right: Vec<String> = (0..10).map(|i| format!("{i}.0")).collect();
  let left = JsonbDoc::from_json_str(&format!("{prefix}{}{suffix}", nums_left.join(",")))?;
  let right = JsonbDoc::from_json_str(&format!("{prefix}{}{suffix}", nums_right.join(",")))?;
  let miss = JsonbDoc::from_json_str(&format!("{prefix}999{suffix}"))?;
  assert_eq!(left.as_ref().depth(), MAX_JSON_DEPTH);
  assert!(left.as_ref().contains(right.as_ref()));
  assert!(!left.as_ref().contains(miss.as_ref()));
  Ok(())
}

#[test]
fn binary_validation_rejects_corruption_with_exact_errors() {
  let Ok(doc) = JsonbDoc::from_json_str(r#"{"a":[1,2,3]}"#) else {
    panic!("valid json should build");
  };
  let raw = doc.as_bytes();
  assert_eq!(
    JsonbRef::try_from_bytes(&raw[..raw.len() - 1]).unwrap_err(),
    JsonbError::InvalidBinary("jentry offset out of bounds")
  );

  let mut trailing = raw.to_vec();
  trailing.push(0);
  assert_eq!(
    JsonbRef::try_from_bytes(&trailing).unwrap_err(),
    JsonbError::InvalidBinary("container length mismatch")
  );
  assert_eq!(
    render_raw_to_string(&trailing),
    Err(JsonbError::InvalidBinary("container length mismatch"))
  );

  // Nested scalar wrapper is malformed.
  let block = scalar_container_block(7);
  let mut nested_scalar = vec![JSONB_BIN_MAGIC];
  nested_scalar.extend_from_slice(&((KIND_ARRAY << KIND_SHIFT) | 1).to_le_bytes());
  let block_len = checked_u32(block.len());
  nested_scalar.extend_from_slice(&((TAG_CONTAINER << TAG_SHIFT) | block_len).to_le_bytes());
  nested_scalar.extend_from_slice(&block);
  assert_eq!(
    JsonbRef::try_from_bytes(&nested_scalar).unwrap_err(),
    JsonbError::InvalidBinary("invalid container kind or root scalar count")
  );
  assert_eq!(
    render_raw_to_string(&nested_scalar),
    Err(JsonbError::InvalidBinary(
      "invalid container kind or root scalar count"
    ))
  );

  // Unsorted object keys ("bb" before "a") must be rejected.
  let mut unsorted_obj = vec![JSONB_BIN_MAGIC];
  unsorted_obj.extend_from_slice(&((KIND_OBJECT << KIND_SHIFT) | 2).to_le_bytes());
  unsorted_obj.extend_from_slice(&((TAG_STRING << TAG_SHIFT) | 2).to_le_bytes());
  unsorted_obj.extend_from_slice(&((TAG_STRING << TAG_SHIFT) | 3).to_le_bytes());
  unsorted_obj.extend_from_slice(&((TAG_INT64 << TAG_SHIFT) | 11).to_le_bytes());
  unsorted_obj.extend_from_slice(&((TAG_INT64 << TAG_SHIFT) | 19).to_le_bytes());
  unsorted_obj.extend_from_slice(b"bba");
  unsorted_obj.extend_from_slice(&1_i64.to_le_bytes());
  unsorted_obj.extend_from_slice(&2_i64.to_le_bytes());
  assert_eq!(
    JsonbRef::try_from_bytes(&unsorted_obj).unwrap_err(),
    JsonbError::InvalidBinary("unsorted or duplicate object keys")
  );
  assert_eq!(
    render_raw_to_string(&unsorted_obj),
    Err(JsonbError::InvalidBinary(
      "unsorted or duplicate object keys"
    ))
  );

  // Invalid UTF-8 in string payload must be rejected cleanly.
  let mut bad_utf8 = vec![JSONB_BIN_MAGIC];
  bad_utf8.extend_from_slice(&((KIND_SCALAR << KIND_SHIFT) | 1).to_le_bytes());
  bad_utf8.extend_from_slice(&((TAG_STRING << TAG_SHIFT) | 2).to_le_bytes());
  bad_utf8.extend_from_slice(&[0xff, 0xfe]);
  assert_eq!(
    render_raw_to_string(&bad_utf8),
    Err(JsonbError::InvalidBinary("invalid utf-8 in string entry"))
  );
}

#[test]
fn number_scalar_requires_valid_json_token_and_rejects_raw_magic() {
  for valid in [b"0".as_slice(), b"-0", b"1.5e+10", b"12.25E-3"] {
    let raw = number_scalar_doc(valid);
    let Ok(parsed) = JsonbRef::try_from_bytes(&raw) else {
      panic!("valid number {valid:?} should validate");
    };
    assert_eq!(parsed.kind(), JsonbKind::Number);
  }
  for invalid in [b"01".as_slice(), b"+1", b"1 2", b"1.", b".5", b"1e", b"1e+"] {
    assert_eq!(
      JsonbRef::try_from_bytes(&number_scalar_doc(invalid)).unwrap_err(),
      JsonbError::InvalidBinary("invalid number token payload")
    );
  }

  // Client text starting with `JSONB_BIN_MAGIC` is never treated as binary.
  assert_eq!(
    JsonbDoc::from_json_bytes(b"\x01\x00\x00\x00\x40GARBAGE"),
    Err(JsonbError::InvalidText("invalid jsonb text document"))
  );
}

#[test]
fn configurable_max_depth_supports_256_and_rejects_257() -> Result<(), JsonbError> {
  const PLUGIN_DEPTH: usize = 256;

  let deep_arr = format!("{}{}", "[".repeat(PLUGIN_DEPTH), "]".repeat(PLUGIN_DEPTH));
  assert_eq!(
    JsonbDoc::from_json_str(&deep_arr),
    Err(JsonbError::DepthExceeded)
  );
  let doc_arr = JsonbDoc::from_json_str_with_depth(&deep_arr, PLUGIN_DEPTH)?;
  assert_eq!(doc_arr.as_ref().depth(), PLUGIN_DEPTH);
  assert_eq!(
    doc_arr.try_to_json_string_with_depth(PLUGIN_DEPTH)?,
    deep_arr
  );
  assert_eq!(doc_arr.try_to_json_string(), Err(JsonbError::DepthExceeded));

  let deep_obj = format!(
    "{}\"{}\"{}",
    "{\"a\":".repeat(PLUGIN_DEPTH),
    "hi\\uD83D\\uDE00",
    "}".repeat(PLUGIN_DEPTH)
  );
  let doc_obj = JsonbDoc::from_json_str_with_depth(&deep_obj, PLUGIN_DEPTH)?;
  assert_eq!(doc_obj.as_ref().depth(), PLUGIN_DEPTH);
  assert_eq!(
    doc_obj.try_to_json_string_with_depth(PLUGIN_DEPTH)?,
    format!(
      "{}\"hi😀\"{}",
      "{\"a\":".repeat(PLUGIN_DEPTH),
      "}".repeat(PLUGIN_DEPTH)
    )
  );
  assert_eq!(doc_obj, doc_obj.clone());

  let too_deep_arr = format!(
    "{}{}",
    "[".repeat(PLUGIN_DEPTH + 1),
    "]".repeat(PLUGIN_DEPTH + 1)
  );
  assert_eq!(
    JsonbDoc::from_json_str_with_depth(&too_deep_arr, PLUGIN_DEPTH),
    Err(JsonbError::DepthExceeded)
  );

  let ok_bin = build_deep_binary_array(PLUGIN_DEPTH);
  assert_eq!(
    render_raw_to_string_with_depth(&ok_bin, PLUGIN_DEPTH)?,
    deep_arr
  );
  assert!(JsonbDoc::from_vec_with_depth(ok_bin, PLUGIN_DEPTH).is_ok());

  let bad_bin = build_deep_binary_array(PLUGIN_DEPTH + 1);
  assert_eq!(
    JsonbRef::try_from_bytes_with_depth(&bad_bin, PLUGIN_DEPTH).unwrap_err(),
    JsonbError::DepthExceeded
  );
  assert_eq!(
    render_raw_to_string_with_depth(&bad_bin, PLUGIN_DEPTH),
    Err(JsonbError::DepthExceeded)
  );

  let stripped = jsonb_strip_nulls_with_depth(doc_arr.as_ref(), true, PLUGIN_DEPTH)?;
  assert_eq!(stripped.as_ref().depth(), PLUGIN_DEPTH);

  let wrapped_err = build_array_with_depth(1, PLUGIN_DEPTH, |_, out, depth| {
    write_embedded_jsonb_with_depth(doc_arr.as_ref(), out, depth, PLUGIN_DEPTH)
  });
  assert_eq!(wrapped_err, Err(JsonbError::DepthExceeded));

  let obj_256 =
    build_object_with_depth([("k", doc_obj.as_ref())], PLUGIN_DEPTH + 1, |v, out, d| {
      write_embedded_jsonb_with_depth(v, out, d, PLUGIN_DEPTH + 1)
    })?;
  assert_eq!(obj_256.as_ref().depth(), PLUGIN_DEPTH + 1);
  Ok(())
}
