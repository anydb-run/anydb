use hipstr::LocalHipByt;
use jsonb_doc::{
  JsonbDoc, JsonbError, JsonbKind, JsonbRef, JsonbTag, build_array_with, build_object_with,
  build_scalar_with, write_array_with, write_embedded_jsonb, write_escaped_json_str,
};

#[test]
fn round_trip_lookup_navigation_and_containment() -> Result<(), JsonbError> {
  let raw = br#"{"z": 2, "a": 1, "a": 10, "arr": [true, null, "hi", {"nested": 42}]}"#;
  let doc = JsonbDoc::from_json_bytes(raw)?;
  assert_eq!(JsonbRef::from_bytes(doc.as_bytes()), Some(doc.as_ref()));

  let jb = doc.as_ref();
  assert_eq!(jb.kind(), JsonbKind::Object);
  assert_eq!(jb.object_len(), Some(3));
  assert_eq!(jb.navigate_path(&["a"]).and_then(|v| v.as_i64()), Some(10));
  assert_eq!(jb.navigate_path(&["z"]).and_then(|v| v.as_i64()), Some(2));
  assert!(jb.exists_key("arr"));
  assert!(!jb.exists_key("missing"));

  let Some(arr) = jb.navigate_path(&["arr"]).and_then(|v| v.as_container()) else {
    panic!("expected nested array container");
  };
  assert_eq!(arr.kind(), JsonbKind::Array);
  assert_eq!(arr.array_len(), Some(4));
  assert_eq!(arr.get_index(-1).map(|v| v.kind()), Some(JsonbKind::Object));
  assert_eq!(
    jb.navigate_path(&["arr", "3", "nested"])
      .and_then(|v| v.as_i64()),
    Some(42)
  );
  assert_eq!(
    jb.navigate_path(&["arr", "2"]).and_then(|v| v.as_str()),
    Some("hi")
  );

  let needle = JsonbDoc::from_json_str(r#"{"a": 10.0, "arr": [{"nested": 42}]}"#)?;
  assert!(jb.contains(needle.as_ref()));

  let wrong = JsonbDoc::from_json_str(r#"{"a": 99}"#)?;
  assert!(!jb.contains(wrong.as_ref()));

  let from_vec = JsonbDoc::from_vec(doc.as_bytes().to_vec())?;
  assert_eq!(from_vec, doc);
  let from_hip = JsonbDoc::from_raw_bytes(LocalHipByt::from(doc.as_bytes()))?;
  assert_eq!(from_hip, doc);
  assert_eq!(JsonbDoc::from_ref(&jb), doc);
  Ok(())
}

#[test]
fn scalar_and_value_extraction() -> Result<(), JsonbError> {
  let num_doc = JsonbDoc::from_json_str("123456")?;
  assert_eq!(num_doc.as_ref().kind(), JsonbKind::Number);
  assert_eq!(num_doc.as_ref().as_value().as_i64(), Some(123456));
  assert!(num_doc.as_ref().as_value().is_integer());
  assert_eq!(num_doc.to_json_string(), "123456");

  let dec_doc = JsonbDoc::from_json_str("3.25")?;
  assert_eq!(dec_doc.as_ref().kind(), JsonbKind::Number);
  assert!(!dec_doc.as_ref().as_value().is_integer());
  assert_eq!(dec_doc.as_ref().as_value().as_number_str(), Some("3.25"));

  let bool_doc = JsonbDoc::from_json_str("true")?;
  assert_eq!(bool_doc.as_ref().kind(), JsonbKind::Bool);
  assert_eq!(bool_doc.as_ref().as_value().as_bool(), Some(true));

  let null_doc = JsonbDoc::from_json_str("null")?;
  assert_eq!(null_doc.as_ref().kind(), JsonbKind::Null);
  assert!(null_doc.as_ref().as_value().is_null());
  let mut text_out = Vec::new();
  assert!(!null_doc.as_ref().as_value().write_text(&mut text_out)?);

  let str_doc = JsonbDoc::from_json_str(r#""你好\né""#)?;
  assert_eq!(str_doc.as_ref().kind(), JsonbKind::String);
  assert_eq!(str_doc.as_ref().as_value().as_str(), Some("你好\né"));
  assert!(str_doc.as_ref().as_value().write_text(&mut text_out)?);
  assert_eq!(text_out, "你好\né".as_bytes());

  let mut escaped = String::new();
  write_escaped_json_str("a\x01\n\"\\", &mut escaped);
  assert_eq!(escaped, r#""a\u0001\n\"\\""#);
  Ok(())
}

#[test]
fn generic_builders_and_embedded_jsonb() -> Result<(), JsonbError> {
  let scalar = build_scalar_with(|out| {
    out.extend_from_slice(&7_i64.to_le_bytes());
    Ok::<_, JsonbError>(JsonbTag::Int64)
  })?;
  assert_eq!(scalar.to_json_string(), "7");

  let nested_arr = JsonbDoc::from_json_str("[1, 2]")?;
  let obj = build_object_with(
    [
      ("k", Some(nested_arr.as_ref())),
      ("a", Some(scalar.as_ref())),
      ("a", None),
      ("bb", Some(scalar.as_ref())),
    ],
    |item, out, depth| match item {
      Some(view) => write_embedded_jsonb(view, out, depth),
      None => Ok(JsonbTag::Null),
    },
  )?;
  // Duplicate key `"a"` keeps last occurrence (`null`), keys ordered by `(len, bytes)`.
  assert_eq!(obj.to_json_string(), r#"{"a":null,"k":[1,2],"bb":7}"#);

  let matrix = build_array_with(2, |row, out, depth| {
    write_array_with(2, out, depth, |col, inner, _d| {
      let val = i64::try_from(row * 2 + col + 1).map_err(|_| JsonbError::CountOverflow)?;
      inner.extend_from_slice(&val.to_le_bytes());
      Ok::<_, JsonbError>(JsonbTag::Int64)
    })?;
    Ok::<_, JsonbError>(JsonbTag::Container)
  })?;
  assert_eq!(matrix.to_json_string(), "[[1,2],[3,4]]");
  Ok(())
}

#[test]
fn escaped_json_str_covers_backspace_formfeed_and_controls() {
  let mut escaped = String::new();
  write_escaped_json_str("a\x08b\x0cc\x01d\n\"\\", &mut escaped);
  assert_eq!(escaped, r#""a\bb\fc\u0001d\n\"\\""#);

  let mut bytes = Vec::new();
  jsonb_doc::write_escaped_json_bytes("\x08\x0c\x1f", &mut bytes);
  assert_eq!(bytes, br#""\b\f\u001f""#);
}
