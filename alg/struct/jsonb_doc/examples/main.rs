use jsonb_doc::{
  JsonbDoc, JsonbError, JsonbKind, JsonbTag, build_array_with, build_object_with, jsonb_set,
};

fn main() -> Result<(), JsonbError> {
  let doc = JsonbDoc::from_json_str(
    r#"{"z": 2, "a": 1, "a": 10, "arr": [true, null, "hi", {"nested": 42}]}"#,
  )?;
  let view = doc.as_ref();
  assert_eq!(view.kind(), JsonbKind::Object);
  assert_eq!(view.object_len(), Some(3));
  assert_eq!(
    view
      .navigate_path(&["arr", "3", "nested"])
      .and_then(|v| v.as_i64()),
    Some(42)
  );

  let needle = JsonbDoc::from_json_str(r#"{"a": 10.0, "arr": [{"nested": 42}]}"#)?;
  assert!(view.contains(needle.as_ref()));

  let patch = JsonbDoc::from_json_str(r#""ok""#)?;
  let updated = jsonb_set(view, &["status"], patch.as_ref(), true)?;
  println!("updated={}", updated.to_json_string());

  let arr = build_array_with(3, |idx, out, _depth| {
    let val = i64::try_from(idx * 10).map_err(|_| JsonbError::CountOverflow)?;
    out.extend_from_slice(&val.to_le_bytes());
    Ok::<_, JsonbError>(JsonbTag::Int64)
  })?;
  println!("array={}", arr.to_json_string());

  let obj = build_object_with([("b", "two"), ("a", "one")], |val, out, _depth| {
    out.extend_from_slice(val.as_bytes());
    Ok::<_, JsonbError>(JsonbTag::String)
  })?;
  println!("object={}", obj.to_json_string());
  Ok(())
}
