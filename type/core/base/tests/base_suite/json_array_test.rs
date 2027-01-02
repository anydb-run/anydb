use anydb_base::{
  Datum, JsonbDoc, JsonbKind, JsonbRef, MICRO_PER_DAY, OwnedDatum, SqlArray, SqlArrayRef,
  jsonb_from_datum,
};
use anydb_spi_type::SqlType;

#[test]
fn indexed_jsonb_round_trip_lookup_and_contains() {
  let raw = br#"{"z": 2, "a": 1, "a": 10, "arr": [true, null, "hi", {"nested": 42}]}"#;
  let doc = JsonbDoc::from_json_bytes(raw).unwrap();
  assert_eq!(JsonbRef::from_bytes(doc.as_bytes()), Some(doc.as_ref()));
  let jb: JsonbRef<'_> = doc.as_ref();
  assert_eq!(jb.kind(), JsonbKind::Object);
  assert_eq!(jb.object_len(), Some(3));
  // Duplicate key `"a"` keeps last occurrence (`10`).
  assert_eq!(jb.navigate_path(&["a"]).and_then(|v| v.as_i64()), Some(10));
  assert_eq!(jb.navigate_path(&["z"]).and_then(|v| v.as_i64()), Some(2));
  assert!(jb.exists_key("arr"));
  assert!(!jb.exists_key("missing"));

  let arr = jb
    .navigate_path(&["arr"])
    .and_then(|v| v.as_container())
    .unwrap();
  assert_eq!(arr.kind(), JsonbKind::Array);
  assert_eq!(arr.array_len(), Some(4));
  assert_eq!(arr.get_index(-1).unwrap().kind(), JsonbKind::Object);
  assert_eq!(
    jb.navigate_path(&["arr", "3", "nested"])
      .and_then(|v| v.as_i64()),
    Some(42)
  );
  assert_eq!(
    jb.navigate_path(&["arr", "2"]).and_then(|v| v.as_str()),
    Some("hi")
  );

  // Numerical equality 10 == 10.0 in `@>`.
  let needle = JsonbDoc::from_json_str(r#"{"a": 10.0, "arr": [{"nested": 42}]}"#).unwrap();
  assert!(jb.contains(needle.as_ref()));

  let wrong = JsonbDoc::from_json_str(r#"{"a": 99}"#).unwrap();
  assert!(!jb.contains(wrong.as_ref()));
}

#[test]
fn packed_array_int4_and_text_with_null() {
  let i_arr = SqlArray::from_owned_slice(
    SqlType::Int4,
    &[
      OwnedDatum::Int4(10),
      OwnedDatum::Null,
      OwnedDatum::Int4(30),
      OwnedDatum::Int4(20),
    ],
  )
  .unwrap();
  let iref = i_arr.as_ref();
  // Fixed-width arrays carry the `FLAG_FIXED` bit in the header.
  assert_eq!(iref.as_bytes()[0] & 2, 2);
  assert!(iref.has_null());
  assert_eq!(iref.len(), 4);
  assert_eq!(iref.get_i32(0), Some(10));
  assert_eq!(iref.get_i32(1), None);
  assert_eq!(iref.get_i32(2), Some(30));
  assert_eq!(iref.get_owned(0), Some(OwnedDatum::Int4(10)));
  assert_eq!(iref.get_owned(1), Some(OwnedDatum::Null));
  assert_eq!(iref.get_owned(99), None);

  assert_eq!(iref.any_eq(Datum::Int4(30)), Some(true));
  assert_eq!(iref.any_eq(Datum::Int4(99)), None); // NULL present -> SQL unknown
  assert_eq!(iref.raw_elem_slice(1), None);
  assert_eq!(iref.get_i32(3), Some(20));

  let sub_present = SqlArray::from_i32_slice(&[30, 10]).unwrap();
  let sub_null = SqlArray::from_owned_slice(SqlType::Int4, &[OwnedDatum::Null]).unwrap();
  assert!(iref.contains(sub_present.as_ref()));
  assert!(!iref.contains(sub_null.as_ref()));
  assert!(iref.overlaps(SqlArray::from_i32_slice(&[99, 20]).unwrap().as_ref()));

  let t_arr = SqlArray::from_owned_slice(
    SqlType::Text,
    &[
      OwnedDatum::Text("".into()),
      OwnedDatum::Text("NULL".into()),
      OwnedDatum::Null,
      OwnedDatum::Text("a,b\"c\\d".into()),
    ],
  )
  .unwrap();
  let lit = t_arr.to_string();
  assert_eq!(lit, r#"{"","NULL",NULL,"a,b\"c\\d"}"#);
  let reparsed = SqlArray::parse_pg_text(SqlType::Text, lit.as_bytes()).unwrap();
  assert_eq!(t_arr, reparsed);
  assert_eq!(reparsed.as_ref().get_str(0), Some(""));
  assert_eq!(reparsed.as_ref().get_str(1), Some("NULL"));
  assert!(reparsed.as_ref().is_null(2));
  assert_eq!(reparsed.as_ref().get_str(3), Some(r#"a,b"c\d"#));

  // Verify copy validation.
  let checked = SqlArrayRef::from_bytes(reparsed.as_bytes()).unwrap();
  assert_eq!(checked.len(), 4);
}

#[test]
fn jsonb_nested_array_containment_and_ordering() {
  // Nested array requires structural wrapping on the RHS, matching PostgreSQL `@>`.
  let nested = JsonbDoc::from_json_str("[[1, 2]]").unwrap();
  let flat_sub = JsonbDoc::from_json_str("[1]").unwrap();
  let wrapped_sub = JsonbDoc::from_json_str("[[1]]").unwrap();
  let scalar_one = JsonbDoc::from_json_str("1").unwrap();
  assert!(!nested.as_ref().contains(flat_sub.as_ref()));
  assert!(!nested.as_ref().contains(scalar_one.as_ref()));
  assert!(nested.as_ref().contains(wrapped_sub.as_ref()));

  // Numeric equivalence inside ordering/equality (`1 == 1.0`, `null < string < number < bool < nonempty array < object`).
  let one_int = JsonbDoc::from_json_str(r#"{"a": 1}"#).unwrap();
  let one_dec = JsonbDoc::from_json_str(r#"{"a": 1.0}"#).unwrap();
  assert_eq!(one_int.as_ref(), one_dec.as_ref());

  let arr = JsonbDoc::from_json_str("[1]").unwrap();
  assert!(one_int.as_ref() > arr.as_ref());
  assert!(scalar_one.as_ref() < arr.as_ref());
}

fn canonical_key(text: &str) -> Vec<u8> {
  let doc = JsonbDoc::from_json_str(text).expect("jsonb document");
  let mut out = Vec::new();
  doc.as_ref().write_canonical_key(&mut out);
  out
}

#[test]
fn jsonb_canonical_key_matches_comparison_equality() {
  // Every pair compares equal under JSONB ordering and must share one key.
  let equal_pair_li = [
    ("1", "1.0"),
    ("1.00", "1"),
    ("-0", "0"),
    ("-0.0", "0.00"),
    ("1e999999", "10e999998"),
    (
      r#"[1, {"a": 1.0, "b": [2]}]"#,
      r#"[1.00, {"b": [2.0], "a": 1}]"#,
    ),
    (r#"{"x": -0, "y": [1e2]}"#, r#"{"y": [100.0], "x": 0.0}"#),
  ];
  for (left, right) in equal_pair_li {
    let left_doc = JsonbDoc::from_json_str(left).expect("left document");
    let right_doc = JsonbDoc::from_json_str(right).expect("right document");
    assert_eq!(left_doc.as_ref(), right_doc.as_ref(), "{left} vs {right}");
    assert_eq!(
      canonical_key(left),
      canonical_key(right),
      "{left} vs {right}"
    );
  }

  // Numeric and textual forms must never share a key.
  let distinct_pair_li = [
    ("1", r#""1""#),
    ("true", r#""true""#),
    ("null", r#""null""#),
    (r#"{"a": 1}"#, r#"{"a": "1"}"#),
    ("[1]", "[1, 0]"),
    (r#"{"a": 1}"#, r#"{"a": 1, "b": null}"#),
  ];
  for (left, right) in distinct_pair_li {
    assert_ne!(
      canonical_key(left),
      canonical_key(right),
      "{left} vs {right}"
    );
  }
}

#[test]
fn jsonb_datum_and_mutation_edge_case() {
  use anydb_base::{SqlDecimal, jsonb_insert, jsonb_set};

  // Bytea must encode as single-backslash \x<hex> inside JSON string.
  let bytea_doc = jsonb_from_datum(Datum::Bytea(b"\xde\xad\xbe\xef")).unwrap();
  assert_eq!(bytea_doc.to_json_string(), r#""\\xdeadbeef""#);
  let mut text_out = Vec::new();
  assert!(
    bytea_doc
      .as_ref()
      .navigate_path(&[])
      .unwrap()
      .write_text(&mut text_out)
  );
  assert_eq!(text_out, b"\\xdeadbeef");

  // Non-finite floats and numerics are rejected instead of colliding with JSON text.
  assert!(matches!(
    jsonb_from_datum(Datum::Float8(f64::NAN)),
    Err(anydb_base::Error::NumericNotFinite)
  ));
  assert!(matches!(
    jsonb_from_datum(Datum::Float4(f32::INFINITY)),
    Err(anydb_base::Error::NumericNotFinite)
  ));
  assert!(matches!(
    jsonb_from_datum(Datum::Float8(f64::NEG_INFINITY)),
    Err(anydb_base::Error::NumericNotFinite)
  ));
  assert!(matches!(
    jsonb_from_datum(Datum::Numeric(&SqlDecimal::NaN)),
    Err(anydb_base::Error::NumericNotFinite)
  ));
  assert!(matches!(
    jsonb_from_datum(Datum::Numeric(&SqlDecimal::Infinity)),
    Err(anydb_base::Error::NumericNotFinite)
  ));

  // UTF-8 non-ASCII strings must not get mojibake-encoded.
  let utf8_doc = jsonb_from_datum(Datum::Text("你好é")).unwrap();
  assert_eq!(utf8_doc.to_json_string(), r#""你好é""#);

  // jsonb_set: empty path returns target unchanged; missing intermediate leaves unchanged.
  let obj = JsonbDoc::from_json_str(r#"{"a":1}"#).unwrap();
  let patch = JsonbDoc::from_json_str("2").unwrap();
  assert_eq!(
    jsonb_set(obj.as_ref(), &[], patch.as_ref(), true)
      .unwrap()
      .to_json_string(),
    r#"{"a":1}"#
  );
  assert_eq!(
    jsonb_set(obj.as_ref(), &["b", "c"], patch.as_ref(), true)
      .unwrap()
      .to_json_string(),
    r#"{"a":1}"#
  );

  // jsonb_set on final array with create_missing = true appends/prepends out-of-bounds.
  let arr = JsonbDoc::from_json_str("[10,20]").unwrap();
  assert_eq!(
    jsonb_set(arr.as_ref(), &["5"], patch.as_ref(), true)
      .unwrap()
      .to_json_string(),
    "[10,20,2]"
  );
  assert_eq!(
    jsonb_set(arr.as_ref(), &["-5"], patch.as_ref(), true)
      .unwrap()
      .to_json_string(),
    "[2,10,20]"
  );
  assert_eq!(
    jsonb_set(arr.as_ref(), &["5"], patch.as_ref(), false)
      .unwrap()
      .to_json_string(),
    "[10,20]"
  );

  // jsonb_insert rejects replacing an existing key and handles out-of-bounds array indices.
  let err = jsonb_insert(obj.as_ref(), &["a"], patch.as_ref(), false).unwrap_err();
  assert_eq!(err.sqlstate(), "22023");
  assert_eq!(
    jsonb_insert(arr.as_ref(), &["-5"], patch.as_ref(), true)
      .unwrap()
      .to_json_string(),
    "[2,10,20]"
  );
  assert_eq!(
    jsonb_insert(arr.as_ref(), &["2"], patch.as_ref(), true)
      .unwrap()
      .to_json_string(),
    "[10,20,2]"
  );
  assert_eq!(
    jsonb_insert(arr.as_ref(), &["2"], patch.as_ref(), false)
      .unwrap()
      .to_json_string(),
    "[10,20,2]"
  );
}

#[test]
fn jsonb_array_canonical_key_matches_huge_exponent() {
  let equal_li = [
    ("[0e999999]", "[0]"),
    ("[-0.0e999999]", "[0]"),
    ("[1e999999]", "[10e999998]"),
    (
      "[-1e99999999999999999999999999999999999999]",
      "[-10e99999999999999999999999999999999999998]",
    ),
  ];
  for (left, right) in equal_li {
    let (left_arr, right_arr) = (jsonb_array(&[left]), jsonb_array(&[right]));
    assert!(
      left_arr.as_ref().contains(right_arr.as_ref()),
      "{left} should contain {right}"
    );
    assert!(
      right_arr.as_ref().contains(left_arr.as_ref()),
      "{right} should contain {left}"
    );
    assert!(
      left_arr.as_ref().overlaps(right_arr.as_ref()),
      "{left} should overlap {right}"
    );
  }

  let one = jsonb_array(&["[1e999999]"]);
  let two = jsonb_array(&["[2e999999]"]);
  assert!(!one.as_ref().overlaps(two.as_ref()));
  assert!(!one.as_ref().contains(two.as_ref()));
}

fn jsonb_array(text_li: &[&str]) -> SqlArray {
  let item_li: Vec<OwnedDatum> = text_li
    .iter()
    .map(|text| OwnedDatum::Jsonb(JsonbDoc::from_json_str(text).unwrap()))
    .collect();
  SqlArray::from_owned_slice(SqlType::Jsonb, &item_li).unwrap()
}

#[test]
fn time_end_of_day_keeps_twenty_four_hour_text() {
  assert_eq!(
    jsonb_from_datum(Datum::Time(MICRO_PER_DAY))
      .unwrap()
      .to_json_string(),
    r#""24:00:00""#
  );
  assert_eq!(
    jsonb_from_datum(Datum::TimeTz(MICRO_PER_DAY, 0))
      .unwrap()
      .to_json_string(),
    r#""24:00:00+00:00""#
  );
  // Any value past the legal end of day wraps back into `[00:00:00, 24:00:00)`.
  assert_eq!(
    jsonb_from_datum(Datum::Time(MICRO_PER_DAY + 1))
      .unwrap()
      .to_json_string(),
    r#""00:00:00.000001""#
  );
}

#[test]
fn large_jsonb_array_containment_handles_scalars_decimals_and_containers() {
  let mut items = Vec::with_capacity(1_000);
  for i in 0..500 {
    items.push(format!(r#""k\"_{i}""#));
    items.push(i.to_string());
  }
  items.push("null".to_owned());
  items.push("true".to_owned());
  items.push(r#"{"a":1,"b":2}"#.to_owned());
  let left = JsonbDoc::from_json_str(&format!("[{}]", items.join(","))).unwrap();

  let hit = JsonbDoc::from_json_str(r#"["k\"_499", 499.00, null, true, {"a": 1}]"#).unwrap();
  assert!(left.as_ref().contains(hit.as_ref()));

  let miss_bool = JsonbDoc::from_json_str("[false]").unwrap();
  assert!(!left.as_ref().contains(miss_bool.as_ref()));

  let miss_num = JsonbDoc::from_json_str("[500]").unwrap();
  assert!(!left.as_ref().contains(miss_num.as_ref()));

  let miss_obj = JsonbDoc::from_json_str(r#"[{"a": 1, "c": 3}]"#).unwrap();
  assert!(!left.as_ref().contains(miss_obj.as_ref()));
}
