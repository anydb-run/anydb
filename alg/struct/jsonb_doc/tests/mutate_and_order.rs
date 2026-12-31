use core::cmp::Ordering;

use jsonb_doc::{
  JsonbDoc, JsonbError, cmp_decimal_text, jsonb_insert, jsonb_set, jsonb_strip_nulls,
  write_canonical_decimal_text,
};

fn canonical_key(text: &str) -> Result<Vec<u8>, JsonbError> {
  let doc = JsonbDoc::from_json_str(text)?;
  let mut out = Vec::new();
  doc.as_ref().write_canonical_key(&mut out)?;
  Ok(out)
}

#[test]
fn ordering_and_canonical_key_equivalence() -> Result<(), JsonbError> {
  let equal_pair_li = [
    ("1", "1.0"),
    ("1.00", "1"),
    ("-0", "0"),
    ("-0.0", "0.00"),
    ("1e999999", "10e999998"),
    (
      "[-1e99999999999999999999999999999999999999]",
      "[-10e99999999999999999999999999999999999998]",
    ),
    (
      r#"[1, {"a": 1.0, "b": [2]}]"#,
      r#"[1.00, {"b": [2.0], "a": 1}]"#,
    ),
    (r#"{"x": -0, "y": [1e2]}"#, r#"{"y": [100.0], "x": 0.0}"#),
  ];
  for (left, right) in equal_pair_li {
    let left_doc = JsonbDoc::from_json_str(left)?;
    let right_doc = JsonbDoc::from_json_str(right)?;
    assert_eq!(left_doc, right_doc, "{left} vs {right}");
    assert_eq!(
      canonical_key(left)?,
      canonical_key(right)?,
      "{left} vs {right}"
    );
  }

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
      canonical_key(left)?,
      canonical_key(right)?,
      "{left} vs {right}"
    );
  }

  // Structural rank: root [] < null < string < number < bool < nonempty array < object.
  let ordered = [
    JsonbDoc::from_json_str("[]")?,
    JsonbDoc::from_json_str("null")?,
    JsonbDoc::from_json_str(r#""z""#)?,
    JsonbDoc::from_json_str("-1e50")?,
    JsonbDoc::from_json_str("100")?,
    JsonbDoc::from_json_str("false")?,
    JsonbDoc::from_json_str("true")?,
    JsonbDoc::from_json_str("[1]")?,
    JsonbDoc::from_json_str(r#"{"aa":1}"#)?,
    JsonbDoc::from_json_str(r#"{"b":1}"#)?,
  ];
  for pair in ordered.windows(2) {
    assert!(
      pair[0] < pair[1],
      "{} < {}",
      pair[0].to_json_string(),
      pair[1].to_json_string()
    );
  }
  assert!(JsonbDoc::from_json_str("[[]]")? > JsonbDoc::from_json_str("[null]")?);
  assert!(JsonbDoc::from_json_str(r#"{"a":[]}"#)? > JsonbDoc::from_json_str(r#"{"a":null}"#)?);

  assert_eq!(cmp_decimal_text(b"1.50", b"15e-1"), Ordering::Equal);
  assert_eq!(cmp_decimal_text(b"-10", b"-2"), Ordering::Less);
  assert_eq!(cmp_decimal_text(b"3.14", b"3.140000"), Ordering::Equal);

  // Zero mantissa returns immediately without scanning large exponent tokens.
  let huge_zero_exp = format!("0.00e{}", "9".repeat(65_536));
  assert_eq!(
    cmp_decimal_text(huge_zero_exp.as_bytes(), b"0"),
    Ordering::Equal
  );
  let mut canon = Vec::new();
  write_canonical_decimal_text(huge_zero_exp.as_bytes(), &mut canon);
  assert_eq!(canon, b"0e0");

  canon.clear();
  write_canonical_decimal_text(b"10e999998", &mut canon);
  assert_eq!(canon, b"1e999999");

  // High-precision > 64 significant digits fallback path remains exact.
  let long_a = format!("1.{}1", "0".repeat(70));
  let long_b = format!("1.{}2", "0".repeat(70));
  assert_eq!(
    cmp_decimal_text(long_a.as_bytes(), long_b.as_bytes()),
    Ordering::Less
  );
  Ok(())
}

#[test]
fn large_array_containment_indexed_branch() -> Result<(), JsonbError> {
  let mut left_li: Vec<String> = (0..300).map(|value| value.to_string()).collect();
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
  let left = JsonbDoc::from_json_str(&format!("[{}]", left_li.join(",")))?;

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
  let needle = JsonbDoc::from_json_str(&format!("[{}]", needle_li.join(",")))?;
  assert!(left.as_ref().contains(needle.as_ref()));

  let miss_str_null = JsonbDoc::from_json_str(r#"["null"]"#)?;
  assert!(!left.as_ref().contains(miss_str_null.as_ref()));
  let miss_str_num = JsonbDoc::from_json_str(r#"["1"]"#)?;
  assert!(!left.as_ref().contains(miss_str_num.as_ref()));
  let miss_val = JsonbDoc::from_json_str(r#"["alpha",9999]"#)?;
  assert!(!left.as_ref().contains(miss_val.as_ref()));
  Ok(())
}

#[test]
fn large_array_of_nested_objects_and_arrays_containment() -> Result<(), JsonbError> {
  let left_objs: Vec<String> = (0..400)
    .map(|i| format!(r#"{{"id":{i},"kind":"item","nested":[{i}]}}"#))
    .collect();
  let right_objs: Vec<String> = (0..20)
    .map(|i| {
      let idx = 399 - i * 17;
      format!(r#"{{"id":{idx}.0}}"#)
    })
    .collect();
  let left = JsonbDoc::from_json_str(&format!("[{}]", left_objs.join(",")))?;
  let right = JsonbDoc::from_json_str(&format!("[{}]", right_objs.join(",")))?;
  assert!(left.as_ref().contains(right.as_ref()));

  let empty_obj = JsonbDoc::from_json_str("[{}]")?;
  assert!(left.as_ref().contains(empty_obj.as_ref()));

  let miss_obj = JsonbDoc::from_json_str(r#"[{"id":9999}]"#)?;
  assert!(!left.as_ref().contains(miss_obj.as_ref()));

  let left_arrs: Vec<String> = (0..400).map(|i| format!("[{i}, \"x\"]")).collect();
  let right_arrs: Vec<String> = (0..20).map(|i| format!("[{}.0]", 380 - i * 10)).collect();
  let arr_left = JsonbDoc::from_json_str(&format!("[{}]", left_arrs.join(",")))?;
  let arr_right = JsonbDoc::from_json_str(&format!("[{}]", right_arrs.join(",")))?;
  assert!(arr_left.as_ref().contains(arr_right.as_ref()));

  let miss_arr = JsonbDoc::from_json_str("[[9999]]")?;
  assert!(!arr_left.as_ref().contains(miss_arr.as_ref()));
  Ok(())
}

#[test]
fn set_insert_and_strip_nulls() -> Result<(), JsonbError> {
  let obj = JsonbDoc::from_json_str(r#"{"a":1,"raw":"\u0001","big":1e999999}"#)?;
  let patch = JsonbDoc::from_json_str("2")?;

  assert_eq!(jsonb_set(obj.as_ref(), &[], patch.as_ref(), true)?, obj);
  assert_eq!(
    jsonb_set(obj.as_ref(), &["b", "c"], patch.as_ref(), true)?,
    obj
  );
  let set_nested_new = jsonb_set(obj.as_ref(), &["z"], patch.as_ref(), true)?;
  assert_eq!(
    set_nested_new
      .as_ref()
      .get_key("z")
      .and_then(|v| v.as_i64()),
    Some(2)
  );
  assert_eq!(
    set_nested_new
      .as_ref()
      .get_key("raw")
      .and_then(|v| v.as_str()),
    Some("\x01")
  );
  assert_eq!(
    set_nested_new
      .as_ref()
      .get_key("big")
      .and_then(|v| v.as_number_str()),
    Some("1e999999")
  );

  let arr = JsonbDoc::from_json_str("[10,20]")?;
  assert_eq!(
    jsonb_set(arr.as_ref(), &["5"], patch.as_ref(), true)?.to_json_string(),
    "[10,20,2]"
  );
  assert_eq!(
    jsonb_set(arr.as_ref(), &["-5"], patch.as_ref(), true)?.to_json_string(),
    "[2,10,20]"
  );
  assert_eq!(
    jsonb_set(arr.as_ref(), &["5"], patch.as_ref(), false)?.to_json_string(),
    "[10,20]"
  );
  assert_eq!(
    jsonb_set(arr.as_ref(), &[" 1 "], patch.as_ref(), false)?.to_json_string(),
    "[10,2]"
  );
  assert_eq!(
    jsonb_set(arr.as_ref(), &["not_an_index"], patch.as_ref(), true),
    Err(JsonbError::InvalidParameter("invalid array index"))
  );

  assert_eq!(
    jsonb_insert(obj.as_ref(), &["a"], patch.as_ref(), false),
    Err(JsonbError::InvalidParameter("cannot replace existing key"))
  );
  assert_eq!(
    jsonb_insert(arr.as_ref(), &["not_an_index"], patch.as_ref(), false),
    Err(JsonbError::InvalidParameter("invalid array index"))
  );
  assert_eq!(
    jsonb_insert(arr.as_ref(), &["-5"], patch.as_ref(), true)?.to_json_string(),
    "[2,10,20]"
  );
  assert_eq!(
    jsonb_insert(arr.as_ref(), &["0"], patch.as_ref(), false)?.to_json_string(),
    "[2,10,20]"
  );
  assert_eq!(
    jsonb_insert(arr.as_ref(), &["0"], patch.as_ref(), true)?.to_json_string(),
    "[10,2,20]"
  );

  let with_nulls = JsonbDoc::from_json_str(r#"{"a":1,"b":null,"c":[1,null,{"d":null,"e":2}]}"#)?;
  assert_eq!(
    jsonb_strip_nulls(with_nulls.as_ref(), false)?.to_json_string(),
    r#"{"a":1,"c":[1,null,{"e":2}]}"#
  );
  assert_eq!(
    jsonb_strip_nulls(with_nulls.as_ref(), true)?.to_json_string(),
    r#"{"a":1,"c":[1,{"e":2}]}"#
  );
  Ok(())
}
