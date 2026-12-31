use anydb_base::OwnedDatum;
use anydb_exec::{Error, json_each_col_li};

fn json_each_error(raw: &str) -> Error {
  match json_each_col_li(Some(OwnedDatum::Text(raw.into()))) {
    Err(err) => err,
    Ok(_) => panic!("expected json_each to reject {raw:?}"),
  }
}

#[test]
fn json_each_rejects_invalid_numbers_and_malformed_containers() {
  for raw in [
    r#"{"a":01}"#,
    r#"{"a":+1}"#,
    r#"{"a":1.}"#,
    r#"{"a":1e+}"#,
    r#"{"a":1 2}"#,
    r#"{"a":1.2.3}"#,
    r#"{"a":--1}"#,
    r#"{:}"#,
    r#"{,}"#,
    r#"{"a":{:}}"#,
    r#"{"a":{,}}"#,
    r#"{"a":[1 2]}"#,
    r#"{"a":[1,]}"#,
    r#"{"a" "b":"c"}"#,
  ] {
    assert!(matches!(json_each_error(raw), Error::Invalid(_)), "{raw:?}");
  }
  assert!(matches!(json_each_error("[1 2]"), Error::Invalid(_)));
}

#[test]
fn json_each_rejects_nesting_beyond_the_depth_limit() {
  let depth = 128;
  let raw = format!(r#"{{"a":{}1{}}}"#, "[".repeat(depth), "]".repeat(depth));
  assert!(matches!(json_each_error(&raw), Error::Invalid(_)));
}

#[test]
fn json_each_preserves_member_order_and_rejects_non_objects() {
  let raw = r#"{"b": [1, 2], "a": "text", "c": true}"#;
  let col_li = json_each_col_li(Some(OwnedDatum::Text(raw.into()))).expect("json_each");
  assert_eq!(col_li.len(), 2);
  let expected_key = [
    OwnedDatum::Text("b".into()),
    OwnedDatum::Text("a".into()),
    OwnedDatum::Text("c".into()),
  ];
  assert_eq!(col_li[0], expected_key.to_vec());
  let expected_value = [
    OwnedDatum::Text("[1, 2]".into()),
    OwnedDatum::Text("\"text\"".into()),
    OwnedDatum::Text("true".into()),
  ];
  assert_eq!(col_li[1], expected_value.to_vec());
  for raw in ["true", "null", "1", "\"text\"", "[]"] {
    assert!(matches!(json_each_error(raw), Error::Invalid(_)), "{raw:?}");
  }
}
