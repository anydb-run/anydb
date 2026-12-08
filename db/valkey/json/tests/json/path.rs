use anydb_valkey_json::parse_path;

use crate::support::{doc, eval_text};

#[test]
fn root_paths_address_the_document() {
  let doc = doc(r#"{"a":1,"b":[2,3]}"#);
  let whole = r#"{"a":1,"b":[2,3]}"#;
  assert_eq!(eval_text(&doc, "$"), vec![whole]);
  assert_eq!(eval_text(&doc, "."), vec![whole]);
}

#[test]
fn child_selectors_support_dot_and_brackets() {
  let doc = doc(r#"{"a":{"b":[10,20]},"c":true}"#);
  assert_eq!(eval_text(&doc, "$.a.b[1]"), vec!["20"]);
  assert_eq!(eval_text(&doc, "$['a']['b'][0]"), vec!["10"]);
  assert_eq!(eval_text(&doc, r#"$["c"]"#), vec!["true"]);
}

#[test]
fn wildcards_indices_and_slices() {
  let doc = doc(r#"{"obj":{"b":2,"a":1},"arr":[0,1,2,3,4,5]}"#);
  assert_eq!(eval_text(&doc, "$.obj.*"), vec!["1", "2"]);
  assert_eq!(
    eval_text(&doc, "$.arr[*]"),
    vec!["0", "1", "2", "3", "4", "5"]
  );
  assert_eq!(eval_text(&doc, "$.arr[-1]"), vec!["5"]);
  assert_eq!(eval_text(&doc, "$.arr[1:5:2]"), vec!["1", "3"]);
  assert_eq!(eval_text(&doc, "$.arr[0,2]"), vec!["0", "2"]);
  assert_eq!(
    eval_text(&doc, "$.arr[::-1]"),
    vec!["5", "4", "3", "2", "1", "0"]
  );
  assert_eq!(eval_text(&doc, "$.arr[10]"), Vec::<String>::new());
  assert_eq!(eval_text(&doc, "$.arr[::0]"), Vec::<String>::new());
}

#[test]
fn descendant_selectors_walk_the_subtree() {
  let doc = doc(r#"{"a":1,"b":{"a":2},"c":[{"a":3}]}"#);
  assert_eq!(eval_text(&doc, "$..a"), vec!["1", "2", "3"]);
}

#[test]
fn filters_compare_paths_and_literals() {
  let doc = doc(r#"{"arr":[{"x":1},{"x":3},{"x":2,"on":true}]}"#);
  assert_eq!(
    eval_text(&doc, "$.arr[?(@.x > 1)]"),
    vec![r#"{"x":3}"#, r#"{"x":2,"on":true}"#]
  );
  assert_eq!(
    eval_text(&doc, "$.arr[?(@.x >= 2 && @.on == true)]"),
    vec![r#"{"x":2,"on":true}"#]
  );
  assert_eq!(
    eval_text(&doc, "$.arr[?(@.x < 2 || @.x == 3)]"),
    vec![r#"{"x":1}"#, r#"{"x":3}"#]
  );
  assert_eq!(
    eval_text(&doc, "$.arr[?(!(@.x == 1))]"),
    vec![r#"{"x":3}"#, r#"{"x":2,"on":true}"#]
  );
  assert_eq!(eval_text(&doc, "$.arr[?(@.missing)]"), Vec::<String>::new());
  assert_eq!(
    eval_text(&doc, "$.arr[?(@.x == 1) && (@.x < 2)]"),
    vec![r#"{"x":1}"#]
  );
  assert_eq!(
    eval_text(&doc, "$.arr[?(@.x == 3) || (@.x == 1)]"),
    vec![r#"{"x":1}"#, r#"{"x":3}"#]
  );
}

#[test]
fn quoted_selectors_and_filters_accept_utf8() {
  let doc = doc(r#"{"中文":1,"arr":[{"city":"München"},{"city":"Berlin"}]}"#);
  assert_eq!(eval_text(&doc, "$['中文']"), vec!["1"]);
  assert_eq!(
    eval_text(&doc, r#"$.arr[?(@.city == "München")]"#),
    vec![r#"{"city":"München"}"#]
  );
}

#[test]
fn legacy_and_malformed_paths_are_rejected() {
  for path in [".a", "a.b[0]", "$.", "$[", "$[?(@.x >)]", "$.a..", "$$"] {
    assert!(parse_path(path).is_err(), "path must be rejected: {path}");
  }
}
