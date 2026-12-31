use std::collections::BTreeMap;

use nt_syntax::Value;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Task {
  dir: String,
  jobs: u16,
  debug: bool,
  note: Option<String>,
  tag_li: Vec<String>,
  extra: BTreeMap<String, String>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
enum Mode {
  Fast,
  Slow(u8),
  Pair(u8, u8),
  Custom { level: u8 },
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
enum OneOrMany {
  One(String),
  Many(Vec<String>),
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Untagged {
  a: OneOrMany,
  b: OneOrMany,
}

#[test]
fn struct_round_trip() {
  let task = Task {
    dir: "./i18n".into(),
    jobs: 3,
    debug: true,
    note: Some("第一行\n第二行".into()),
    tag_li: vec!["甲".into(), String::new(), "乙".into()],
    extra: BTreeMap::from([("key".into(), "value".into())]),
  };
  let text = serde_nt::to_string(&task).unwrap();
  let back: Task = serde_nt::from_str(&text).unwrap();
  assert_eq!(back, task);
  assert!(text.contains("jobs: 3"));
  assert!(text.contains("debug: true"));
  assert!(text.contains("  > 第二行"));
}

/// YAML-style inline dictionaries inside lists can be deserialized directly into a list of structs
#[test]
fn inline_list_dict() {
  let text = "- dir: a\n  jobs: 1\n  debug: true\n  tag_li:\n    - x\n  extra:\n    k: v\n- dir: b\n  jobs: 2\n  debug: false\n  tag_li:\n    - y\n  extra:\n    k: w\n";
  let list: Vec<Task> = serde_nt::from_str(text).unwrap();
  assert_eq!(list.len(), 2);
  assert_eq!(list[0].dir, "a");
  assert_eq!(list[1].jobs, 2);
  assert_eq!(list[0].extra, BTreeMap::from([("k".into(), "v".into())]));
}

/// When an unknown field's value is an inline list mapping, skip_value must skip the whole subtree
#[test]
fn skip_unknown_inline_list_dict() {
  #[derive(Debug, Deserialize)]
  struct One {
    a: u8,
  }
  let got: One = serde_nt::from_str("a: 1\nb:\n  - c: d\n    e: f\n").unwrap();
  assert_eq!(got.a, 1);
}

#[test]
fn enum_forms() {
  assert_eq!(serde_nt::from_str::<Mode>("> Fast\n").unwrap(), Mode::Fast);
  assert_eq!(
    serde_nt::from_str::<Mode>("Slow: 7").unwrap(),
    Mode::Slow(7)
  );
  let m: Mode = serde_nt::from_str("Custom:\n  level: 2\n").unwrap();
  assert_eq!(m, Mode::Custom { level: 2 });
  assert_eq!(
    serde_nt::from_str::<Mode>("Pair:\n  - 1\n  - 2\n").unwrap(),
    Mode::Pair(1, 2)
  );
  for m in [
    Mode::Fast,
    Mode::Slow(1),
    Mode::Pair(1, 2),
    Mode::Custom { level: 9 },
  ] {
    let text = serde_nt::to_string(&m).unwrap();
    assert_eq!(serde_nt::from_str::<Mode>(&text).unwrap(), m);
  }
}

#[test]
fn untagged_values() {
  let u: Untagged = serde_nt::from_str("a: one\nb:\n  - x\n  - y\n").unwrap();
  assert_eq!(u.a, OneOrMany::One("one".into()));
  assert_eq!(u.b, OneOrMany::Many(vec!["x".into(), "y".into()]));
  let text = serde_nt::to_string(&u).unwrap();
  assert_eq!(serde_nt::from_str::<Untagged>(&text).unwrap(), u);
}

#[test]
fn none_and_empty() {
  #[derive(Debug, PartialEq, Serialize, Deserialize)]
  struct Opt {
    a: Option<String>,
    b: String,
  }
  let o: Opt = serde_nt::from_str("a:\nb:\n").unwrap();
  assert_eq!(
    o,
    Opt {
      a: None,
      b: String::new()
    }
  );
  let text = serde_nt::to_string(&o).unwrap();
  assert_eq!(text, "a:\nb:\n");
}

#[test]
fn empty_document_is_empty_string() {
  assert_eq!(serde_nt::from_str::<String>("").unwrap(), "");
  assert_eq!(serde_nt::from_str::<String>("# 注释\n\n").unwrap(), "");
}

#[test]
fn key_needs_multiline_syntax() {
  let map = BTreeMap::from([
    ("a: b".to_string(), "v".to_string()),
    (" leading".to_string(), "w".to_string()),
  ]);
  let text = serde_nt::to_string(&map).unwrap();
  let back: BTreeMap<String, String> = serde_nt::from_str(&text).unwrap();
  assert_eq!(back, map);
}

#[test]
fn value_needs_multiline() {
  let map = BTreeMap::from([("k".to_string(), " lead".to_string())]);
  let text = serde_nt::to_string(&map).unwrap();
  assert!(text.contains("k:\n  >  lead"), "{text}");
  assert_eq!(
    serde_nt::from_str::<BTreeMap<String, String>>(&text).unwrap(),
    map
  );
}

#[test]
fn parse_error_reported() {
  let e = serde_nt::from_str::<Task>("a: 1\n  b: 2\n").unwrap_err();
  assert!(e.to_string().contains("line"), "{e}");
}

#[test]
fn root_types() {
  assert_eq!(
    serde_nt::from_str::<Vec<String>>("- a\n- b\n").unwrap(),
    ["a", "b"]
  );
  assert_eq!(
    serde_nt::from_str::<BTreeMap<String, u8>>("a: 1\nb: 2\n").unwrap(),
    BTreeMap::from([("a".into(), 1), ("b".into(), 2)])
  );
}

#[test]
fn cr_normalized_to_lf() {
  let map = BTreeMap::from([
    ("k".to_string(), "a\rb".to_string()),
    ("x\ry".to_string(), "v".to_string()),
  ]);
  let text = serde_nt::to_string(&map).unwrap();
  assert!(!text.contains('\r'), "{text}");
  let back: BTreeMap<String, String> = serde_nt::from_str(&text).unwrap();
  assert_eq!(back["k"], "a\nb");
  assert_eq!(back["x\ny"], "v");
}

#[test]
fn value_api_and_from_value() {
  let task = Task {
    dir: "d".into(),
    jobs: 1,
    debug: false,
    note: None,
    tag_li: vec!["t".into()],
    extra: BTreeMap::default(),
  };
  let value = serde_nt::to_value(&task).unwrap();
  assert!(value.as_dict().is_some());
  assert!(value.as_str().is_none());
  let back: Task = serde_nt::from_value(&value).unwrap();
  assert_eq!(back, task);

  let n: u8 = serde_nt::from_value(&Value::Str("7".into())).unwrap();
  assert_eq!(n, 7);
  let list: Vec<String> = serde_nt::from_value(&Value::List(vec![Value::Str("x".into())])).unwrap();
  assert_eq!(list, ["x"]);

  // Zero-copy deserialization check: `&str` borrows directly from the input buffer
  let borrowed: BTreeMap<&str, &str> = serde_nt::from_str("hello: world\nfoo: bar\n").unwrap();
  assert_eq!(borrowed["hello"], "world");
  assert_eq!(borrowed["foo"], "bar");
}

#[test]
fn streaming_skip_unknown_and_spill_seen() {
  #[derive(Debug, PartialEq, Deserialize)]
  struct Minimal<'a> {
    #[serde(borrow)]
    keep: &'a str,
  }

  let doc = "\
drop_dict:
  a: 1
  : multi
  : key
    > val
  inline_map:
    {x: 1, y: [2, 3]}
drop_list:
  - item1
  -
    > line1
    > line2
keep: zero_copy_slice
";
  let parsed: Minimal = serde_nt::from_str(doc).unwrap();
  assert_eq!(parsed.keep, "zero_copy_slice");

  // A skipped unknown field containing a duplicate key must still be strictly rejected
  let bad = "drop_dict:\n  dup: 1\n  dup: 2\nkeep: ok\n";
  assert!(serde_nt::from_str::<Minimal>(bad).is_err());

  // More than 8 keys overflows the Seen stack into a HashSet, and a duplicate at the 12th key still errors
  let mut big = String::new();
  for i in 0..12 {
    big.push_str(&format!("k{i}: v{i}\n"));
  }
  let ok_map: BTreeMap<&str, &str> = serde_nt::from_str(&big).unwrap();
  assert_eq!(ok_map.len(), 12);
  big.push_str("k5: dup\n");
  assert!(serde_nt::from_str::<BTreeMap<&str, &str>>(&big).is_err());

  // Extra elements in a fixed-length tuple error
  assert!(serde_nt::from_str::<(u8, u8)>("- 1\n- 2\n- 3\n").is_err());
}

#[test]
fn list_item_colon_string_roundtrips() {
  let src = vec![
    "a: b".to_string(),
    "key-1.2: val".to_string(),
    "empty:".to_string(),
    "plain".to_string(),
  ];
  let streamed = serde_nt::to_string(&src).unwrap();
  assert!(streamed.contains("-\n  > a: b"), "{streamed}");
  assert_eq!(serde_nt::from_str::<Vec<String>>(&streamed).unwrap(), src);

  let val = serde_nt::to_value(&src).unwrap();
  let dumped = serde_nt::dumps(&val);
  assert!(dumped.contains("-\n  > key-1.2: val"), "{dumped}");
  assert_eq!(serde_nt::from_str::<Vec<String>>(&dumped).unwrap(), src);
}

#[test]
fn deep_nesting_returns_depth_error() {
  #[derive(Debug, Deserialize)]
  struct Nest(Vec<Nest>);

  let mut doc = String::new();
  for depth in 0..270 {
    for _ in 0..depth * 2 {
      doc.push(' ');
    }
    doc.push_str("-\n");
  }
  match serde_nt::from_str::<Nest>(&doc) {
    Ok(nest) => panic!("unexpected ok depth {}", nest.0.len()),
    Err(err) => assert!(err.to_string().contains("nesting depth"), "{err}"),
  }
}

#[test]
fn py_ws_edges_and_unit_variant_checked() {
  // Python whitespace (VT \x0b and FS \x1c) at the edges of keys/values must use the multiline form to round-trip losslessly
  let map = BTreeMap::from([
    ("\u{b}lead_vt".to_string(), "\u{1c}tail_fs\u{b}".to_string()),
    ("plain\u{1c}mid".to_string(), "ok\u{1c}".to_string()),
  ]);
  for text in [
    serde_nt::to_string(&map).unwrap(),
    serde_nt::dumps(&serde_nt::to_value(&map).unwrap()),
  ] {
    let back: BTreeMap<String, String> = serde_nt::from_str(&text).unwrap();
    assert_eq!(back, map, "{text}");
  }

  // Unit variants accept only an empty scalar value; non-empty values or containers must be rejected
  assert_eq!(serde_nt::from_str::<Mode>("Fast:\n").unwrap(), Mode::Fast);
  assert_eq!(
    serde_nt::from_str::<Mode>(": Fast\n  >\n").unwrap(),
    Mode::Fast
  );
  assert_eq!(
    serde_nt::from_str::<Mode>("{Fast: }\n").unwrap(),
    Mode::Fast
  );
  for bad in [
    "Fast: 1\n",
    "Fast:\n  > x\n",
    "Fast:\n  - 1\n",
    "{Fast: 1}\n",
  ] {
    assert!(serde_nt::from_str::<Mode>(bad).is_err(), "{bad:?}");
  }
}
