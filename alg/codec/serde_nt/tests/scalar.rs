use std::collections::BTreeMap;

use nt_syntax::SyntaxError;
use serde::{Deserialize, Serialize};
use serde_nt::Error;

#[derive(Debug, PartialEq, Deserialize, Serialize)]
struct Scalar {
  n: u16,
  f: f64,
  b: bool,
  c: char,
}

#[test]
fn scalar_parse_and_format() {
  let s: Scalar = serde_nt::from_str("n: 42\nf: 1.5\nb: yes\nc: 好\n").unwrap();
  assert_eq!(
    s,
    Scalar {
      n: 42,
      f: 1.5,
      b: true,
      c: '好'
    }
  );
  let text = serde_nt::to_string(&s).unwrap();
  assert_eq!(serde_nt::from_str::<Scalar>(&text).unwrap(), s);
  assert!(text.contains("n: 42"));
  assert!(text.contains("f: 1.5"));
  assert!(text.contains("b: true"));
}

#[test]
fn scalar_errors() {
  assert!(serde_nt::from_str::<Scalar>("n: -1\nf: 1\nb: true\nc: x\n").is_err());
  assert!(serde_nt::from_str::<Scalar>("n: 1\nf: 1\nb: maybe\nc: x\n").is_err());
  assert!(serde_nt::from_str::<Scalar>("n: 1\nf: 1\nb: true\nc: xy\n").is_err());
  assert!(serde_nt::from_str::<Scalar>("n: 1\n").is_err());
}

/// When a multiline key block lacks a value at EOF, the error line number points at the last line of the key block (aligned with nt_syntax and the official implementation)
#[test]
fn multiline_key_eof_line() {
  let e = serde_nt::from_str::<BTreeMap<String, String>>(": k1\n: k2").unwrap_err();
  assert!(
    matches!(
      &e,
      Error::Syntax(SyntaxError::Line { line_no: 2, msg, .. })
        if msg == "indented value must follow multiline key."
    ),
    "{e}"
  );
}

#[test]
fn empty_collections_round_trip() {
  let list: Vec<String> = Vec::new();
  let text = serde_nt::to_string(&list).unwrap();
  assert_eq!(text, "[]\n");
  assert_eq!(serde_nt::from_str::<Vec<String>>(&text).unwrap(), list);
  let map: BTreeMap<String, u8> = Default::default();
  let text = serde_nt::to_string(&map).unwrap();
  assert_eq!(text, "{}\n");
  assert_eq!(
    serde_nt::from_str::<BTreeMap<String, u8>>(&text).unwrap(),
    map
  );
}

#[test]
fn scalar_key_stringified() {
  let map = BTreeMap::from([(1u8, "v".to_string())]);
  let text = serde_nt::to_string(&map).unwrap();
  assert_eq!(text, "1: v\n");
  assert_eq!(
    serde_nt::from_str::<BTreeMap<String, String>>(&text).unwrap(),
    BTreeMap::from([("1".to_string(), "v".to_string())])
  );
  // Block dictionaries, inline dictionaries and Value trees all support numeric/boolean key deserialization
  assert_eq!(
    serde_nt::from_str::<BTreeMap<u8, String>>(&text).unwrap(),
    map
  );
  assert_eq!(
    serde_nt::from_str::<BTreeMap<u8, String>>("{1: v}\n").unwrap(),
    map
  );
  let val = serde_nt::to_value(&map).unwrap();
  assert_eq!(
    serde_nt::from_value::<BTreeMap<u8, String>>(&val).unwrap(),
    map
  );
}

#[test]
fn tuple_rejects_excess_elements_uniformly() {
  assert!(serde_nt::from_str::<(u8, u8)>("- 1\n- 2\n- 3\n").is_err());
  assert!(serde_nt::from_str::<(u8, u8)>("[1, 2, 3]\n").is_err());
  let val = serde_nt::to_value(&vec![1u8, 2, 3]).unwrap();
  assert!(serde_nt::from_value::<(u8, u8)>(&val).is_err());
}
