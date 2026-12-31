use nt_syntax::{SyntaxError, Value, check, parse, parse_tree, validate};

#[test]
fn empty_document() {
  assert!(validate("").is_ok());
  assert_eq!(parse("# 注释\n\n  \n").unwrap(), None);
  assert!(parse_tree("# 注释\n").unwrap().is_empty());
}

#[test]
fn invalid_indentation() {
  for src in [
    "\tkey: v",
    "\u{a0}key: v",
    "  key: v",
    "a:\n  b: 1\n   c: 2",
  ] {
    assert!(validate(src).is_err(), "{src:?}");
  }
}

#[test]
fn duplicate_key() {
  assert!(validate("a: 1\na: 2\n").is_err());
  assert!(validate("{a: 1, a: 2}").is_err());
}

#[test]
fn top_level_types() {
  assert_eq!(
    parse("- a\n- b\n").unwrap(),
    Some(Value::List(vec![
      Value::Str("a".into()),
      Value::Str("b".into())
    ]))
  );
  assert_eq!(
    parse("> one\n> two\n").unwrap(),
    Some(Value::Str("one\ntwo".into()))
  );
  assert_eq!(
    parse("a: 1\n").unwrap(),
    Some(Value::Dict(vec![("a".into(), Value::Str("1".into()))]))
  );
}

/// YAML-style list inline dict: `- key: value`, with following keys aligned to the list item content
#[test]
fn list_inline_dict() {
  assert_eq!(
    parse("api:\n  - base: x\n    token: t\n  - base: y\n    token: u\n")
      .unwrap()
      .unwrap(),
    Value::Dict(vec![(
      "api".into(),
      Value::List(vec![
        Value::Dict(vec![
          ("base".into(), Value::Str("x".into())),
          ("token".into(), Value::Str("t".into())),
        ]),
        Value::Dict(vec![
          ("base".into(), Value::Str("y".into())),
          ("token".into(), Value::Str("u".into())),
        ]),
      ])
    )])
  );
  // The value of the first key may nest further
  assert_eq!(
    parse("- name: a\n  tag:\n    - x\n    - y\n")
      .unwrap()
      .unwrap(),
    Value::List(vec![Value::Dict(vec![
      ("name".into(), Value::Str("a".into())),
      (
        "tag".into(),
        Value::List(vec![Value::Str("x".into()), Value::Str("y".into())])
      ),
    ])])
  );
  // A key containing whitespace is still treated as a plain string
  assert_eq!(
    parse("- Note that: x\n").unwrap().unwrap(),
    Value::List(vec![Value::Str("Note that: x".into())])
  );
  // A CJK key, or a colon without a following space, is still treated as a plain string
  assert_eq!(
    parse("- 注意: 提示\n- a:b\n").unwrap().unwrap(),
    Value::List(vec![
      Value::Str("注意: 提示".into()),
      Value::Str("a:b".into()),
    ])
  );
  // Leading whitespace before the colon is not a map
  assert_eq!(
    parse("- a : 1\n").unwrap().unwrap(),
    Value::List(vec![Value::Str("a : 1".into())])
  );
  // A trailing colon is an empty-value map; the valid key character set includes `_` `-` `.`
  assert_eq!(
    parse("- a-b.c_d:\n").unwrap().unwrap(),
    Value::List(vec![Value::Dict(vec![(
      "a-b.c_d".into(),
      Value::Str("".into())
    )])])
  );
  // One list mixing inline maps and native forms
  assert_eq!(
    parse("- a: 1\n  b: 2\n-\n  c: 3\n- plain\n")
      .unwrap()
      .unwrap(),
    Value::List(vec![
      Value::Dict(vec![
        ("a".into(), Value::Str("1".into())),
        ("b".into(), Value::Str("2".into())),
      ]),
      Value::Dict(vec![("c".into(), Value::Str("3".into()))]),
      Value::Str("plain".into()),
    ])
  );
  // Following keys are not aligned with the list item content
  assert!(validate("- base: x\n   token: t\n").is_err());
  assert!(validate("- base: x\n token: t\n").is_err());
  // The i18n subset does not support list inline maps, but syntax errors are still reported as Line first
  assert!(parse_tree("a:\n  - b: c\n").unwrap_err().is_unsupported());
}

#[test]
fn inline_collections() {
  assert_eq!(parse("[]\n").unwrap(), Some(Value::List(Vec::new())));
  assert_eq!(parse("{}\n").unwrap(), Some(Value::Dict(Vec::new())));
  assert_eq!(
    parse("[ a , [b, c], {k: v} ]\n").unwrap(),
    Some(Value::List(vec![
      Value::Str("a".into()),
      Value::List(vec![Value::Str("b".into()), Value::Str("c".into())]),
      Value::Dict(vec![("k".into(), Value::Str("v".into()))]),
    ]))
  );
  assert_eq!(
    parse("[,]\n").unwrap(),
    Some(Value::List(vec![Value::empty_str(), Value::empty_str()]))
  );
  assert_eq!(parse("[]\u{a0}\n").unwrap(), Some(Value::List(Vec::new())));
  assert_eq!(
    parse("[\u{3000}a\u{3000},\u{a0}b\u{a0}]\u{3000}\n").unwrap(),
    Some(Value::List(vec![
      Value::Str("a".into()),
      Value::Str("b".into()),
    ]))
  );
  for bad in [
    "[a,",
    "[a] x",
    "{a}",
    "{a:1, a:2}",
    "{a:1,}",
    // An inline string value in a dict must not contain an undelimited `:` (the official forbidden set includes `:`)
    "{a: b:c}",
    "[a]\n  b: 1",
    "> s\n  b: 1",
  ] {
    assert!(validate(bad).is_err(), "{bad}");
  }
}

#[test]
fn multiline_key_and_value() {
  let v = parse(": k1\n: k2\n  > v\n").unwrap().unwrap();
  assert_eq!(
    v,
    Value::Dict(vec![("k1\nk2".into(), Value::Str("v".into()))])
  );
  let v = parse("a:\n  > x\n\n  # 注释\n  > y\n").unwrap().unwrap();
  assert_eq!(
    v,
    Value::Dict(vec![("a".into(), Value::Str("x\ny".into()))])
  );
}

#[test]
fn error_line_numbers() {
  let e = parse("a: 1\n b: 2\n").unwrap_err();
  assert!(matches!(e, SyntaxError::Line { line_no: 2, .. }), "{e}");
  let e = parse("[\n").unwrap_err();
  assert!(matches!(e, SyntaxError::Line { line_no: 1, .. }), "{e}");
  // A multiline key missing its value at EOF: the official implementation points at the last key fragment
  let e = parse(": k1\n: k2").unwrap_err();
  assert!(
    matches!(&e, SyntaxError::Line { line_no: 2, msg, .. } if msg == "indented value must follow multiline key."),
    "{e}"
  );
}

#[test]
fn inline_vt_and_fs_are_python_whitespace() {
  // VT/FS, like space, can be ignored before a nested collection (the official `str.strip()` semantics)
  assert_eq!(
    parse("[\u{b}[a]]\n").unwrap(),
    Some(Value::List(vec![Value::List(vec![Value::Str("a".into())])]))
  );
  assert_eq!(
    parse("[a,\u{1c}[b]]\n").unwrap(),
    Some(Value::List(vec![
      Value::Str("a".into()),
      Value::List(vec![Value::Str("b".into())])
    ]))
  );
  // A Unicode whitespace followed by \x1c is likewise skipped as consecutive Python whitespace
  assert_eq!(
    parse("[\u{a0}\u{1c}[b]]\n").unwrap(),
    Some(Value::List(vec![Value::List(vec![Value::Str("b".into())])]))
  );
  // The extra-content error keeps the original trailing whitespace instead of silently trimming it
  let e = parse("[a]x \n").unwrap_err();
  assert_eq!(
    e.to_string(),
    "line 1: extra characters after closing delimiter: ‘x ’."
  );
}

#[test]
fn indentation_error_kind() {
  // Unexpected deeper indent (the previous line was a block string): ordinary invalid indentation.
  let e = parse("a:\n  > x\n   b: 1\n").unwrap_err();
  assert!(
    matches!(&e, SyntaxError::Line { msg, .. } if msg == "invalid indentation."),
    "{e}"
  );
  // Stepping back to a level not present on the current stack: partial dedent.
  let e = parse("a:\n  b: 1\nc:\n    d: 2\n  e: 3\n").unwrap_err();
  assert!(
    matches!(&e, SyntaxError::Line { msg, .. } if msg == "invalid indentation, partial dedent."),
    "{e}"
  );
}

#[test]
fn deep_nesting_is_capped() {
  // Overly deep nesting must not blow the calling thread's stack: exceeding the implementation limit returns an actionable error
  let mut src = String::new();
  for i in 0..2000 {
    src.push_str(&" ".repeat(i));
    src.push_str("k:\n");
  }
  src.push_str(&" ".repeat(2000));
  src.push_str("> v\n");
  let e = parse(&src).unwrap_err();
  assert!(e.to_string().contains("nesting depth"), "{e}");
  assert!(
    parse_tree(&src)
      .unwrap_err()
      .to_string()
      .contains("nesting depth")
  );
  assert!(
    nt_syntax::scan(&src)
      .unwrap_err()
      .to_string()
      .contains("nesting depth")
  );

  let inline = format!("{}a{}", "[".repeat(10_000), "]".repeat(10_000));
  let e = nt_syntax::parse_inline(&inline, 1).unwrap_err();
  assert!(e.to_string().contains("nesting depth"), "{e}");
}

#[test]
fn bare_cr_policy() {
  // Canonical parsing treats a bare CR as a line break
  let v = parse("a: x\rb: y\n").unwrap().unwrap();
  assert_eq!(
    v,
    Value::Dict(vec![
      ("a".into(), Value::Str("x".into())),
      ("b".into(), Value::Str("y".into())),
    ])
  );
  // i18n validation rejects a bare CR and classifies it as a subset restriction
  let e = check("a: x\rb: y\n").unwrap_err();
  assert!(e.is_unsupported(), "{e}");
}

#[test]
fn i18n_subset_rejects_full_only_forms() {
  assert!(parse("[]\n").unwrap().is_some());
  assert!(parse_tree("[]\n").unwrap_err().is_unsupported());
  assert!(parse(".not a key\n").is_err());
}

#[test]
fn inline_rejects_non_collection() {
  // The public entry returns an error for any input instead of panicking
  for bad in ["hello", " [a]", "", ": ", "]"] {
    assert!(nt_syntax::parse_inline(bad, 1).is_err(), "{bad:?}");
  }
  assert!(nt_syntax::parse_inline("[a]", 1).is_ok());
}

#[test]
fn push_inline_dict_with_unconsumed_peek_returns_error() {
  let mut lex = nt_syntax::Lexer::new("k: v\n");
  assert!(lex.peek().unwrap().is_some());
  let err = lex.push_inline_dict(0, 1, "a", "1").unwrap_err();
  assert!(matches!(err, SyntaxError::Line { line_no: 1, .. }));
}

#[test]
fn render_inline_escapes_list_dict_items() {
  let mut out = String::new();
  nt_syntax::render_inline(&mut out, 2, "-", "a: b");
  assert_eq!(out, "  -\n    > a: b");
  let doc = format!("list:\n{out}\n");
  assert_eq!(
    parse(&doc).unwrap().unwrap(),
    Value::Dict(vec![(
      "list".into(),
      Value::List(vec![Value::Str("a: b".into())])
    )])
  );
}
