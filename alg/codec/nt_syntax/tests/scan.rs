use nt_syntax::{Kind, SyntaxError, line_iter, render_block, render_inline, scan};

#[test]
fn scan_values_and_kinds() {
  let src = "# c\na: 1\nb:\n  > x\n  > y\nc:\n  - p\n  - q\n";
  let item_li = scan(src).unwrap();
  let got: Vec<_> = item_li
    .iter()
    .map(|item| match &item.kind {
      Kind::Block => format!("block:{}", item.text),
      Kind::List => format!("list:{}", item.text),
      Kind::Dict(tag) => format!("dict{tag}:{}", item.text),
    })
    .collect();
  assert_eq!(got, ["dicta::1", "block:x\ny", "list:p", "list:q"]);
  assert_eq!(item_li[0].span, 4..8);
  assert_eq!(item_li[0].indent, 0);
}

#[test]
fn scan_rejects_invalid() {
  assert!(scan("a: x\rb: y\n").is_err());
  assert!(scan("a:\n  - x\n    y: 1\n").is_err());
}

#[test]
fn scan_block_merges_across_comment_and_blank_lines() {
  // Official semantics: after removing comments and blank lines, adjacent `>` lines at the same indent merge into one value (consistent with `parse_tree`)
  let src = "a:\n  > one\n  # 注释\n\n  > two\nb: 1\n";
  let item_li = scan(src).unwrap();
  assert_eq!(item_li.len(), 2);
  assert_eq!(item_li[0].text, "one\ntwo");
  // span covers from the first line's start to the last line's end (comment and blank-line bytes in between are included, and replaced together with the value on write-back)
  let head = src.find("  > one").unwrap();
  let tail = src.find("> two").unwrap() + "> two".len();
  assert_eq!(item_li[0].span, head..tail);
  assert_eq!(item_li[1].text, "1");
}

#[test]
fn scan_rejects_list_inline_map() {
  let src = "api:\n  - base: x\n    token: t\n";
  let e = scan(src).unwrap_err();
  assert!(matches!(e, SyntaxError::Unsupported { .. }), "{e}");
  assert_eq!(
    e.to_string(),
    nt_syntax::parse_tree(src).unwrap_err().to_string()
  );
  // CJK keys are not maps, so they are still scanned as list strings
  assert_eq!(scan("- 注意: 提示\n").unwrap()[0].kind, Kind::List);
}

#[test]
fn write_round_trip() {
  // Inline to multiline: the tag goes on its own line and the body is indented one level
  let mut out = String::new();
  render_inline(&mut out, 0, "a:", "第一行\n第二行");
  assert_eq!(out, "a:\n  > 第一行\n  > 第二行");

  let mut out = String::new();
  render_block(&mut out, 2, "甲\n\n乙");
  assert_eq!(out, "  > 甲\n  >\n  > 乙");

  let mut out = String::new();
  render_inline(&mut out, 0, "-", "");
  assert_eq!(out, "-");
}

#[test]
fn line_numbers_skip_comments() {
  let got: Vec<_> = line_iter("a: 1\n# x\n\n  > y\n")
    .map(|line| (line.line_no, line.depth, line.rest))
    .collect();
  assert_eq!(got, [(1, 0, "a: 1"), (4, 2, "> y")]);
}

#[test]
fn scan_colon_prefixed_dict_key() {
  let src = ":hover: red\n:: val\n: multi\n  > body\n";
  let item_li = scan(src).unwrap();
  assert_eq!(item_li.len(), 3);
  assert_eq!(item_li[0].kind, Kind::Dict(":hover:"));
  assert_eq!(item_li[0].text, "red");
  assert_eq!(item_li[1].kind, Kind::Dict("::"));
  assert_eq!(item_li[1].text, "val");
  assert_eq!(item_li[2].kind, Kind::Block);
  assert_eq!(item_li[2].text, "body");
}

#[test]
fn bom_scan_and_parse() {
  let src = "\u{feff}a: 1\nb: 2\n";
  let item_li = scan(src).unwrap();
  assert_eq!(item_li.len(), 2);
  assert_eq!(item_li[0].text, "1");
  assert!(nt_syntax::parse(src).unwrap().is_some());
}
