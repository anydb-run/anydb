use nt_syntax::{Node, SyntaxError, line_iter, parse_tree};

fn unsupported_at(e: &SyntaxError, line_no: u32) -> bool {
  matches!(e, SyntaxError::Unsupported { line_no: n, .. } if *n == line_no)
}

fn text<'a>(node: &'a Node<'_>) -> &'a str {
  match node {
    Node::Str(s) => s,
    _ => panic!("期望字符串节点"),
  }
}

#[test]
fn line_iteration() {
  let src = "# 注释\n\nroot:\n  a: 1\r\n  # 跳过\n  b: 2";
  let line_li: Vec<_> = line_iter(src).collect();
  let got: Vec<_> = line_li
    .iter()
    .map(|l| (l.line_no, l.depth, l.rest))
    .collect();
  assert_eq!(got, [(3, 0, "root:"), (4, 2, "a: 1"), (6, 2, "b: 2")]);
}

#[test]
fn nested_dict_and_value() {
  let src = "title: 首页\nhome:\n  welcome: 你好 {name}\n  form:\n    submit: 提交\n";
  let root = parse_tree(src).unwrap();
  assert_eq!(root.len(), 2);
  assert_eq!(root[0].key, "title");
  assert_eq!(text(&root[0].node), "首页");
  assert_eq!(root[0].line_no, 1);
  let Node::Dict(home) = &root[1].node else {
    panic!("期望子字典");
  };
  assert_eq!(home[0].key, "welcome");
  assert_eq!(text(&home[0].node), "你好 {name}");
}

#[test]
fn multiline_and_list() {
  let src = "desc:\n  > 第一行\n  > 第二行\ntags:\n  - 热门\n  -\n  - 最新\nitem:\n  -\n    > 甲\n    > 乙\n";
  let root = parse_tree(src).unwrap();
  assert_eq!(text(&root[0].node), "第一行\n第二行");
  let Node::List(tag_li) = &root[1].node else {
    panic!("期望列表");
  };
  assert_eq!(
    tag_li.iter().map(|(_, s)| s.as_ref()).collect::<Vec<_>>(),
    ["热门", "", "最新"]
  );
  let Node::List(item_li) = &root[2].node else {
    panic!("期望列表");
  };
  assert_eq!(item_li[0].1, "甲\n乙");
}

#[test]
fn inline_collection_rejected() {
  let e = parse_tree("a:\n  [x, y]\n").unwrap_err();
  assert!(unsupported_at(&e, 2));
}

#[test]
fn multiline_key_rejected() {
  let e = parse_tree(": 键\n  > 值\n").unwrap_err();
  assert!(unsupported_at(&e, 1));
}

#[test]
fn list_nested_dict_rejected() {
  let e = parse_tree("a:\n  -\n    b: 1\n").unwrap_err();
  assert!(unsupported_at(&e, 3));
}

#[test]
fn midline_cr_rejected() {
  let e = parse_tree("a: x\rb: y\n").unwrap_err();
  assert!(unsupported_at(&e, 1));
  assert!(parse_tree("a: x\r\n").is_ok());
  assert!(parse_tree("a: x\r").is_ok());
}

#[test]
fn indent_mismatch_rejected() {
  assert!(parse_tree("a:\n  b: 1\n   c: 2\n").is_err());
}

#[test]
fn key_trailing_whitespace_trimmed() {
  let root = parse_tree("key 1 : v1\t\nkey 2\u{a0} : v2\n").unwrap();
  assert_eq!(root[0].key, "key 1");
  assert_eq!(root[1].key, "key 2");
}

#[test]
fn block_merges_across_comment() {
  let src = "a:\n  > one\n  # 注释\n\n  > two\nb: 1\n";
  let root = parse_tree(src).unwrap();
  assert_eq!(text(&root[0].node), "one\ntwo");
  assert_eq!(text(&root[1].node), "1");
}

#[test]
fn empty_value_at_eof() {
  let root = parse_tree("a:").unwrap();
  assert_eq!(text(&root[0].node), "");
}

#[test]
fn sibling_after_nested_dict() {
  let src = "a:\n  b:\n    c: 1\n  d: 2\ne: 3\n";
  let root = parse_tree(src).unwrap();
  let Node::Dict(a) = &root[0].node else {
    panic!("期望字典")
  };
  assert_eq!(a.len(), 2);
  let Node::Dict(b) = &a[0].node else {
    panic!("期望字典")
  };
  assert_eq!(text(&b[0].node), "1");
  assert_eq!(text(&a[1].node), "2");
  assert_eq!(text(&root[1].node), "3");
}

#[test]
fn root_list_rejected() {
  let e = parse_tree("- a\n- b\n").unwrap_err();
  assert!(unsupported_at(&e, 1));
}

#[test]
fn bom_stripped() {
  let root = parse_tree("\u{feff}a: 1\n").unwrap();
  assert_eq!(root[0].key, "a");
  assert_eq!(text(&root[0].node), "1");
}
