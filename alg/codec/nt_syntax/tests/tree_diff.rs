//! Differential test between the subset parser and the full parser: both must agree semantically on the official cases.
//!
//! The data source is the built-in snapshot (see `tests/official_tests/README.md`).

mod common;

use std::borrow::Cow;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use common::{Suite, load_suite};
use nt_syntax::{Entry, Node, Value, parse, parse_tree};
use serde::Deserialize;

#[derive(Deserialize)]
struct Case {
  load_in: Option<String>,
}

fn to_value<'a>(entry_li: &[Entry<'a>]) -> Value<'a> {
  Value::Dict(
    entry_li
      .iter()
      .map(|entry| {
        let value = match &entry.node {
          Node::Str(s) => Value::Str(s.clone()),
          Node::List(item_li) => {
            Value::List(item_li.iter().map(|(_, s)| Value::Str(s.clone())).collect())
          }
          Node::Dict(sub) => to_value(sub),
        };
        (Cow::Borrowed(entry.key), value)
      })
      .collect(),
  )
}

#[test]
fn subset_matches_full_parser() {
  let suite: Suite<Case> = load_suite();
  let engine = STANDARD;
  let mut ok = 0usize;
  let mut skip = 0usize;
  let mut fail = Vec::new();
  for (name, case) in &suite.load_tests {
    let Some(b64) = &case.load_in else {
      continue;
    };
    let Ok(byte_li) = engine.decode(b64) else {
      skip += 1;
      continue;
    };
    let Ok(input) = String::from_utf8(byte_li) else {
      // Non-UTF-8 cases belong to the decoding layer (the official harness fails at the decoding stage), so leave them to official.rs to assert
      skip += 1;
      continue;
    };
    let full = parse(&input);
    let tree = parse_tree(&input);
    match (full, tree) {
      (Ok(None), Ok(entry_li)) if entry_li.is_empty() => ok += 1,
      (Ok(Some(value)), Ok(entry_li)) => {
        if to_value(&entry_li) == value {
          ok += 1;
        } else {
          fail.push(format!("{name}: 子集树与完整值不一致"));
        }
      }
      (Ok(Some(_)), Err(e)) if e.is_unsupported() => ok += 1,
      (Ok(_), Err(e)) => fail.push(format!("{name}: 子集解析失败 {e}")),
      (Ok(None), Ok(_)) => fail.push(format!("{name}: 空文档却有节点")),
      (Err(_), Ok(_)) => fail.push(format!("{name}: 非法输入却被子集解析接受")),
      (Err(_), Err(_)) => ok += 1,
    }
  }
  eprintln!(
    "子集/完整解析一致 {ok}，跳过 {skip}（非 UTF-8），失败 {}",
    fail.len()
  );
  assert_eq!(skip, 2, "解码层用例数变化，请同步常量");
  assert_eq!(ok + skip, suite.load_tests.len(), "用例总数变化");
  assert!(fail.is_empty(), "差分失败:\n{}", fail.join("\n"));
}
