//! Full verification against the official NestedText test suite (built-in snapshot `tests/official_tests/tests.json`).
//!
//! The ground truth comes directly from the official suite, depending on no third-party NT implementation, with criteria matching the official Python harness
//! (`nestedtext` repo `tests/test_official.py`):
//!
//! 1. `load_err` non-empty -> the document is invalid, so `parse` must report an error;
//! 2. `load_out` non-empty -> the semantic tree must exactly match the official ground truth;
//! 3. `load_out` is `null` -> empty document (empty string/comments/blank lines), `parse` must return `Ok(None)`;
//! 4. The base64 bytes are not valid UTF-8 (the official harness already fails at the decoding layer, and the case declares `encoding`)
//!    -> this API takes `&str`, so decoding belongs to the caller; after asserting the expectation really is a decoding error, count it in the decoding layer.
//!
//! The total case count and per-kind counts are hard-coded assertions: when the official suite updates, the test fails immediately, prompting a review before syncing the constants.

mod common;

use std::str::from_utf8;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use common::{Suite, load_suite};
use nt_syntax::{SyntaxError, Value, parse};
use serde::Deserialize;
use sonic_rs::{JsonContainerTrait, JsonValueTrait};

/// Total number of official cases
const TOTAL: usize = 148;
/// Number of invalid-document cases (including the two decoding-layer cases in [`NON_UTF8`])
const INVALID: usize = 68;
/// Number of valid-document cases
const VALID: usize = 80;
/// Number of valid-document cases expecting `null` (empty string, comments only, blank lines only)
const VALID_NULL: usize = 5;
/// Number of cases whose input bytes are not valid UTF-8 (`encoding` is `utf-16` / `bytes`)
const NON_UTF8: usize = 2;

#[derive(Deserialize)]
struct Case {
  /// base64-encoded document bytes; the official harness hands the raw bytes to the loader, which decodes them as UTF-8
  load_in: String,
  /// Expected value; `null` means an empty document
  #[serde(default)]
  load_out: sonic_rs::Value,
  /// Expected error; `{}` means the document is valid
  #[serde(default)]
  load_err: sonic_rs::Value,
  /// Document encoding declared by the official suite (`utf-8` / `latin1` / `utf-16` / `bytes`)
  #[serde(default)]
  encoding: String,
}

/// Semantic tree equals the official JSON ground truth (structure only, key order irrelevant, strings compared byte for byte)
fn eq(value: &Value, json: &sonic_rs::Value) -> bool {
  if let Some(s) = json.as_str() {
    return matches!(value, Value::Str(t) if t == s);
  }
  if let Some(arr) = json.as_array() {
    return matches!(value, Value::List(item_li)
      if item_li.len() == arr.len()
        && item_li.iter().zip(arr).all(|(item, j)| eq(item, j)));
  }
  if let Some(obj) = json.as_object() {
    return match value {
      Value::Dict(pair_li) => {
        pair_li.len() == obj.len()
          && pair_li
            .iter()
            .all(|(key, val)| obj.get(key).is_some_and(|j| eq(val, j)))
      }
      _ => false,
    };
  }
  false
}

/// Error line number (this implementation is 1-based, the official `lineno` is 0-based; convert with `+1` when comparing)
fn line_no(err: &SyntaxError) -> u32 {
  match err {
    SyntaxError::Line { line_no, .. } | SyntaxError::Unsupported { line_no, .. } => *line_no,
  }
}

/// Error body (without the `line N: ` prefix), on the same basis as the official `message` field
fn msg(err: &SyntaxError) -> &str {
  match err {
    SyntaxError::Line { msg, .. } | SyntaxError::Unsupported { msg, .. } => msg,
  }
}

#[test]
fn official_cases() {
  let suite: Suite<Case> = load_suite();
  assert_eq!(
    suite.load_tests.len(),
    TOTAL,
    "官方测试集用例数变化（{TOTAL} → {}），请复核后同步 official.rs 常量与 official_tests/README.md",
    suite.load_tests.len()
  );

  let engine = STANDARD;
  let mut fail = Vec::new();
  let mut invalid_ok = 0usize;
  let mut valid_ok = 0usize;
  let mut null_ok = 0usize;
  let mut decode_ok = 0usize;
  let mut lineno_hit = 0usize;
  let mut lineno_miss = Vec::new();
  let mut msg_hit = 0usize;
  let mut msg_miss = Vec::new();

  for (name, case) in &suite.load_tests {
    let Ok(byte_li) = engine.decode(&case.load_in) else {
      fail.push(format!("{name}: load_in 不是合法 base64"));
      continue;
    };
    let Ok(input) = from_utf8(&byte_li) else {
      // The official harness feeds raw bytes directly: a decode failure is exactly the error the case expects
      let err_obj = case.load_err.as_object();
      let decode_err = err_obj
        .and_then(|o| o.get(&"message"))
        .and_then(|v| v.as_str())
        .is_some_and(|m| m == "invalid start byte");
      if decode_err {
        decode_ok += 1;
      } else {
        fail.push(format!(
          "{name}: 输入非合法 UTF-8（encoding={}）但官方不期望解码错误",
          case.encoding
        ));
      }
      continue;
    };

    let err_obj = case.load_err.as_object();
    let has_err = err_obj.is_some_and(|o| !o.is_empty());
    let ours = parse(input);

    if has_err {
      match &ours {
        Err(e) => {
          invalid_ok += 1;
          // Error messages align 1:1 with the official ones (the official `message` is `NestedTextError.get_message()`)
          let official = err_obj
            .and_then(|o| o.get(&"message"))
            .and_then(|v| v.as_str());
          match official {
            Some(o) if o == msg(e) => msg_hit += 1,
            Some(o) => msg_miss.push(format!("{name}: 官方 {o:?}，本实现 {:?}", msg(e))),
            None => {}
          }
          // Line number alignment (this implementation is 1-based, the official is 0-based; the official suite may omit the line number)
          let official = err_obj
            .and_then(|o| o.get(&"lineno"))
            .and_then(|v| v.as_u64());
          match official {
            Some(o) if o + 1 == u64::from(line_no(e)) => lineno_hit += 1,
            Some(o) => lineno_miss.push(format!(
              "{name}: 官方 lineno {o}，本实现 {}（{e}）",
              line_no(e) - 1
            )),
            None => {}
          }
        }
        Ok(_) => fail.push(format!("{name}: 官方判错，本实现接受")),
      }
      continue;
    }

    if case.load_out.is_null() {
      match &ours {
        Ok(None) => null_ok += 1,
        Ok(Some(v)) => fail.push(format!("{name}: 官方为空文档，本实现解析出 {v:?}")),
        Err(e) => fail.push(format!("{name}: 空文档报错 {e}")),
      }
      continue;
    }

    match &ours {
      Ok(Some(value)) if eq(value, &case.load_out) => valid_ok += 1,
      Ok(Some(_)) => fail.push(format!("{name}: 语义与官方不一致")),
      Ok(None) => fail.push(format!("{name}: 官方有值，本实现解析为空")),
      Err(e) => fail.push(format!("{name}: 合法输入报错 {e}")),
    }
  }

  eprintln!(
    "官方用例 {} 例：非法 {} + 合法 {}（其中空文档 {null_ok}）+ 解码层 {decode_ok}；\
     文案一致 {msg_hit}（不一致 {}），行号一致 {lineno_hit}（不一致 {}）",
    suite.load_tests.len(),
    invalid_ok,
    valid_ok,
    msg_miss.len(),
    lineno_miss.len()
  );
  assert!(fail.is_empty(), "官方用例失败:\n{}", fail.join("\n"));
  assert!(
    msg_miss.is_empty(),
    "错误文案与官方不一致:\n{}",
    msg_miss.join("\n")
  );
  assert!(
    lineno_miss.is_empty(),
    "错误行号与官方不一致:\n{}",
    lineno_miss.join("\n")
  );
  assert_eq!(decode_ok, NON_UTF8, "解码层用例数变化，请同步常量");
  assert_eq!(invalid_ok + NON_UTF8, INVALID, "非法用例数变化，请同步常量");
  assert_eq!(valid_ok + null_ok, VALID, "合法用例数变化，请同步常量");
  assert_eq!(null_ok, VALID_NULL, "空文档用例数变化，请同步常量");
}
