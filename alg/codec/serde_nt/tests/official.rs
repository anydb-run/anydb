//! Official NestedText case write-back round trip: parse -> `dumps` -> parse again; the value tree must stay unchanged.
//!
//! The official suite makes no assertions about the written text (the write-back form may vary freely between implementations); the official README recommends
//! validating write-back with a read + write + read round trip, see `nt_syntax/tests/official_tests/README.md`.
//! The data source is the official snapshot inside `nt_syntax`; skipped when the release package does not contain it (it always runs in the repo and in CI).

use base64::{Engine as _, engine::general_purpose::STANDARD};
use nt_syntax::Value;
use sonic_rs::{JsonContainerTrait, JsonValueTrait};

mod common;

/// Total number of official cases
const TOTAL: usize = 148;
/// Number of cases needing a write-back round trip (a value is available)
const ROUND_TRIP: usize = 75;
/// Number of empty-document cases whose expected value is `null` (no value to write back)
const NULL_OUT: usize = 5;
/// Number of cases the official suite marks as erroneous (the part decodable as UTF-8)
const ERROR: usize = 66;
/// Number of cases whose input bytes are not valid UTF-8 (decoding layer, unrelated to this test)
const NON_UTF8: usize = 2;

#[test]
fn official_round_trip() {
  let Some(suite) = common::load_suite() else {
    eprintln!("跳过：本包未捆绑 nt_syntax 的官方测试集（发布包情形）");
    return;
  };
  let engine = STANDARD;
  let mut fail = Vec::new();
  let mut ok = 0usize;
  let mut null_out = 0usize;
  let mut erroneous = 0usize;
  let mut non_utf8 = 0usize;
  for (name, case) in &suite.load_tests {
    let Some(b64) = &case.load_in else {
      continue;
    };
    let Ok(byte_li) = engine.decode(b64) else {
      continue;
    };
    let Ok(input) = String::from_utf8(byte_li) else {
      non_utf8 += 1;
      continue;
    };
    if case
      .load_err
      .as_ref()
      .is_some_and(|v| v.as_object().is_none_or(|obj| !obj.is_empty()))
    {
      erroneous += 1;
      continue;
    }
    let Some(expected) = &case.load_out else {
      null_out += 1;
      continue;
    };
    // An empty document (comments/blank lines) expects `null`, with no value to write back
    if expected.is_null() {
      null_out += 1;
      continue;
    }
    let value = nt_syntax::parse(&input)
      .unwrap()
      .unwrap_or(Value::empty_str());
    let text = serde_nt::dumps(&value);
    match nt_syntax::parse(&text) {
      Ok(Some(back)) if back == value => ok += 1,
      Ok(back) => fail.push(format!("{name}: 往返值不一致 {back:?}")),
      Err(e) => fail.push(format!("{name}: 写回文本不可解析 {e}\n---\n{text}---")),
    }
  }
  eprintln!(
    "写回往返通过 {ok}，空文档 {null_out}，官方判错 {erroneous}，非 UTF-8 {non_utf8}，失败 {}",
    fail.len()
  );
  assert!(fail.is_empty(), "写回往返失败:\n{}", fail.join("\n"));
  assert_eq!(ok, ROUND_TRIP, "写回往返用例数变化，请同步常量");
  assert_eq!(null_out, NULL_OUT, "空文档用例数变化，请同步常量");
  assert_eq!(erroneous, ERROR, "非法用例数变化，请同步常量");
  assert_eq!(non_utf8, NON_UTF8, "解码层用例数变化，请同步常量");
  assert_eq!(
    ok + null_out + erroneous + non_utf8,
    TOTAL,
    "官方用例总数变化，请同步常量"
  );
}
