use std::fmt::Write as _;

use mcut_bench::{
  BenchResult,
  engine::{
    BenchEngine, CharabiaEngine, JiebaEngine, McutSm, McutStream, McutVec, McutZh, UnicodeSegEngine,
  },
  parse_worker_output,
};

#[test]
fn require_each_supported_case_once() -> BenchResult<()> {
  const ALL: &str = "mixed_doc th_doc ja_doc zh_search zht_doc zh_doc zh_short";
  const ZH: &str = "zh_search zht_doc zh_doc zh_short";
  for ((name, case_li), fixture) in [
    (McutStream::SPEC, ALL),
    (McutSm::SPEC, ALL),
    (McutVec::SPEC, ALL),
    (McutZh::SPEC, ZH),
    (JiebaEngine::SPEC, ZH),
    (
      CharabiaEngine::SPEC,
      "mixed_doc th_doc zht_doc zh_doc zh_short",
    ),
    (
      UnicodeSegEngine::SPEC,
      "mixed_doc th_doc ja_doc zht_doc zh_doc zh_short",
    ),
  ] {
    let mut text = format!("INIT|{name}|1|2|3|4|5\n");
    for id in fixture.split_ascii_whitespace() {
      assert!(parse_worker_output(name, case_li, &text).is_err(), "{name}");
      writeln!(text, "CASE|{name}|{id}|1.2|3|4")?;
    }
    let result = parse_worker_output(name, case_li, &text)?;
    assert_eq!(result.rss_kb, 5);
    let zero = text.replacen("|4|5", "|4|0", 1);
    assert_eq!(parse_worker_output(name, case_li, &zero)?.rss_kb, 0);
    assert!(
      result
        .case_li
        .iter()
        .map(|row| row.case)
        .eq(fixture.split_ascii_whitespace()),
      "{name}"
    );
    let repeated = text.replace("|zh_short|", "|zh_doc|");
    assert!(
      parse_worker_output(name, case_li, &repeated).is_err(),
      "{name}"
    );
    writeln!(text, "CASE|{name}|zh_doc|1.2|3|4")?;
    assert!(parse_worker_output(name, case_li, &text).is_err());
  }
  Ok(())
}

#[test]
fn reject_substitution_even_with_the_right_count() -> BenchResult<()> {
  for ((name, case_li), unsupported) in [
    (McutZh::SPEC, "ja_doc"),
    (JiebaEngine::SPEC, "th_doc"),
    (CharabiaEngine::SPEC, "zh_search"),
    (UnicodeSegEngine::SPEC, "zh_search"),
  ] {
    let mut text = format!("INIT|{name}|1|2|3|4|5\n");
    for case in case_li {
      let id = if case.id() == "zh_doc" {
        unsupported
      } else {
        case.id()
      };
      writeln!(text, "CASE|{name}|{id}|1.2|3|4")?;
    }
    assert!(parse_worker_output(name, case_li, &text).is_err(), "{name}");
  }
  Ok(())
}

#[test]
fn reject_corrupt_or_misattributed_records() {
  let (name, cases) = McutStream::SPEC;
  let mut valid = format!("INIT|{name}|1|2|3|4|5\n");
  for case in cases {
    valid.push_str(&format!("CASE|{name}|{}|1.2|3|4\n", case.id()));
  }
  for broken in [
    valid.replacen(name, "bad-engine", 1),
    valid.replacen("1.2", "NaN", 1),
    valid.replacen("1.2", "-1", 1),
    valid.replacen("|4|5", "|18446744073709551616|5", 1),
    valid.replacen("|4|5", "|4|-1", 1),
    valid.lines().skip(1).collect::<Vec<_>>().join("\n"),
    format!("{valid}{valid}"),
  ] {
    assert!(parse_worker_output(name, cases, &broken).is_err());
  }
}
