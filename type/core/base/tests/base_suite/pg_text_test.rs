//! PostgreSQL boolean, UTC offset and SQL literal text parsing.

use anydb_base::{parse_fixed_offset, parse_pg_bool, unescape_sql_literal_inner};

#[test]
fn pg_bool_accepts_every_spelling_case_insensitively() {
  for raw in [
    "t", "T", "true", "TRUE", "True", "yes", "YES", "y", "Y", "on", "ON", "1",
  ] {
    assert_eq!(parse_pg_bool(raw), Some(true), "{raw:?}");
  }
  for raw in [
    "f", "F", "false", "FALSE", "False", "no", "NO", "n", "N", "off", "OFF", "0",
  ] {
    assert_eq!(parse_pg_bool(raw), Some(false), "{raw:?}");
  }
}

#[test]
fn pg_bool_trims_surrounding_whitespace() {
  assert_eq!(parse_pg_bool("  true\t"), Some(true));
  assert_eq!(parse_pg_bool("\n off "), Some(false));
  assert_eq!(parse_pg_bool("  1  "), Some(true));
}

#[test]
fn pg_bool_rejects_empty_partial_and_non_ascii_spellings() {
  for raw in [
    "",
    " ",
    "2",
    "-1",
    "tru",
    "ye",
    "of",
    "nope",
    "truee",
    "0.0",
    "true false",
    "t\u{00e9}",
  ] {
    assert_eq!(parse_pg_bool(raw), None, "{raw:?}");
  }
}

#[test]
fn fixed_offset_accepts_every_documented_form() {
  assert_eq!(parse_fixed_offset("+0"), Some(0));
  assert_eq!(parse_fixed_offset("-0"), Some(0));
  assert_eq!(parse_fixed_offset("+8"), Some(28_800));
  assert_eq!(parse_fixed_offset("-8"), Some(-28_800));
  assert_eq!(parse_fixed_offset("+08"), Some(28_800));
  assert_eq!(parse_fixed_offset("+0800"), Some(28_800));
  assert_eq!(parse_fixed_offset("+1234"), Some(45_240));
  assert_eq!(parse_fixed_offset("+08:30"), Some(30_600));
  assert_eq!(parse_fixed_offset("-05:30"), Some(-19_800));
  assert_eq!(parse_fixed_offset("+08:30:15"), Some(30_615));
  assert_eq!(parse_fixed_offset(" +08:30 "), Some(30_600));
  assert_eq!(parse_fixed_offset("+15:59:59"), Some(57_599));
  assert_eq!(parse_fixed_offset("-15:59:59"), Some(-57_599));
}

#[test]
fn fixed_offset_rejects_malformed_and_out_of_range_offsets() {
  for raw in [
    "",
    "+",
    "-",
    "08",
    "+000",
    "+08000",
    "+080",
    "+8:3",
    "+08:-30",
    "+08:30:5",
    "+08:30:15:01",
    "+08:",
    "+08::00",
    "+16",
    "+15:60",
    "+15:59:60",
    "+99:00",
    "+0x8",
    "+ 8",
  ] {
    assert_eq!(parse_fixed_offset(raw), None, "{raw:?}");
  }
}

#[test]
fn sql_literal_inner_collapses_doubled_quotes() {
  assert_eq!(unescape_sql_literal_inner("plain"), "plain");
  assert_eq!(unescape_sql_literal_inner("o''hare"), "o'hare");
  assert_eq!(unescape_sql_literal_inner("''"), "'");
  assert_eq!(unescape_sql_literal_inner("a''''b"), "a''b");
  assert_eq!(unescape_sql_literal_inner(""), "");
}
