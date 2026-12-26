//! `MariaDbSqlMode` parsing and policy projection tests.

use anydb_sql_dialect::{DivByZeroMode, MariaDbSqlMode};

#[test]
fn parse_recognises_every_modelled_flag_and_reports_unknown_names() {
  let raw = "STRICT_ALL_TABLES, NO_ZERO_DATE,NO_ZERO_IN_DATE, ONLY_FULL_GROUP_BY, \
             PIPES_AS_CONCAT, ANSI_QUOTES, NO_UNSIGNED_SUBTRACTION, \
             ERROR_FOR_DIVISION_BY_ZERO, PAD_CHAR_TO_FULL_LENGTH, NO_ENGINE_SUBSTITUTION";
  let (mode, unknown_li) = MariaDbSqlMode::parse(raw);
  assert!(mode.contains(MariaDbSqlMode::STRICT_ALL_TABLES));
  assert!(mode.contains(MariaDbSqlMode::NO_ZERO_DATE));
  assert!(mode.contains(MariaDbSqlMode::NO_ZERO_IN_DATE));
  assert!(mode.contains(MariaDbSqlMode::ONLY_FULL_GROUP_BY));
  assert!(mode.contains(MariaDbSqlMode::PIPES_AS_CONCAT));
  assert!(mode.contains(MariaDbSqlMode::ANSI_QUOTES));
  assert!(mode.contains(MariaDbSqlMode::NO_UNSIGNED_SUBTRACTION));
  assert!(mode.contains(MariaDbSqlMode::ERROR_FOR_DIVISION_BY_ZERO));
  assert!(mode.contains(MariaDbSqlMode::PAD_CHAR_TO_FULL_LENGTH));
  assert_eq!(unknown_li, ["NO_ENGINE_SUBSTITUTION"]);
}

#[test]
fn empty_value_selects_no_flag() {
  let (mode, unknown_li) = MariaDbSqlMode::parse(" , ");
  assert_eq!(mode, MariaDbSqlMode::EMPTY);
  assert!(unknown_li.is_empty());
}

#[test]
fn strictness_and_feature_accessors_follow_the_bitset() {
  let mode = MariaDbSqlMode::STRICT_TRANS_TABLES
    | MariaDbSqlMode::NO_ZERO_DATE
    | MariaDbSqlMode::PIPES_AS_CONCAT;
  assert!(mode.is_strict());
  assert!(mode.no_zero_date());
  assert!(!mode.no_zero_in_date());
  assert!(mode.pipes_as_concat());
  assert!(!mode.ansi_quotes());
  assert!(!mode.no_unsigned_subtraction());
  assert!(!mode.error_for_division_by_zero());
  assert!(!mode.pad_char_to_full_length());
  assert_eq!(
    mode.union(MariaDbSqlMode::STRICT_ALL_TABLES).bits(),
    mode.bits() | MariaDbSqlMode::STRICT_ALL_TABLES.bits()
  );
}

#[test]
fn division_by_zero_escalates_only_under_strict_and_error_flag() {
  let permissive = MariaDbSqlMode::ERROR_FOR_DIVISION_BY_ZERO;
  assert_eq!(permissive.div_by_zero_mode(), DivByZeroMode::NullWarning);

  let strict_only = MariaDbSqlMode::STRICT_TRANS_TABLES;
  assert_eq!(strict_only.div_by_zero_mode(), DivByZeroMode::NullWarning);

  let strict_error =
    MariaDbSqlMode::STRICT_TRANS_TABLES | MariaDbSqlMode::ERROR_FOR_DIVISION_BY_ZERO;
  assert_eq!(strict_error.div_by_zero_mode(), DivByZeroMode::Error);
}
