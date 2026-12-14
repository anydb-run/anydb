//! `MariaDbSqlMode` parsing, policy projection and pushdown guard tests.

use anydb_sql_dialect::{
  DivByZeroMode, MariaDbDialect, MariaDbSqlMode, PushdownFeature, SessionMode, SqlDialect,
};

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

#[test]
fn default_mode_matches_the_static_pushdown_table() {
  for feature in [
    PushdownFeature::DivExpr,
    PushdownFeature::ConcatExpr,
    PushdownFeature::EmptyStringNull,
    PushdownFeature::CaseInsensitiveLike,
    PushdownFeature::UnsignedInt,
    PushdownFeature::FloatOrderNaN,
    PushdownFeature::NonBinaryCollation,
    PushdownFeature::IntDiv,
  ] {
    assert_eq!(
      MariaDbDialect::tikv_pushdown_safe(feature, SessionMode::default()),
      MariaDbDialect::pushdown_safe(MariaDbSqlMode::DEFAULT, feature),
      "default mode must project the static answer for {feature:?}"
    );
  }
}

#[test]
fn the_dialect_entry_point_follows_the_session_mode() {
  // A session that enables `PIPES_AS_CONCAT` makes `||` concatenation
  // equivalent, so TiKV may evaluate it.
  let pipes = SessionMode::from(MariaDbSqlMode::DEFAULT | MariaDbSqlMode::PIPES_AS_CONCAT);
  assert!(MariaDbDialect::tikv_pushdown_safe(
    PushdownFeature::ConcatExpr,
    pipes
  ));

  // A session that drops every strictness flag no longer raises
  // `ER_DIVISION_BY_ZERO`, so TiKV's NULL-on-zero-division matches.
  let relaxed = SessionMode::from(MariaDbSqlMode::EMPTY);
  assert!(MariaDbDialect::tikv_pushdown_safe(
    PushdownFeature::DivExpr,
    relaxed
  ));
  assert!(!MariaDbDialect::tikv_pushdown_safe(
    PushdownFeature::ConcatExpr,
    relaxed
  ));
}

#[test]
fn pipes_as_concat_controls_concat_pushdown() {
  assert!(!MariaDbDialect::pushdown_safe(
    MariaDbSqlMode::DEFAULT,
    PushdownFeature::ConcatExpr
  ));
  assert!(MariaDbDialect::pushdown_safe(
    MariaDbSqlMode::DEFAULT | MariaDbSqlMode::PIPES_AS_CONCAT,
    PushdownFeature::ConcatExpr
  ));
  // `||` is logical `OR` unless the flag is set, so TiKV concatenation is not
  // equivalent under the default mode.
  assert!(!MariaDbSqlMode::DEFAULT.pipes_as_concat());
  assert!(!MariaDbDialect::tikv_pushdown_safe(
    PushdownFeature::ConcatExpr,
    SessionMode::default()
  ));
}

#[test]
fn strict_error_division_is_not_pushable_but_permissive_division_is() {
  assert!(!MariaDbDialect::pushdown_safe(
    MariaDbSqlMode::DEFAULT,
    PushdownFeature::DivExpr
  ));
  assert!(MariaDbDialect::pushdown_safe(
    MariaDbSqlMode::PIPES_AS_CONCAT,
    PushdownFeature::DivExpr
  ));
  assert!(!MariaDbDialect::pushdown_safe(
    MariaDbSqlMode::STRICT_ALL_TABLES,
    PushdownFeature::IntDiv
  ));
}

#[test]
fn non_binary_collation_and_nan_order_stay_local_for_every_mode() {
  for mode in [
    MariaDbSqlMode::EMPTY,
    MariaDbSqlMode::DEFAULT,
    MariaDbSqlMode::DEFAULT | MariaDbSqlMode::PIPES_AS_CONCAT,
  ] {
    assert!(!MariaDbDialect::pushdown_safe(
      mode,
      PushdownFeature::NonBinaryCollation
    ));
    assert!(!MariaDbDialect::pushdown_safe(
      mode,
      PushdownFeature::FloatOrderNaN
    ));
    assert!(MariaDbDialect::pushdown_safe(
      mode,
      PushdownFeature::UnsignedInt
    ));
    assert!(MariaDbDialect::pushdown_safe(
      mode,
      PushdownFeature::EmptyStringNull
    ));
  }
}
