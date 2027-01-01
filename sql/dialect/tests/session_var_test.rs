//! Four-layer session variables and `SET LOCAL` transaction semantics.

use anydb_base::{DatabaseId, OrgId};
use anydb_sql_dialect::{
  DivByZeroMode, MariaDbDialect, MariaDbSqlMode, SQL_MODE_VAR, SessionVarStore, TxnIsolation,
  TxnSetting, VarValue,
};

fn store() -> SessionVarStore<MariaDbDialect> {
  SessionVarStore::new(OrgId::new(1), DatabaseId::new(2))
}

#[test]
fn resolution_prefers_the_most_specific_layer() {
  let mut vars = store();
  vars.set_global("work_mem", VarValue::Int(4));
  vars.set_scope("work_mem", VarValue::Int(8));
  vars.set_session("work_mem", VarValue::Int(16));
  assert_eq!(vars.get("work_mem").and_then(VarValue::as_i64), Some(16));

  vars.begin_txn();
  assert!(vars.set_local("work_mem", VarValue::Int(32)));
  assert_eq!(vars.get("work_mem").and_then(VarValue::as_i64), Some(32));
  vars.end_txn(true);
  assert_eq!(vars.get("work_mem").and_then(VarValue::as_i64), Some(16));

  vars.reset_session("work_mem");
  assert_eq!(vars.get("work_mem").and_then(VarValue::as_i64), Some(8));

  // Rebinding the database drops the previous org/database layer.
  vars.bind_scope(OrgId::new(1), DatabaseId::new(3));
  assert_eq!(vars.get("work_mem").and_then(VarValue::as_i64), Some(4));
  assert_eq!(vars.org_id(), OrgId::new(1));
  assert_eq!(vars.db_id(), DatabaseId::new(3));
}

#[test]
fn set_local_outside_a_transaction_is_ignored() {
  let mut vars = store();
  assert!(!vars.set_local("work_mem", VarValue::Int(1)));
  assert!(vars.get("work_mem").is_none());
  assert!(!vars.savepoint("s"));
  assert!(!vars.rollback_to("s"));
}

#[test]
fn commit_discards_local_value_and_keeps_session_value() {
  let mut vars = store();
  vars.begin_txn();
  assert!(vars.set_local("statement_timeout", VarValue::Int(1_000)));
  vars.set_session("timezone", VarValue::from("UTC"));
  assert!(vars.in_txn());
  vars.end_txn(true);

  assert!(!vars.in_txn());
  assert!(vars.get("statement_timeout").is_none());
  assert_eq!(vars.get_str("timezone"), Some("UTC"));
  assert_eq!(vars.savepoint_cnt(), 0);
}

#[test]
fn savepoint_rollback_restores_both_layers_and_stays_reusable() {
  let mut vars = store();
  vars.set_session("timezone", VarValue::from("UTC"));
  vars.begin_txn();
  vars.set_local("work_mem", VarValue::Int(1));
  assert!(vars.savepoint("before"));
  vars.set_local("work_mem", VarValue::Int(2));
  vars.set_session("timezone", VarValue::from("Asia/Shanghai"));

  assert!(vars.rollback_to("before"));
  assert_eq!(vars.get("work_mem").and_then(VarValue::as_i64), Some(1));
  assert_eq!(vars.get_str("timezone"), Some("UTC"));
  assert_eq!(vars.savepoint_cnt(), 1);

  // The savepoint survived, so a second rollback still resolves.
  assert!(vars.rollback_to("before"));
  vars.end_txn(false);
  assert!(vars.get("work_mem").is_none());
  assert_eq!(vars.get_str("timezone"), Some("UTC"));
}

#[test]
fn rollback_undoes_session_writes_made_after_the_savepoint() {
  let mut vars = store();
  vars.begin_txn();
  vars.savepoint("outer");
  vars.savepoint("inner");
  vars.set_session(
    "search_path",
    VarValue::TextList(vec!["app".to_owned(), "public".to_owned()]),
  );
  vars.set_local("work_mem", VarValue::Int(9));

  assert!(vars.rollback_to("inner"));
  // `SET` after `inner` disappeared; both savepoints stay open.
  assert!(vars.get("search_path").is_none());
  assert!(vars.get("work_mem").is_none());
  assert_eq!(vars.savepoint_cnt(), 2);

  vars.set_session("search_path", VarValue::from("app"));
  assert!(vars.rollback_to("outer"));
  assert!(vars.get("search_path").is_none());
  vars.end_txn(true);
}

#[test]
fn release_keeps_effects_and_forgets_the_name() {
  let mut vars = store();
  vars.begin_txn();
  assert!(vars.savepoint("keep"));
  vars.set_local("work_mem", VarValue::Int(5));
  assert!(vars.release_savepoint("keep"));
  assert_eq!(vars.savepoint_cnt(), 0);
  assert!(!vars.rollback_to("keep"));
  assert_eq!(vars.get("work_mem").and_then(VarValue::as_i64), Some(5));
  vars.end_txn(false);
  assert!(vars.get("work_mem").is_none());
}

#[test]
fn session_set_supersedes_a_previous_local_value() {
  let mut vars = store();
  vars.set_session("work_mem", VarValue::Int(4));
  vars.begin_txn();
  vars.set_local("work_mem", VarValue::Int(64));
  vars.set_session("work_mem", VarValue::Int(8));
  assert_eq!(vars.get("work_mem").and_then(VarValue::as_i64), Some(8));
  // Aborting restores both the session value and the superseded local value,
  // then discards the local layer wholesale.
  vars.end_txn(false);
  assert_eq!(vars.get("work_mem").and_then(VarValue::as_i64), Some(4));
}

#[test]
fn reset_supersedes_a_pending_local_value() {
  let mut vars = store();
  vars.set_global("search_path", VarValue::from("global"));
  vars.begin_txn();
  assert!(vars.set_local("search_path", VarValue::from("private")));
  vars.reset_session("search_path");
  // The reset is a session-level default, so it outranks the local override.
  assert_eq!(vars.get_str("search_path"), Some("global"));
  vars.end_txn(false);
  assert_eq!(vars.get_str("search_path"), Some("global"));
}

#[test]
fn mariadb_sql_mode_is_typed_and_drives_division_policy() {
  let mut vars = store();
  assert_eq!(vars.sql_mode(), Ok(None));
  assert_eq!(vars.div_by_zero_mode(), Ok(DivByZeroMode::NullWarning));

  vars.set_sql_mode(MariaDbSqlMode::DEFAULT);
  assert_eq!(vars.sql_mode(), Ok(Some(MariaDbSqlMode::DEFAULT)));
  assert_eq!(vars.div_by_zero_mode(), Ok(DivByZeroMode::Error));
  assert_eq!(
    vars.get(SQL_MODE_VAR),
    Some(&VarValue::SqlMode(MariaDbSqlMode::DEFAULT))
  );

  // A text form still resolves, so a session read from the wire can seed it.
  vars.set_session(
    SQL_MODE_VAR,
    VarValue::from("STRICT_ALL_TABLES,NO_ZERO_DATE"),
  );
  let mode = vars
    .sql_mode()
    .expect("valid sql_mode text")
    .expect("parsed sql_mode");
  assert!(mode.is_strict());
  assert!(mode.no_zero_date());
  assert!(!mode.pipes_as_concat());

  vars.set_session(
    SQL_MODE_VAR,
    VarValue::TextList(vec![
      "STRICT_TRANS_TABLES".to_owned(),
      "ERROR_FOR_DIVISION_BY_ZERO".to_owned(),
    ]),
  );
  let list_mode = vars
    .sql_mode()
    .expect("valid sql_mode text list")
    .expect("parsed sql_mode list");
  assert_eq!(list_mode, MariaDbSqlMode::DEFAULT);
  assert_eq!(vars.div_by_zero_mode(), Ok(DivByZeroMode::Error));
}

#[test]
fn set_sql_mode_text_rejects_unknown_flags_and_keeps_the_previous_mode() {
  let mut vars = store();
  vars.set_sql_mode(MariaDbSqlMode::DEFAULT);
  let err = vars
    .set_sql_mode_text("STRICT_ALL_TABLES,NOT_A_REAL_MODE")
    .expect_err("unknown flag is rejected at the write boundary");
  assert_eq!(err.name(), "NOT_A_REAL_MODE");
  assert_eq!(err.to_string(), "unknown sql_mode flag `NOT_A_REAL_MODE`");
  assert_eq!(vars.sql_mode(), Ok(Some(MariaDbSqlMode::DEFAULT)));

  let mode = vars
    .set_sql_mode_text("STRICT_ALL_TABLES,NO_ZERO_DATE")
    .expect("modelled flags are accepted");
  assert!(mode.is_strict());
  assert!(mode.no_zero_date());
  assert_eq!(vars.sql_mode(), Ok(Some(mode)));
}

#[test]
fn sql_mode_rejects_unknown_flags_in_text_and_text_list() {
  let mut vars = store();
  vars.set_session(
    SQL_MODE_VAR,
    VarValue::from("STRICT_ALL_TABLES,UNKNOWN_TEXT_FLAG"),
  );
  let text_err = vars
    .sql_mode()
    .expect_err("unknown text flag must fail closed");
  assert_eq!(text_err.name(), "UNKNOWN_TEXT_FLAG");
  let div_err = vars
    .div_by_zero_mode()
    .expect_err("div_by_zero_mode must propagate unknown sql_mode");
  assert_eq!(div_err.name(), "UNKNOWN_TEXT_FLAG");

  vars.set_session(
    SQL_MODE_VAR,
    VarValue::TextList(vec![
      "STRICT_ALL_TABLES".to_owned(),
      "UNKNOWN_LIST_FLAG".to_owned(),
    ]),
  );
  let list_err = vars
    .sql_mode()
    .expect_err("unknown text list flag must fail closed");
  assert_eq!(list_err.name(), "UNKNOWN_LIST_FLAG");
  let div_list_err = vars
    .div_by_zero_mode()
    .expect_err("div_by_zero_mode must propagate unknown text list flag");
  assert_eq!(div_list_err.name(), "UNKNOWN_LIST_FLAG");
}

#[test]
fn transaction_setting_round_trips_through_the_session_layer() {
  let mut vars = store();
  assert!(vars.txn_setting().is_none());
  let setting = TxnSetting::new()
    .with_isolation(TxnIsolation::Serializable)
    .with_read_only(true)
    .with_lock_wait_ms(250);
  vars.set_txn_default(setting);
  assert_eq!(vars.txn_setting(), Some(&setting));
  assert_eq!(setting.isolation, TxnIsolation::Serializable);
}

#[test]
fn set_transaction_writes_the_local_layer_only() {
  let mut vars = store();
  let default = TxnSetting::new();
  vars.set_txn_default(default);

  assert!(!vars.set_txn_setting(TxnSetting::new().with_read_only(true)));
  vars.begin_txn();
  assert!(vars.set_txn_setting(TxnSetting::new().with_read_only(true)));
  assert_eq!(
    vars.txn_setting().map(|setting| setting.read_only),
    Some(true)
  );
  // Committing discards the transaction-local setting but keeps the default.
  vars.end_txn(true);
  assert_eq!(vars.txn_setting(), Some(&default));
}

#[test]
fn reset_local_hides_the_session_value_until_commit() {
  let mut vars = store();
  vars.set_global("custom", VarValue::from("global"));
  vars.set_session("custom", VarValue::from("session"));
  vars.begin_txn();

  assert!(vars.reset_local("custom"));
  // The tombstone hides local and session, so the lower default wins.
  assert_eq!(vars.get_str("custom"), Some("global"));
  vars.end_txn(true);
  // Committing drops the tombstone and keeps the session value.
  assert_eq!(vars.get_str("custom"), Some("session"));

  // Without a default the tombstone must not fall through to the session.
  vars.set_global("custom", VarValue::from("global"));
  vars.begin_txn();
  vars.set_session("only_session", VarValue::from("value"));
  assert!(vars.reset_local("only_session"));
  assert!(vars.get("only_session").is_none());
  vars.end_txn(true);
  assert_eq!(vars.get_str("only_session"), Some("value"));
}

#[test]
fn savepoint_rollback_restores_a_nested_reset_local() {
  let mut vars = store();
  vars.set_session("custom", VarValue::from("session"));
  vars.begin_txn();
  assert!(vars.set_local("custom", VarValue::from("local")));
  assert!(vars.savepoint("outer"));
  assert!(vars.reset_local("custom"));
  assert!(vars.get("custom").is_none());
  assert!(vars.savepoint("inner"));
  assert!(vars.set_local("custom", VarValue::from("inner")));
  assert_eq!(vars.get_str("custom"), Some("inner"));

  assert!(vars.rollback_to("inner"));
  assert!(vars.get("custom").is_none());
  assert!(vars.rollback_to("outer"));
  assert_eq!(vars.get_str("custom"), Some("local"));
  vars.end_txn(true);
  assert_eq!(vars.get_str("custom"), Some("session"));
}

#[test]
fn guc_names_are_case_insensitive_across_layers() {
  let mut vars = store();
  vars.set_session("TimeZone", VarValue::from("UTC"));
  assert_eq!(vars.get_str("timezone"), Some("UTC"));
  vars.begin_txn();
  assert!(vars.set_local("TIMEZONE", VarValue::from("Asia/Shanghai")));
  assert_eq!(vars.get_str("TimeZone"), Some("Asia/Shanghai"));
  vars.reset_session("timeZone");
  assert!(vars.get("timezone").is_none());
  vars.end_txn(false);
  // Rolling back restores the session value the reset removed.
  assert_eq!(vars.get_str("TimeZone"), Some("UTC"));
}

#[test]
fn nested_begin_does_not_clear_the_outer_rollback_history() {
  let mut vars = store();
  vars.set_session("custom", VarValue::from("session"));
  vars.begin_txn();
  assert!(vars.set_local("custom", VarValue::from("outer")));
  assert!(vars.savepoint("keep"));
  // A re-entrant begin is a no-op, so the savepoint and undo stack survive.
  vars.begin_txn();
  assert_eq!(vars.savepoint_cnt(), 1);
  assert_eq!(vars.get_str("custom"), Some("outer"));
  assert!(vars.rollback_to("keep"));
  assert_eq!(vars.get_str("custom"), Some("outer"));
  vars.end_txn(true);
  assert_eq!(vars.get_str("custom"), Some("session"));
}

#[test]
fn visible_value_is_unique_and_ordered_by_name() {
  let mut vars = store();
  vars.set_global("b", VarValue::Int(1));
  vars.set_global("a", VarValue::Int(1));
  vars.set_scope("b", VarValue::Int(2));
  vars.set_session("c", VarValue::Int(3));

  let visible = vars.visible_li();
  let key_li: Vec<&str> = visible.iter().map(|(key, _)| *key).collect();
  assert_eq!(key_li, ["a", "b", "c"]);
  let b = visible.iter().find(|(key, _)| *key == "b");
  assert_eq!(b.and_then(|(_, value)| value.as_i64()), Some(2));
}
