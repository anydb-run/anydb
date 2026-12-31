//! Tests for `GV4_100`: explicit statement-timeout abort state.

use anydb_plugin_core::{PluginAbort, SQLSTATE_QUERY_CANCELED, err_sqlstate, plugin_err};

#[test]
fn timed_out_abort_reports_statement_timeout_without_clock() {
  let abort = PluginAbort::timed_out();
  assert!(abort.is_aborted(), "an expired deadline must report abort");
  assert_eq!(
    abort.message(),
    "canceling statement due to statement timeout"
  );
  assert_eq!(abort.sqlstate(), SQLSTATE_QUERY_CANCELED);
  let err = abort
    .check()
    .expect_err("an expired deadline must fail with query_canceled");
  assert_eq!(err_sqlstate(&err), SQLSTATE_QUERY_CANCELED);
  assert_eq!(
    err.to_string(),
    "canceling statement due to statement timeout"
  );
}

#[test]
fn none_abort_stays_inert() {
  let abort = PluginAbort::none();
  assert!(!abort.is_aborted());
  assert!(abort.check().is_ok());
  let err = plugin_err(SQLSTATE_QUERY_CANCELED, abort.message());
  assert_eq!(err.to_string(), "canceling statement due to user request");
}
