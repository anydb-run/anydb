//! Behavior coverage of the shared dialect doubles.

use std::error;

use anydb_base::OwnedDatum;
use anydb_runtime_mock::{MockCursor, MockFailure, MockHost, MockOutcome, MockPacketIo};

type TestResult = Result<(), Box<dyn error::Error>>;

fn row(value: i64) -> Vec<OwnedDatum> {
  vec![OwnedDatum::Int8(value)]
}

#[test]
fn cursor_advances_once_per_row() {
  let mut cursor = MockCursor::new(vec![row(1), row(2)]);
  assert_eq!(cursor.remaining(), 2);
  assert_eq!(cursor.next_row(), Some(row(1)));
  assert_eq!(cursor.next_row(), Some(row(2)));
  assert_eq!(cursor.next_row(), None);
  assert_eq!(cursor.row_count(), 2);
  assert_eq!(cursor.remaining(), 0);
}

#[test]
fn scalar_cursor_holds_one_row() {
  let mut cursor = MockCursor::from_scalar_row(row(7));
  assert_eq!(cursor.next_row(), Some(row(7)));
  assert_eq!(cursor.next_row(), None);
  assert_eq!(cursor.row_count(), 1);
}

#[test]
fn outcome_parses_the_trailing_tag_count() {
  let update = MockOutcome::tagged("UPDATE 3");
  assert_eq!(update.row_count(), 3);
  let set = MockOutcome::result(vec![String::from("v")], vec![row(1), row(2)]);
  assert_eq!(set.row_count(), 2);
  assert_eq!(set.col_name_li, vec![String::from("v")]);
  let unnamed = MockOutcome::rows(vec![row(9)]);
  assert_eq!(unnamed.row_count(), 1);
}

#[test]
fn plan_cache_dedupes_statement_texts() {
  let mut host = MockHost::new();
  let first = host.plan_id("SELECT 1");
  let second = host.plan_id("SELECT 2");
  let again = host.plan_id("SELECT 1");
  assert_eq!(first, 0);
  assert_eq!(second, 1);
  assert_eq!(again, first);
  assert_eq!(host.prepare_cnt, 3);
  assert_eq!(host.plan_li.len(), 2);
  assert_eq!(host.plan_sql(second), Some("SELECT 2"));
  assert_eq!(host.plan_sql(9), None);
}

#[test]
fn record_exec_consumes_queued_outcomes_in_order() {
  let mut host = MockHost::new().with_outcome(MockOutcome::tagged("UPDATE 5"));
  host.push_outcome(MockOutcome::tagged("DELETE 1"));
  let outcome = host.record_exec("UPDATE t SET v = 1", &[]);
  assert_eq!(outcome.row_count(), 5);
  let drained = host.record_exec("UPDATE t SET v = 2", &[]);
  assert_eq!(drained.row_count(), 1);
  let fallback = host.record_exec("DELETE FROM t", &[]);
  assert_eq!(fallback.tag, "OK");
  assert_eq!(host.exec_li.len(), 3);
}

#[test]
fn exec_maps_queued_failure_before_row_counts() -> TestResult {
  let mut host = MockHost::new();
  host.queue_exec(4);
  host.queue_fail("42501", "permission denied");
  let err = host.exec("DELETE FROM t", &[]).expect_err("queued failure");
  assert_eq!(err.sqlstate, "42501");
  assert_eq!(err.message, "permission denied");
  let ok = host
    .exec("DELETE FROM t", &[])
    .expect("second exec succeeds");
  assert_eq!(ok, 4);
  assert_eq!(MockFailure::default().sqlstate, String::new());
  Ok(())
}

#[test]
fn cursor_open_resolves_tables_then_queues() {
  let mut host = MockHost::new();
  host.set_row_li("orders", vec![row(1)]);
  host.queue_cursor(vec![row(2)]);
  let mut matched = host.open_cursor("SELECT * FROM orders", &[]);
  assert_eq!(matched.next_row(), Some(row(1)));
  let mut queued = host.open_cursor("SELECT 1", &[]);
  assert_eq!(queued.next_row(), Some(row(2)));
  let mut empty = host.open_cursor("SELECT 2", &[]);
  assert_eq!(empty.next_row(), None);
  assert_eq!(host.open_li.len(), 3);
  assert_eq!(host.exec_li.len(), 0);
}

#[test]
fn outcome_cursor_replays_queued_rows() {
  let mut host = MockHost::new();
  host.push_outcome(MockOutcome::result(
    vec![String::from("v")],
    vec![row(3), row(4)],
  ));
  let mut cursor = host.open_outcome_cursor("SELECT v FROM t", &[]);
  assert_eq!(cursor.next_row(), Some(row(3)));
  assert_eq!(cursor.remaining(), 1);
}

#[test]
fn savepoint_and_txn_counters_track_depth() {
  let mut host = MockHost::new();
  host.push_savepoint();
  host.push_savepoint();
  host.rollback_savepoint();
  host.release_savepoint();
  host.commit();
  host.rollback();
  host.emit_notice("01000", "hint");
  assert_eq!(host.push_cnt, 2);
  assert_eq!(host.rollback_savepoint_cnt, 1);
  assert_eq!(host.release_cnt, 1);
  assert_eq!(host.savepoint_depth, 0);
  assert_eq!(host.max_savepoint_depth, 2);
  assert_eq!(host.commit_cnt, 1);
  assert_eq!(host.rollback_cnt, 1);
  assert_eq!(
    host.notice_li,
    vec![(String::from("01000"), String::from("hint"))]
  );
}

#[test]
fn packet_io_replays_replies_and_records_writes() -> TestResult {
  let (mut io, writes) = MockPacketIo::new(vec![b"a".to_vec(), b"b".to_vec()]);
  assert_eq!(io.next_reply(), Some(b"a".to_vec()));
  io.write_packet(b"SET x");
  assert_eq!(io.write_cnt(), 1);
  assert_eq!(io.next_reply(), Some(b"b".to_vec()));
  assert_eq!(io.next_reply(), None);
  assert_eq!(writes.borrow().len(), 1);
  assert_eq!(io.write_snapshot(), vec![b"SET x".to_vec()]);
  Ok(())
}
