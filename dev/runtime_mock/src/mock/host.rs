//! Recording and queueing core shared by the dialect host doubles.
//!
//! The core owns every cross-dialect behavior: statement recording, the plan
//! cache, savepoint and transaction counters, notice capture, outcome and row
//! queues and injected failures. A dialect wrapper keeps only its SPI trait
//! projection, so no routine host state machine is copied per engine.

use std::collections::VecDeque;

use anydb_base::OwnedDatum;

use crate::mock::cursor::{MockCursor, MockOutcome, MockRowSet};

/// One queued host failure raised by the next statement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MockFailure {
  /// SQLSTATE raised to the routine.
  pub sqlstate: String,
  /// Diagnostic message.
  pub message: String,
}

impl MockFailure {
  /// Builds one failure.
  #[must_use]
  pub fn new(sqlstate: &str, message: &str) -> Self {
    Self {
      sqlstate: sqlstate.to_owned(),
      message: message.to_owned(),
    }
  }
}

/// Recording and queueing core of the shared host double.
#[derive(Debug, Clone, Default)]
pub struct MockHost {
  /// Executed statements in order: SQL text plus bound parameters.
  pub exec_li: Vec<(String, Vec<OwnedDatum>)>,
  /// Opened cursor statements in order.
  pub open_li: Vec<(String, Vec<OwnedDatum>)>,
  /// Host expressions evaluated outside a statement.
  pub eval_li: Vec<(String, Vec<OwnedDatum>)>,
  /// Notices in order: SQLSTATE and message.
  pub notice_li: Vec<(String, String)>,
  /// Prepared statement texts, indexed by plan id.
  pub plan_li: Vec<String>,
  /// `prepare` calls, including cache hits.
  pub prepare_cnt: u32,
  /// Commit calls.
  pub commit_cnt: u32,
  /// Rollback calls.
  pub rollback_cnt: u32,
  /// `push_savepoint` calls.
  pub push_cnt: u32,
  /// `release_savepoint` calls.
  pub release_cnt: u32,
  /// `rollback_savepoint` calls.
  pub rollback_savepoint_cnt: u32,
  /// Current savepoint depth.
  pub savepoint_depth: usize,
  /// Deepest savepoint depth observed.
  pub max_savepoint_depth: usize,
  /// Queued outcomes consumed by execution, most urgent first.
  pub pending_li: VecDeque<MockOutcome>,
  /// Queued affected-row counts, consumed by `exec` before the zero default.
  pub exec_queue: VecDeque<u64>,
  /// Queued cursor row sets, consumed when no table key matches.
  pub cursor_queue: VecDeque<Vec<Vec<OwnedDatum>>>,
  /// Row sets matched by exact SQL text or substring, checked before queues.
  pub table_li: Vec<(String, MockRowSet)>,
  /// Queued failures raised by the next `exec` call.
  pub fail_li: VecDeque<MockFailure>,
}

impl MockHost {
  /// Creates an empty host.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Queues one execution result and returns the host.
  #[must_use]
  pub fn with_outcome(mut self, outcome: MockOutcome) -> Self {
    self.pending_li.push_back(outcome);
    self
  }

  /// Queues one execution result.
  pub fn push_outcome(&mut self, outcome: MockOutcome) {
    self.pending_li.push_back(outcome);
  }

  /// Queues one affected-row count for the next statement.
  pub fn queue_exec(&mut self, row_cnt: u64) {
    self.exec_queue.push_back(row_cnt);
  }

  /// Queues one cursor row set for the next unmatched open.
  pub fn queue_cursor(&mut self, row_li: MockRowSet) {
    self.cursor_queue.push_back(row_li);
  }

  /// Queues rows served for every statement whose text contains `key`.
  pub fn set_row_li(&mut self, key: &str, row_li: MockRowSet) {
    self.table_li.push((key.to_owned(), row_li));
  }

  /// Queues one failure raised by the next `exec` call.
  pub fn queue_fail(&mut self, sqlstate: &str, message: &str) {
    self.fail_li.push_back(MockFailure::new(sqlstate, message));
  }

  /// Records one host expression evaluation.
  pub fn record_eval(&mut self, sql: &str, param_li: &[OwnedDatum]) {
    self.eval_li.push((sql.to_owned(), param_li.to_vec()));
  }

  /// Records one notice.
  pub fn emit_notice(&mut self, sqlstate: &str, message: &str) {
    self
      .notice_li
      .push((sqlstate.to_owned(), message.to_owned()));
  }

  /// Resolves the plan id of `sql`, counting and caching every prepare.
  pub fn plan_id(&mut self, sql: &str) -> u32 {
    self.prepare_cnt += 1;
    if let Some(idx) = self.plan_li.iter().position(|cached| cached == sql) {
      return idx as u32;
    }
    let id = self.plan_li.len() as u32;
    self.plan_li.push(sql.to_owned());
    id
  }

  /// Resolves the statement text of one cached plan id.
  #[must_use]
  pub fn plan_sql(&self, plan: u32) -> Option<&str> {
    self.plan_li.get(plan as usize).map(String::as_str)
  }

  /// Records one statement execution, consuming its queued outcome.
  ///
  /// A drained queue yields the deterministic `OK` tag, so a test never
  /// depends on pre-queued results it did not ask for.
  pub fn record_exec(&mut self, sql: &str, param_li: &[OwnedDatum]) -> MockOutcome {
    self.exec_li.push((sql.to_owned(), param_li.to_vec()));
    self
      .pending_li
      .pop_front()
      .unwrap_or_else(|| MockOutcome::tagged("OK"))
  }

  /// Executes one statement, raising the next queued failure if any.
  ///
  /// # Errors
  ///
  /// Returns the queued failure before any row count.
  pub fn exec(&mut self, sql: &str, param_li: &[OwnedDatum]) -> Result<u64, MockFailure> {
    self.exec_li.push((sql.to_owned(), param_li.to_vec()));
    if let Some(fail) = self.fail_li.pop_front() {
      return Err(fail);
    }
    Ok(self.exec_queue.pop_front().unwrap_or(0))
  }

  /// Records one cursor open over the queued outcome rows.
  #[must_use]
  pub fn open_outcome_cursor(&mut self, sql: &str, param_li: &[OwnedDatum]) -> MockCursor {
    MockCursor::new(self.record_exec(sql, param_li).row_li)
  }

  /// Records one cursor open, resolving rows from tables then queues.
  #[must_use]
  pub fn open_cursor(&mut self, sql: &str, param_li: &[OwnedDatum]) -> MockCursor {
    self.open_li.push((sql.to_owned(), param_li.to_vec()));
    MockCursor::new(self.resolve_row_li(sql))
  }

  /// Resolves the row set of `sql`: exact key, substring key, then queue.
  #[must_use]
  pub fn resolve_row_li(&mut self, sql: &str) -> MockRowSet {
    if let Some((_, row_li)) = self.table_li.iter().find(|(key, _)| key == sql) {
      return row_li.clone();
    }
    if let Some((_, row_li)) = self
      .table_li
      .iter()
      .find(|(key, _)| sql.contains(key.as_str()))
    {
      return row_li.clone();
    }
    self.cursor_queue.pop_front().unwrap_or_default()
  }

  /// Opens one savepoint.
  pub fn push_savepoint(&mut self) {
    self.push_cnt += 1;
    self.savepoint_depth += 1;
    self.max_savepoint_depth = self.max_savepoint_depth.max(self.savepoint_depth);
  }

  /// Releases one savepoint.
  pub fn release_savepoint(&mut self) {
    self.release_cnt += 1;
    self.savepoint_depth = self.savepoint_depth.saturating_sub(1);
  }

  /// Rolls back one savepoint.
  pub fn rollback_savepoint(&mut self) {
    self.rollback_savepoint_cnt += 1;
    self.savepoint_depth = self.savepoint_depth.saturating_sub(1);
  }

  /// Commits the transaction.
  pub fn commit(&mut self) {
    self.commit_cnt += 1;
  }

  /// Rolls back the transaction.
  pub fn rollback(&mut self) {
    self.rollback_cnt += 1;
  }
}
