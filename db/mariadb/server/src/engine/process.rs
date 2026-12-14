//! Live connection registry behind `SHOW [FULL] PROCESSLIST`.
//!
//! Every listener keeps one lock-free registry of its active connections. The
//! registry also mirrors each mutation into the sysview snapshot that
//! `INFORMATION_SCHEMA.PROCESSLIST` renders, so both surfaces stay same-source
//! on the single core.

use std::time::Instant;

use anydb_kv::KvClient;
use anydb_mariadb_sysview::{DictProcess, set_process_row_li};
use ihash::HashMap;

use super::MariaDbEngine;

/// Command label of an idle connection.
pub(crate) const COMMAND_SLEEP: &str = "Sleep";

/// Command label of a connection running a statement.
pub(crate) const COMMAND_QUERY: &str = "Query";

/// One registered live connection row.
#[derive(Clone)]
pub(crate) struct ProcessRow {
  /// Driver connection identifier.
  pub(crate) conn_id: u64,
  /// Authenticated account name.
  pub(crate) user: String,
  /// Peer host address or `%`.
  pub(crate) host: String,
  /// Selected database, empty when none.
  pub(crate) db: String,
  /// Command label, `Sleep` while idle.
  pub(crate) command: &'static str,
  /// Execution stage, `None` while untracked.
  pub(crate) state: Option<String>,
  /// Text of the running statement, `None` while idle.
  pub(crate) info: Option<String>,
  /// Instant the connection entered its current state.
  pub(crate) state_at: Instant,
}

impl ProcessRow {
  /// Whether the connection currently runs a command.
  pub(crate) fn running(&self) -> bool {
    self.command != COMMAND_SLEEP
  }

  /// Whole seconds spent in the current state.
  pub(crate) fn state_secs(&self) -> u64 {
    self.state_at.elapsed().as_secs()
  }
}

/// Registry of every live connection of one listener.
#[derive(Default)]
pub(crate) struct ProcessRegistry {
  /// Live rows keyed by driver connection identifier.
  live: HashMap<u64, ProcessRow>,
}

impl ProcessRegistry {
  /// Inserts one row, or refreshes the stored fields of a resumed connection.
  ///
  /// Returns whether the identifier is new, so resumed parks never inflate the
  /// connection counters.
  fn upsert(&mut self, row: ProcessRow) -> bool {
    let fresh = !self.live.contains_key(&row.conn_id);
    self.live.insert(row.conn_id, row);
    fresh
  }

  /// Removes one row.
  fn remove(&mut self, conn_id: u64) {
    self.live.remove(&conn_id);
  }

  /// Live rows in identifier order.
  fn row_li(&self) -> Vec<ProcessRow> {
    let mut out: Vec<ProcessRow> = self.live.values().cloned().collect();
    out.sort_by_key(|row| row.conn_id);
    out
  }

  /// Number of live connections.
  fn cnt(&self) -> u64 {
    self.live.len() as u64
  }

  /// Number of live connections currently running a command.
  fn running_cnt(&self) -> u64 {
    self.live.values().fold(0_u64, |sum, row| {
      sum.saturating_add(u64::from(row.running()))
    })
  }

  /// Marks one connection as running a command.
  fn begin(&mut self, conn_id: u64, db: &str, command: &'static str, info: Option<String>) {
    if let Some(row) = self.live.get_mut(&conn_id) {
      row.db = db.to_owned();
      row.command = command;
      row.state = None;
      row.info = info;
      row.state_at = Instant::now();
    }
  }

  /// Marks one connection idle.
  fn end(&mut self, conn_id: u64) {
    if let Some(row) = self.live.get_mut(&conn_id) {
      row.command = COMMAND_SLEEP;
      row.state = None;
      row.info = None;
      row.state_at = Instant::now();
    }
  }
}

impl<B: KvClient> MariaDbEngine<B> {
  /// Registers one live connection, returning whether the identifier is new.
  pub(crate) fn process_register(&self, row: ProcessRow) -> bool {
    let fresh = self.process.borrow_mut().upsert(row);
    self.process_publish();
    fresh
  }

  /// Removes one closed connection.
  pub(crate) fn process_unregister(&self, conn_id: u64) {
    self.process.borrow_mut().remove(conn_id);
    self.process_publish();
  }

  /// Marks one connection as running a command.
  pub(crate) fn process_begin(
    &self,
    conn_id: u64,
    db: &str,
    command: &'static str,
    info: Option<String>,
  ) {
    self.process.borrow_mut().begin(conn_id, db, command, info);
    self.process_publish();
  }

  /// Marks one connection idle after its command finished.
  pub(crate) fn process_end(&self, conn_id: u64) {
    self.process.borrow_mut().end(conn_id);
    self.process_publish();
  }

  /// Snapshot of the live rows in identifier order.
  pub(crate) fn process_row_li(&self) -> Vec<ProcessRow> {
    self.process.borrow().row_li()
  }

  /// Number of live connections.
  pub(crate) fn process_cnt(&self) -> u64 {
    self.process.borrow().cnt()
  }

  /// Number of live connections currently running a command.
  pub(crate) fn process_running_cnt(&self) -> u64 {
    self.process.borrow().running_cnt()
  }

  /// Mirrors the registry into the sysview `PROCESSLIST` snapshot.
  ///
  /// Cross-`await` readers render the snapshot, so every mutation re-publishes
  /// it while the `RefCell` guard is still alive.
  fn process_publish(&self) {
    let row_li = self.process.borrow().row_li();
    set_process_row_li(
      row_li
        .iter()
        .map(|row| DictProcess {
          conn_id: row.conn_id,
          user: row.user.clone(),
          host: row.host.clone(),
          db: (!row.db.is_empty()).then(|| row.db.clone()),
          command: String::from(row.command),
          time_ms: elapsed_ms(&row.state_at),
          state: row.state.clone(),
          info: row.info.clone(),
        })
        .collect(),
    );
  }
}

/// Whole milliseconds elapsed since `at`, saturated to the `i64` range.
fn elapsed_ms(at: &Instant) -> i64 {
  i64::try_from(at.elapsed().as_millis()).unwrap_or(i64::MAX)
}
