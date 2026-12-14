//! Live per-listener server status counters exposed through `SHOW STATUS`.

use core::cell::Cell;
use std::time::Instant;

use anydb_sql_ir::IrStmt;

/// Live per-listener server status counters exposed through `SHOW STATUS`.
pub struct ServerStatus {
  started_at: Instant,
  connection: Cell<u64>,
  thread_created: Cell<u64>,
  max_used_connection: Cell<u64>,
  question: Cell<u64>,
  query: Cell<u64>,
  com_select: Cell<u64>,
  com_insert: Cell<u64>,
  com_update: Cell<u64>,
  com_delete: Cell<u64>,
  byte_received: Cell<u64>,
  byte_sent: Cell<u64>,
  aborted_connect: Cell<u64>,
  aborted_client: Cell<u64>,
  slow_query: Cell<u64>,
}

impl Default for ServerStatus {
  fn default() -> Self {
    Self::new()
  }
}

impl ServerStatus {
  /// Creates a zeroed counter block anchored at the current instant.
  #[must_use]
  pub fn new() -> Self {
    Self {
      started_at: Instant::now(),
      connection: Cell::new(0),
      thread_created: Cell::new(0),
      max_used_connection: Cell::new(0),
      question: Cell::new(0),
      query: Cell::new(0),
      com_select: Cell::new(0),
      com_insert: Cell::new(0),
      com_update: Cell::new(0),
      com_delete: Cell::new(0),
      byte_received: Cell::new(0),
      byte_sent: Cell::new(0),
      aborted_connect: Cell::new(0),
      aborted_client: Cell::new(0),
      slow_query: Cell::new(0),
    }
  }

  /// Elapsed uptime in whole seconds, clamped to at least `1` so clients computing
  /// per-second or per-hour rates never divide by zero.
  #[must_use]
  pub fn uptime_secs(&self) -> u64 {
    self.started_at.elapsed().as_secs().max(1)
  }

  /// Records one accepted client connection and lifts the concurrency peak.
  ///
  /// `live_cnt` is the number of connections alive after the accept, so
  /// `max_used_connection` only moves when the current concurrency exceeds it.
  pub fn conn_opened(&self, live_cnt: u64) {
    self.connection.set(self.connection.get().saturating_add(1));
    self
      .thread_created
      .set(self.thread_created.get().saturating_add(1));
    if live_cnt > self.max_used_connection.get() {
      self.max_used_connection.set(live_cnt);
    }
  }

  /// Records one handshake or authentication failure.
  pub fn inc_aborted_connect(&self) {
    self
      .aborted_connect
      .set(self.aborted_connect.get().saturating_add(1));
  }

  /// Records one client that dropped the transport without `COM_QUIT`.
  pub fn inc_aborted_client(&self) {
    self
      .aborted_client
      .set(self.aborted_client.get().saturating_add(1));
  }

  /// Records one statement whose runtime exceeded `long_query_time`.
  pub fn inc_slow_query(&self) {
    self.slow_query.set(self.slow_query.get().saturating_add(1));
  }

  /// Records one executed SQL statement.
  pub fn record_query(&self, stmt: &IrStmt) {
    self.question.set(self.question.get().saturating_add(1));
    self.query.set(self.query.get().saturating_add(1));
    match stmt {
      IrStmt::Select(_) | IrStmt::Show(_) => {
        self.com_select.set(self.com_select.get().saturating_add(1));
      }
      IrStmt::Insert(_) => {
        self.com_insert.set(self.com_insert.get().saturating_add(1));
      }
      IrStmt::Update(_) => {
        self.com_update.set(self.com_update.get().saturating_add(1));
      }
      IrStmt::Delete(_) => {
        self.com_delete.set(self.com_delete.get().saturating_add(1));
      }
      _ => {}
    }
  }

  /// Records one statement that bypassed [`IrStmt`] classification (for
  /// instance a cooperative `SELECT`).
  pub fn record_select(&self) {
    self.question.set(self.question.get().saturating_add(1));
    self.query.set(self.query.get().saturating_add(1));
    self.com_select.set(self.com_select.get().saturating_add(1));
  }

  /// Accumulates network byte traffic.
  pub fn record_bytes(&self, rx: u64, tx: u64) {
    self
      .byte_received
      .set(self.byte_received.get().saturating_add(rx));
    self.byte_sent.set(self.byte_sent.get().saturating_add(tx));
  }

  /// Accepted client connections since listener start.
  #[must_use]
  pub fn connection_cnt(&self) -> u64 {
    self.connection.get()
  }

  /// Threads spawned to serve connections since listener start.
  #[must_use]
  pub fn thread_created_cnt(&self) -> u64 {
    self.thread_created.get()
  }

  /// Highest concurrent connection count ever reached.
  #[must_use]
  pub fn max_used_connection_cnt(&self) -> u64 {
    self.max_used_connection.get()
  }

  /// Executed statements counted the MariaDB `Questions` way.
  #[must_use]
  pub fn question_cnt(&self) -> u64 {
    self.question.get()
  }

  /// Executed statements counted the MariaDB `Queries` way.
  #[must_use]
  pub fn query_cnt(&self) -> u64 {
    self.query.get()
  }

  /// `COM_SELECT` style statement counter.
  #[must_use]
  pub fn com_select_cnt(&self) -> u64 {
    self.com_select.get()
  }

  /// `COM_INSERT` style statement counter.
  #[must_use]
  pub fn com_insert_cnt(&self) -> u64 {
    self.com_insert.get()
  }

  /// `COM_UPDATE` style statement counter.
  #[must_use]
  pub fn com_update_cnt(&self) -> u64 {
    self.com_update.get()
  }

  /// `COM_DELETE` style statement counter.
  #[must_use]
  pub fn com_delete_cnt(&self) -> u64 {
    self.com_delete.get()
  }

  /// Bytes read from clients.
  #[must_use]
  pub fn byte_received_cnt(&self) -> u64 {
    self.byte_received.get()
  }

  /// Bytes written to clients.
  #[must_use]
  pub fn byte_sent_cnt(&self) -> u64 {
    self.byte_sent.get()
  }

  /// Failed handshake and authentication attempts.
  #[must_use]
  pub fn aborted_connect_cnt(&self) -> u64 {
    self.aborted_connect.get()
  }

  /// Clients that dropped the transport without a clean close.
  #[must_use]
  pub fn aborted_client_cnt(&self) -> u64 {
    self.aborted_client.get()
  }

  /// Statements over the session `long_query_time`.
  #[must_use]
  pub fn slow_query_cnt(&self) -> u64 {
    self.slow_query.get()
  }
}
