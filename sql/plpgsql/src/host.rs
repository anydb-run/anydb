//! The single-core host seam between the interpreter and the executor.
//!
//! `PlSqlHost` is deliberately `!Send`: every session, cached plan and storage
//! handle stays on one `hio` reactor, so the trait never needs `Arc`, locks or
//! atomics. The interpreter only asks the host to prepare, execute, and manage
//! savepoints; all PL/pgSQL bookkeeping stays here.

use anydb_base::OwnedDatum;
use log::{Level, log};

use crate::{error::Result, value::format_datum};

/// Severity of a `RAISE` notice that does not abort the block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoticeLevel {
  /// `DEBUG`.
  Debug,
  /// `LOG`.
  Log,
  /// `INFO`.
  Info,
  /// `NOTICE`.
  Notice,
  /// `WARNING`.
  Warning,
}

impl NoticeLevel {
  /// Canonical upper-case spelling.
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Debug => "DEBUG",
      Self::Log => "LOG",
      Self::Info => "INFO",
      Self::Notice => "NOTICE",
      Self::Warning => "WARNING",
    }
  }
}

/// One non-fatal message emitted by `RAISE`.
#[derive(Debug, Clone, Copy)]
pub struct Notice<'a> {
  /// Severity.
  pub level: NoticeLevel,
  /// Formatted primary message.
  pub message: &'a str,
  /// Optional detail line.
  pub detail: Option<&'a str>,
  /// Optional hint line.
  pub hint: Option<&'a str>,
}

/// One column returned by an embedded SQL statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnDesc {
  /// Column name as reported by the executor.
  pub name: String,
  /// PostgreSQL type OID, zero when unknown.
  pub type_oid: u32,
}

/// Rows plus command tag produced by one SQL statement.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SqlOutcome {
  /// Command tag such as `SELECT 3` or `INSERT 0 1`.
  pub tag: String,
  /// Result columns; empty for statements without a result set.
  pub column_li: Vec<ColumnDesc>,
  /// Materialized rows.
  pub row_li: Vec<Vec<OwnedDatum>>,
}

impl SqlOutcome {
  /// Builds an empty outcome with a command tag.
  pub fn tagged(tag: impl Into<String>) -> Self {
    Self {
      tag: tag.into(),
      ..Self::default()
    }
  }

  /// Builds a result set from column names and rows.
  pub fn result(column_li: Vec<ColumnDesc>, row_li: Vec<Vec<OwnedDatum>>) -> Self {
    Self {
      tag: format!("SELECT {}", row_li.len()),
      column_li,
      row_li,
    }
  }

  /// Rows affected or returned, as reported by `GET DIAGNOSTICS ROW_COUNT`.
  ///
  /// Command tags such as `UPDATE 3` or `INSERT 0 1` carry the count for DML;
  /// a result set without one falls back to the number of rows.
  pub fn row_count(&self) -> usize {
    for token in self.tag.split_ascii_whitespace().rev() {
      if let Ok(value) = token.parse::<usize>() {
        return value;
      }
    }
    if self.column_li.is_empty() {
      0
    } else {
      self.row_li.len()
    }
  }
}

/// Storage and executor operations the interpreter needs.
///
/// Implementations are per-core and must not be shared across reactors. The
/// associated [`PlSqlHost::Plan`] is a cheap handle owned by the host's
/// prepared-plan cache, so repeated embedded statements do not re-plan.
pub trait PlSqlHost {
  /// Opaque prepared-statement handle.
  type Plan: Copy;

  /// Prepares `sql`, reusing a cached plan when the host has one.
  fn prepare(&mut self, sql: &str) -> Result<Self::Plan>;

  /// Executes a prepared statement with positional parameters.
  fn execute(&mut self, plan: Self::Plan, param_li: &[OwnedDatum]) -> Result<SqlOutcome>;

  /// Prepares and executes one statement.
  fn execute_sql(&mut self, sql: &str, param_li: &[OwnedDatum]) -> Result<SqlOutcome> {
    let plan = self.prepare(sql)?;
    self.execute(plan, param_li)
  }

  /// Evaluates a scalar SQL expression such as `upper($1)`.
  ///
  /// The interpreter handles literals, arithmetic and comparisons itself; this
  /// method is the escape hatch for functions, casts and other executor-owned
  /// semantics.
  fn eval_expr(&mut self, sql: &str, param_li: &[OwnedDatum]) -> Result<OwnedDatum>;

  /// Enters an implicit subtransaction for an `EXCEPTION` block.
  fn push_savepoint(&mut self) -> Result<()>;

  /// Commits an implicit subtransaction after a block completes normally.
  fn release_savepoint(&mut self) -> Result<()>;

  /// Rolls an implicit subtransaction back after a caught error.
  fn rollback_savepoint(&mut self) -> Result<()>;

  /// Number of savepoints currently pushed.
  ///
  /// `TableStore` reads this to suppress optimistic `kv_flush` while an
  /// `EXCEPTION` block is active, because keys flushed to TiKV cannot be
  /// popped locally on rollback.
  fn savepoint_depth(&self) -> u32;

  /// Whether optimistic flush must be deferred.
  #[inline]
  fn flush_suppressed(&self) -> bool {
    self.savepoint_depth() > 0
  }

  /// Commits the top-level transaction of a non-atomic procedure call.
  fn commit(&mut self) -> Result<()>;

  /// Rolls back the top-level transaction of a non-atomic procedure call.
  fn rollback_txn(&mut self) -> Result<()>;

  /// Reports a non-fatal `RAISE` message.
  ///
  /// The default writes to the process log; a server host forwards the notice
  /// to the client instead.
  fn notice(&mut self, notice: &Notice<'_>) {
    log!(to_log_level(notice.level), "{}", notice.message);
  }
}

/// Formats a raised message with PostgreSQL's `%` placeholders.
///
/// `%%` emits one percent sign and each remaining `%` consumes the next
/// argument. Extra arguments are ignored, and a missing argument prints
/// nothing, matching the forgiving behaviour PostgreSQL uses for notices.
pub fn format_raise(format: &str, arg_li: &[OwnedDatum]) -> String {
  let mut out = String::with_capacity(format.len());
  let mut arg_iter = arg_li.iter();
  let mut char_iter = format.chars().peekable();
  while let Some(ch) = char_iter.next() {
    if ch != '%' {
      out.push(ch);
      continue;
    }
    if char_iter.peek() == Some(&'%') {
      char_iter.next();
      out.push('%');
      continue;
    }
    if let Some(value) = arg_iter.next() {
      if value.is_null() {
        out.push_str("<NULL>");
      } else {
        out.push_str(&format_datum(value));
      }
    }
  }
  out
}

/// Maps a PL/pgSQL severity to the `log` crate level.
fn to_log_level(level: NoticeLevel) -> Level {
  match level {
    NoticeLevel::Debug => Level::Debug,
    NoticeLevel::Log | NoticeLevel::Info | NoticeLevel::Notice => Level::Info,
    NoticeLevel::Warning => Level::Warn,
  }
}
