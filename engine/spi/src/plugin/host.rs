//! Single host trait bridging extensions with the active SQL session.

use core::result::Result as StdResult;
use std::borrow::Cow;

use anydb_base::{SQLSTATE_QUERY_CANCELED, SqlDiag, TimeoutKind};

use super::{PluginScope, PluginSqlResult};

/// Boxed error payload keeping plugin `Result` values pointer-sized on hot paths.
pub type PluginErr = Box<SqlDiag>;

/// Result type returned by plugin helpers.
pub type Result<T> = StdResult<T, PluginErr>;

/// Constructs a boxed [`SqlDiag`] for plugin return paths.
#[inline]
pub fn plugin_err(sqlstate: &'static str, message: impl Into<String>) -> PluginErr {
  let message: String = message.into();
  Box::new(SqlDiag::new(sqlstate, message))
}

/// Reason an extension callback must stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PluginAbort {
  /// The session cancellation token fired.
  User,
  /// A configured timeout deadline expired.
  Timeout(TimeoutKind),
}

impl PluginAbort {
  /// SQLSTATE of this abort reason.
  #[inline]
  pub const fn sqlstate(self) -> &'static str {
    match self {
      Self::User => SQLSTATE_QUERY_CANCELED,
      Self::Timeout(kind) => kind.sqlstate(),
    }
  }

  /// Wire diagnostic message of this abort reason.
  #[inline]
  pub const fn message(self) -> &'static str {
    match self {
      Self::User => "canceling statement due to user request",
      Self::Timeout(kind) => kind.message(),
    }
  }
}

/// Engine callback exposed to extensions and install scripts during `CREATE EXTENSION` / `SPI_execute`.
///
/// The trait deliberately unifies the former `PluginSqlHost` and
/// `PluginCallCtx` seams so callers never need a second adapter layer.
pub trait PluginHost {
  /// Executes an internal SQL statement under active transaction & catalog context.
  ///
  /// `max_row == 0` means "no row limit".
  fn exec_sql(&mut self, sql: &str, read_only: bool, max_row: u64) -> Result<PluginSqlResult>;

  /// Reads a session or extension GUC setting if defined.
  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>>;

  /// Writes a session GUC setting.
  fn set_guc(&mut self, name: &str, value: &str) -> Result<()>;

  /// Whether the statement owning this call was cancelled or exhausted its CPU budget,
  /// including CPU-meter sampling failures. A clock error reports `true` so
  /// the plugin fails closed and surfaces its diagnostic; a `true` result
  /// becomes `query_canceled`.
  fn is_aborted(&self) -> bool;

  /// Whether user cancellation is pending without sampling the CPU meter again.
  ///
  /// `ProcessInterrupts` has already polled the CPU meter and reported its
  /// own diagnostic, so the C ABI path reads only the cancellation token and
  /// timeout state here without sampling the meter again.
  /// Hosts whose probe is not CPU-meter backed keep the default behavior; a
  /// CPU-meter backed host must override this method to keep interrupt polling
  /// to one clock sample.
  fn is_request_aborted(&self) -> bool {
    self.is_aborted()
  }

  /// Reason an extension interrupt check must raise, when cancellation or a
  /// timeout deadline is pending.
  ///
  /// Hosts override this to distinguish user cancellation from expired
  /// statement, transaction or lock deadlines. The default preserves the
  /// user-request diagnostic for hosts that only expose a cancellation probe.
  fn abort_reason(&self) -> Option<PluginAbort> {
    self.is_request_aborted().then_some(PluginAbort::User)
  }

  /// Active `(org, database, generation)` scope of the calling session.
  fn scope(&self) -> PluginScope {
    PluginScope::default()
  }
}
