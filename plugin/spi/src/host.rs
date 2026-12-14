//! Single host trait bridging extensions with the active SQL session.
//!
//! Rust plugins and the PostgreSQL C-ABI layer share the same [`PluginHost`]
//! seam: SQL execution, GUC reads and GUC writes all flow through it, so there
//! is exactly one dynamic-dispatch boundary per plugin call.

use core::result::Result as StdResult;
use std::borrow::Cow;

use anydb_base::{DatabaseId, SQLSTATE_FEATURE_NOT_SUPPORTED, SqlDiag, TenantId};
use hio_sync::AbortToken;
use ihash::HashMap;

use crate::{
  def::PluginSqlResult,
  name::{ExtName, NameFold},
  scope::PluginScope,
};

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

  /// Whether the statement owning this call has been cancelled.
  ///
  /// Native extension polling loops call it through `ProcessInterrupts`, and a
  /// `true` result becomes `query_canceled`.
  fn is_aborted(&self) -> bool;

  /// Active `(tenant, database, generation)` scope of the calling session.
  fn scope(&self) -> PluginScope {
    PluginScope::default()
  }
}

/// Default lightweight [`PluginHost`] backed by an in-memory GUC map when no SQL host is active.
///
/// Without a map the context still evaluates pure functions, but a GUC write
/// reports `feature_not_supported` instead of silently discarding the value.
#[derive(Debug, Default)]
pub struct LocalPluginCallCtx<'a> {
  guc_map: Option<&'a mut HashMap<ExtName, String>>,
  abort: Option<&'a AbortToken>,
  scope: PluginScope,
}

impl<'a> LocalPluginCallCtx<'a> {
  /// Wraps an optional mutable GUC map and cancellation token.
  pub const fn new(
    guc_map: Option<&'a mut HashMap<ExtName, String>>,
    abort: Option<&'a AbortToken>,
  ) -> Self {
    Self {
      guc_map,
      abort,
      scope: PluginScope::new(TenantId::new(0), DatabaseId::new(0)),
    }
  }

  /// Binds an explicit [`PluginScope`] to this call context.
  #[must_use]
  pub const fn with_scope(mut self, scope: PluginScope) -> Self {
    self.scope = scope;
    self
  }
}

impl PluginHost for LocalPluginCallCtx<'_> {
  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    let map = self.guc_map.as_ref()?;
    let key = NameFold::plain(name);
    map
      .get(key.as_str())
      .map(|value| Cow::Borrowed(value.as_str()))
  }

  fn set_guc(&mut self, name: &str, value: &str) -> Result<()> {
    let Some(map) = self.guc_map.as_mut() else {
      return Err(plugin_err(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "GUC writes require a plugin GUC map",
      ));
    };
    map.insert(ExtName::lower(name), value.to_owned());
    Ok(())
  }

  fn exec_sql(&mut self, _sql: &str, _read_only: bool, _max_row: u64) -> Result<PluginSqlResult> {
    Err(plugin_err(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "SPI SQL execution requires an active SQL session host",
    ))
  }

  fn is_aborted(&self) -> bool {
    self.abort.is_some_and(AbortToken::is_aborted)
  }

  fn scope(&self) -> PluginScope {
    self.scope
  }
}
