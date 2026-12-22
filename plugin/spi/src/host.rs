//! Local in-memory plugin call context used by tests and built-in handlers.

use std::{borrow::Cow, time::Instant};

use anydb_base::{DatabaseId, OrgId, SQLSTATE_FEATURE_NOT_SUPPORTED, TimeoutBudget};
use anydb_engine_spi::{PluginAbort, PluginHost, PluginScope, PluginSqlResult, Result, plugin_err};
use hio_sync::AbortToken;
use ihash::HashMap;

use crate::name::{ExtName, NameFold};

/// Default lightweight [`PluginHost`] backed by an in-memory GUC map when no SQL host is active.
///
/// Without a map the context still evaluates pure functions, but a GUC write
/// reports `feature_not_supported` instead of silently discarding the value.
#[derive(Debug, Default)]
pub struct LocalPluginCallCtx<'a> {
  guc_map: Option<&'a mut HashMap<ExtName, String>>,
  abort: Option<&'a AbortToken>,
  budget: Option<TimeoutBudget>,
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
      budget: None,
      scope: PluginScope::new(OrgId::new(0), DatabaseId::new(0)),
    }
  }

  /// Binds an explicit [`PluginScope`] to this call context.
  #[must_use]
  pub const fn with_scope(mut self, scope: PluginScope) -> Self {
    self.scope = scope;
    self
  }

  /// Binds an explicit statement deadline to this call context.
  #[must_use]
  pub const fn with_budget(mut self, budget: TimeoutBudget) -> Self {
    self.budget = Some(budget);
    self
  }

  /// Borrows the cancellation token attached to this call context, if any.
  #[inline]
  pub(crate) const fn abort_token(&self) -> Option<&AbortToken> {
    self.abort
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
    self.abort_reason().is_some()
  }

  fn is_request_aborted(&self) -> bool {
    self.abort_reason().is_some()
  }

  fn abort_reason(&self) -> Option<PluginAbort> {
    if self.abort.is_some_and(AbortToken::is_aborted) {
      return Some(PluginAbort::User);
    }
    self
      .budget
      .and_then(|budget| budget.expired_kind(Instant::now()))
      .map(PluginAbort::Timeout)
  }

  fn scope(&self) -> PluginScope {
    self.scope
  }
}
