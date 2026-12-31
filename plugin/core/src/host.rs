//! Cooperative plugin abort handle and local non-SQL [`PluginHost`] context.

use std::{borrow::Cow, time::Instant};

use anydb_base::now_instant;
use anydb_spi_plugin::{PluginHost, PluginResult, PluginScope, PluginSqlResult};
use anydb_spi_type::{DatabaseId, NodePluginCfg, TenantId};
use hio_sync::{AbortSource, AbortToken};
use ihash::{HashMap, HashMapExt};

use crate::{
  datum::plugin_err,
  name::{ExtName, NameFold},
  sqlstate::{SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_QUERY_CANCELED},
};

/// Cooperative cancellation handle observed by long-running plugin routines.
#[derive(Debug, Clone, Default)]
pub struct PluginAbort {
  token: Option<AbortToken>,
  deadline: Option<Instant>,
  timed_out: bool,
}

impl PluginAbort {
  /// Inert handle that never reports cancellation.
  #[must_use]
  pub const fn none() -> Self {
    Self {
      token: None,
      deadline: None,
      timed_out: false,
    }
  }

  /// Wraps an [`AbortToken`] observed during query execution.
  #[must_use]
  pub const fn from_token(token: AbortToken) -> Self {
    Self {
      token: Some(token),
      deadline: None,
      timed_out: false,
    }
  }

  /// Wraps a statement execution deadline.
  #[must_use]
  pub const fn from_deadline(deadline: Instant) -> Self {
    Self {
      token: None,
      deadline: Some(deadline),
      timed_out: false,
    }
  }

  /// Handle reporting an already expired statement timeout without sampling a clock.
  #[must_use]
  pub const fn timed_out() -> Self {
    Self {
      token: None,
      deadline: None,
      timed_out: true,
    }
  }

  /// Returns `true` when cancellation or deadline expiry has fired.
  #[inline]
  #[must_use]
  pub fn is_aborted(&self) -> bool {
    self.token.as_ref().is_some_and(AbortToken::is_aborted)
      || self.timed_out
      || self
        .deadline
        .is_some_and(|deadline| now_instant() >= deadline)
  }

  /// Borrows the underlying [`AbortToken`], if any.
  #[inline]
  #[must_use]
  pub const fn token(&self) -> Option<&AbortToken> {
    self.token.as_ref()
  }

  /// Checks whether execution was aborted, surfacing `query_canceled` (`57014`).
  #[inline]
  pub fn check(&self) -> PluginResult<()> {
    if self.is_aborted() {
      Err(plugin_err(SQLSTATE_QUERY_CANCELED, self.message()))
    } else {
      Ok(())
    }
  }

  /// SQLSTATE code surfaced when aborted.
  #[inline]
  #[must_use]
  pub const fn sqlstate(&self) -> &'static str {
    SQLSTATE_QUERY_CANCELED
  }

  /// Diagnostic message surfaced when aborted.
  #[inline]
  #[must_use]
  pub fn message(&self) -> &'static str {
    if self.token.as_ref().is_some_and(AbortToken::is_aborted) {
      "canceling statement due to user request"
    } else if self.timed_out
      || self
        .deadline
        .is_some_and(|deadline| now_instant() >= deadline)
    {
      "canceling statement due to statement timeout"
    } else {
      "canceling statement due to user request"
    }
  }
}

enum GucStore<'a> {
  Borrowed(&'a mut HashMap<ExtName, String>),
  Owned(HashMap<ExtName, String>),
}

impl GucStore<'_> {
  fn as_map(&self) -> &HashMap<ExtName, String> {
    match self {
      Self::Borrowed(map) => map,
      Self::Owned(map) => map,
    }
  }

  fn as_map_mut(&mut self) -> &mut HashMap<ExtName, String> {
    match self {
      Self::Borrowed(map) => map,
      Self::Owned(map) => map,
    }
  }
}

/// Minimal synchronous call context backed by either a borrowed or owned GUC map.
///
/// Used outside a full SQL session (such as unit tests and pure scalar dispatch);
/// SQL execution returns `0A000` (`feature_not_supported`).
pub struct LocalPluginCallCtx<'a> {
  scope: PluginScope,
  guc_map: GucStore<'a>,
  abort: PluginAbort,
  node_cfg: NodePluginCfg,
}

impl Default for LocalPluginCallCtx<'static> {
  fn default() -> Self {
    Self {
      scope: PluginScope::default(),
      guc_map: GucStore::Owned(HashMap::new()),
      abort: PluginAbort::none(),
      node_cfg: NodePluginCfg::default(),
    }
  }
}

impl<'a> LocalPluginCallCtx<'a> {
  /// Creates a new local call context backed by `guc_map`.
  #[must_use]
  pub fn new(guc_map: &'a mut HashMap<ExtName, String>) -> Self {
    Self {
      scope: PluginScope::default(),
      guc_map: GucStore::Borrowed(guc_map),
      abort: PluginAbort::none(),
      node_cfg: NodePluginCfg::default(),
    }
  }

  /// Overrides the database scope reported to callers.
  #[must_use]
  pub const fn with_scope(mut self, scope: PluginScope) -> Self {
    self.scope = scope;
    self
  }

  /// Attaches a cooperative [`AbortToken`] to this call context.
  #[must_use]
  pub fn with_abort_token(mut self, token: AbortToken) -> Self {
    self.abort = PluginAbort::from_token(token);
    self
  }

  /// Attaches a statement execution deadline to this call context.
  #[must_use]
  pub fn with_deadline(mut self, deadline: Instant) -> Self {
    self.abort = PluginAbort::from_deadline(deadline);
    self
  }

  /// Overrides the node-level plugin configuration reported to callers.
  #[must_use]
  pub const fn with_node_plugin_cfg(mut self, node_cfg: NodePluginCfg) -> Self {
    self.node_cfg = node_cfg;
    self
  }
}

impl PluginHost for LocalPluginCallCtx<'_> {
  fn exec_sql(
    &mut self,
    _sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> PluginResult<PluginSqlResult> {
    Err(plugin_err(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "SQL execution via SPI requires an active session host",
    ))
  }

  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    let key = NameFold::plain(name);
    self
      .guc_map
      .as_map()
      .get(key.as_str())
      .map(|value| Cow::Borrowed(value.as_str()))
  }

  fn node_plugin_cfg(&self) -> NodePluginCfg {
    self.node_cfg
  }

  fn set_guc(&mut self, name: &str, value: &str) {
    let key = ExtName::lower(name);
    self.guc_map.as_map_mut().insert(key, value.to_owned());
  }

  fn abort_token(&self) -> AbortToken {
    self
      .abort
      .token()
      .cloned()
      .unwrap_or_else(|| AbortSource::new().token())
  }

  fn is_aborted(&self) -> bool {
    self.abort.is_aborted()
  }

  fn tenant_id(&self) -> TenantId {
    self.scope.tenant_id
  }

  fn db_id(&self) -> DatabaseId {
    self.scope.db_id
  }

  fn scope(&self) -> PluginScope {
    self.scope
  }
}
