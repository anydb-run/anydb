//! Deterministic in-memory `PluginHost` double with GUC state, SQL log, and abort support.

use std::{borrow::Cow, collections::VecDeque};

use anydb_spi_plugin::{PluginErr, PluginHost, PluginResult, PluginScope, PluginSqlResult};
use anydb_spi_type::{DatabaseId, TenantId};
use hio_sync::{AbortSource, AbortToken};
use ihash::{HashMap, HashMapExt};

/// Recorded SQL execution call captured by [`MockPluginHost`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlLogEntry {
  /// SQL text passed to `query_sql`.
  pub sql: Box<str>,
  /// Whether read-only execution was requested.
  pub read_only: bool,
  /// Requested row cap (`0` = unbounded).
  pub max_row: u64,
}

/// In-memory per-core `!Send` implementation of [`PluginHost`].
pub struct MockPluginHost {
  tenant_id: TenantId,
  db_id: DatabaseId,
  db_gen: u64,
  abort_src: AbortSource,
  guc_map: HashMap<Box<str>, Box<str>>,
  sql_log_li: Vec<SqlLogEntry>,
  sql_reply_li: VecDeque<PluginResult<PluginSqlResult>>,
  fail_guc: Option<PluginErr>,
}

impl MockPluginHost {
  /// Builds a fresh host scoped to `(tenant_id, db_id)` with generation `0`.
  #[must_use]
  pub fn new(tenant_id: TenantId, db_id: DatabaseId) -> Self {
    Self {
      tenant_id,
      db_id,
      db_gen: 0,
      abort_src: AbortSource::new(),
      guc_map: HashMap::new(),
      sql_log_li: Vec::new(),
      sql_reply_li: VecDeque::new(),
      fail_guc: None,
    }
  }

  /// Sets the database lifecycle generation reported by [`PluginHost::scope`].
  #[must_use]
  pub const fn with_gen(mut self, db_gen: u64) -> Self {
    self.db_gen = db_gen;
    self
  }

  /// Borrows the underlying [`AbortSource`] so tests can trigger cancellation externally.
  #[inline]
  #[must_use]
  pub fn abort_source(&self) -> &AbortSource {
    &self.abort_src
  }

  /// Marks this host's cancellation source as aborted.
  #[inline]
  pub fn trigger_abort(&self) {
    self.abort_src.abort();
  }

  /// Enqueues one deterministic reply returned by the next `query_sql` call.
  pub fn push_sql_reply(&mut self, reply: PluginResult<PluginSqlResult>) {
    self.sql_reply_li.push_back(reply);
  }

  /// Returns every SQL statement recorded by `query_sql`.
  #[inline]
  #[must_use]
  pub fn sql_log_li(&self) -> &[SqlLogEntry] {
    &self.sql_log_li
  }

  /// Pre-populates one GUC entry bypassing `fail_guc` and abort checks.
  pub fn seed_guc(&mut self, name: &str, value: &str) {
    self
      .guc_map
      .insert(name.to_ascii_lowercase().into_boxed_str(), value.into());
  }

  /// Injects an error returned by subsequent `set_guc` calls.
  pub fn set_fail_guc(&mut self, err: Option<PluginErr>) {
    self.fail_guc = err;
  }
}

impl PluginHost for MockPluginHost {
  async fn query_sql(
    &mut self,
    sql: &str,
    read_only: bool,
    max_row: u64,
  ) -> PluginResult<PluginSqlResult> {
    if self.abort_src.is_aborted() {
      return Err(PluginErr::Aborted);
    }
    self.sql_log_li.push(SqlLogEntry {
      sql: sql.into(),
      read_only,
      max_row,
    });
    match self.sql_reply_li.pop_front() {
      Some(reply) => reply,
      None => Ok(PluginSqlResult::default()),
    }
  }

  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    let key = name.to_ascii_lowercase();
    self
      .guc_map
      .get(key.as_str())
      .map(|val| Cow::Borrowed(val.as_ref()))
  }

  fn set_guc(&mut self, name: &str, value: &str) -> PluginResult<()> {
    if self.abort_src.is_aborted() {
      return Err(PluginErr::Aborted);
    }
    if let Some(err) = self.fail_guc.clone() {
      return Err(err);
    }
    self
      .guc_map
      .insert(name.to_ascii_lowercase().into_boxed_str(), value.into());
    Ok(())
  }

  fn abort_token(&self) -> AbortToken {
    self.abort_src.token()
  }

  fn tenant_id(&self) -> TenantId {
    self.tenant_id
  }

  fn db_id(&self) -> DatabaseId {
    self.db_id
  }

  fn scope(&self) -> PluginScope {
    PluginScope::with_gen(self.tenant_id, self.db_id, self.db_gen)
  }
}
