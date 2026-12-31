//! Plugin-host adapter and GUC epoch tracking for one statement provider.

use std::borrow::Cow;

use anydb_exec::SysViewHostSpi;
use anydb_pg_sysview::{AdvisoryCall, SequenceRefill};
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::{PluginHost, PluginResult, PluginScope, PluginSqlResult};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{DatabaseId as SpiDatabaseId, NodePluginCfg, TenantId};
use hio_sync::AbortToken;

use super::{PgExecProvider, scalar_cache::guc_update_fingerprint};

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static, A, Q> PgExecProvider<B, P, A, Q> {
  /// Reads one session-level GUC as text: staged writes first, then the
  /// session setting, then the per-scope plugin registry.
  fn read_guc(&self, name: &str) -> Option<String> {
    let scope = self
      .plugin_reg
      .as_ref()
      .map_or_else(PluginScope::default, |reg| reg.borrow().active_scope());
    self.read_guc_in(scope, name)
  }

  /// Reads one session-level GUC as text for an explicit plugin scope.
  pub(super) fn read_guc_in(&self, scope: PluginScope, name: &str) -> Option<String> {
    if let Some(staged) = &self.guc_update_li {
      for write in staged.borrow().iter().rev() {
        if write.key.eq_ignore_ascii_case(name) {
          return write.value.clone();
        }
      }
    }
    if let Some(val) = self.inner.setting(name) {
      return Some(val);
    }
    self.plugin_reg.as_ref().and_then(|reg| {
      let reg = reg.borrow();
      reg.get_guc_in(scope, name).map(str::to_owned)
    })
  }

  /// Parsed `float4` GUC value, memoized for the current statement epoch.
  fn guc_f32(&self, name: &str, scope: PluginScope) -> Option<f32> {
    self.sync_guc_epoch_from_stage();
    let key = (scope, self.guc_epoch.get());
    if let Some(value) = self.guc_f32_cache.borrow_mut().get(key, name) {
      return Some(value);
    }
    let value = self.read_guc(name)?.trim().parse::<f32>().ok()?;
    self.guc_f32_cache.borrow_mut().store(key, name, value);
    Some(value)
  }

  /// Advances `guc_epoch` after any GUC mutation.
  pub(super) fn bump_guc_epoch(&self) {
    self.guc_epoch.set(self.guc_epoch.get().wrapping_add(1));
  }

  /// Raises `guc_epoch` when staged writes changed outside the provider setters.
  pub(super) fn sync_guc_epoch_from_stage(&self) {
    let fingerprint = guc_update_fingerprint(self.guc_update_li.as_ref());
    if self.guc_stage_hash.get() != fingerprint {
      self.guc_stage_hash.set(fingerprint);
      self.bump_guc_epoch();
    }
  }

  /// Records the current staged-write fingerprint after a mutation.
  pub(super) fn refresh_guc_stage_hash(&self) {
    self
      .guc_stage_hash
      .set(guc_update_fingerprint(self.guc_update_li.as_ref()));
  }
}

/// SPI host view over one provider bound to a concrete plugin scope.
pub(super) struct ExecPluginHost<
  'a,
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  A,
  Q,
> {
  pub(super) provider: &'a PgExecProvider<B, P, A, Q>,
  pub(super) scope: PluginScope,
}

impl<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  A: AdvisoryCall + 'static,
  Q: SequenceRefill + 'static,
> PluginHost for ExecPluginHost<'_, B, P, A, Q>
{
  fn tenant_id(&self) -> TenantId {
    self.scope.tenant_id
  }

  fn session_principal_id(&self) -> Option<u64> {
    self
      .provider
      .session_identity
      .as_ref()
      .map(|auth| auth.principal_id.get())
  }

  fn db_id(&self) -> SpiDatabaseId {
    self.scope.db_id
  }

  fn scope(&self) -> PluginScope {
    self.scope
  }

  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    self.provider.read_guc(name).map(Cow::Owned)
  }

  fn get_guc_f32(&self, name: &str) -> Option<f32> {
    self.provider.guc_f32(name, self.scope)
  }

  fn node_plugin_cfg(&self) -> NodePluginCfg {
    self.provider.node_plugin_cfg
  }

  fn set_guc(&mut self, name: &str, value: &str) {
    self.provider.sync_plugin_guc(name, value);
  }

  fn exec_sql(
    &mut self,
    sql: &str,
    read_only: bool,
    max_row: u64,
  ) -> PluginResult<PluginSqlResult> {
    self.provider.exec_spi(sql, read_only, max_row)
  }

  fn abort_token(&self) -> AbortToken {
    match self.provider.abort.token() {
      Some(token) => token.clone(),
      None => self.provider.inert_abort.clone(),
    }
  }

  fn is_aborted(&self) -> bool {
    self.provider.abort.is_aborted()
  }
}
