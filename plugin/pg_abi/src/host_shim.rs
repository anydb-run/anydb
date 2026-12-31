//! Dynamic-to-static host adapter at the `PluginFuncHandler` boundary.

use std::borrow::Cow;

use anydb_spi_plugin::{PluginHost, PluginResult as SpiResult, PluginScope, PluginSqlResult};
use anydb_spi_type::{DatabaseId, OwnedDatum, TenantId};
use hio_sync::AbortToken;

use crate::spi_shim::SpiHostGuard;

struct DynHostShim<'a>(&'a mut dyn PluginHost);

impl PluginHost for DynHostShim<'_> {
  fn exec_sql(&mut self, sql: &str, read_only: bool, max_row: u64) -> SpiResult<PluginSqlResult> {
    self.0.exec_sql(sql, read_only, max_row)
  }

  fn eval_expr(&mut self, expr_sql: &str) -> SpiResult<OwnedDatum> {
    self.0.eval_expr(expr_sql)
  }

  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    self.0.get_guc(name)
  }

  fn set_guc(&mut self, name: &str, value: &str) {
    self.0.set_guc(name, value);
  }

  fn abort_token(&self) -> AbortToken {
    self.0.abort_token()
  }

  fn is_aborted(&self) -> bool {
    self.0.is_aborted()
  }

  fn tenant_id(&self) -> TenantId {
    self.0.tenant_id()
  }

  fn db_id(&self) -> DatabaseId {
    self.0.db_id()
  }

  fn scope(&self) -> PluginScope {
    self.0.scope()
  }
}

/// Installs `host` as the active SPI backend while `f` runs, then restores the outer state.
pub(crate) fn run_with_host<T>(
  host: &mut dyn PluginHost,
  f: impl FnOnce() -> SpiResult<T>,
) -> SpiResult<T> {
  let mut shim = DynHostShim(host);
  let _guard = SpiHostGuard::enter(&mut shim);
  f()
}
