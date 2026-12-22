//! Per-core `!Send` plugin host, catalog view, and registry view traits.

use std::borrow::Cow;
use core::future::Future;

use anydb_spi_type::{DatabaseId, SqlType, TenantId};
use hio_sync::AbortToken;

use crate::{
  def::{
    PluginFuncDef, PluginManifest, PluginOpDef, PluginScope, PluginSqlResult, PluginTypeDef,
  },
  error::PluginResult,
};

/// Session host seam exposed to extensions during lifecycle hooks and SQL calls.
pub trait PluginHost {
  /// Executes an internal SQL statement under the active transaction and catalog context.
  ///
  /// `max_row == 0` means no row limit.
  fn query_sql(
    &mut self,
    sql: &str,
    read_only: bool,
    max_row: u64,
  ) -> impl Future<Output = PluginResult<PluginSqlResult>>;

  /// Reads one session or extension GUC setting if defined.
  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>>;

  /// Writes one session or extension GUC setting.
  fn set_guc(&mut self, name: &str, value: &str) -> PluginResult<()>;

  /// Returns the cooperative per-core abort token for the active statement.
  fn abort_token(&self) -> AbortToken;

  /// Returns the tenant owning the active session.
  fn tenant_id(&self) -> TenantId;

  /// Returns the database owning the active session.
  fn db_id(&self) -> DatabaseId;

  /// Returns the `(tenant, database, generation)` scope of the active session.
  #[inline]
  fn scope(&self) -> PluginScope {
    PluginScope::new(self.tenant_id(), self.db_id())
  }
}

/// Read-only extension catalog lookup seam consumed by SQL bind and execution.
///
/// Implementations return owned descriptors so the trait remains independent of
/// concrete borrow disciplines (`RefCell`, scope maps, or static tables).
pub trait PluginCatalogView {
  /// Resolves one extension manifest by canonical name.
  fn manifest(&self, name: &str) -> Option<PluginManifest>;

  /// Resolves one function overload by name and argument count.
  fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<PluginFuncDef>;

  /// Reports whether the matching overload yields a set of rows.
  fn func_returns_set(&self, name: &str, arg_cnt: usize) -> bool;

  /// Resolves one typed function overload by exact argument types.
  fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SqlType]) -> Option<PluginFuncDef>;

  /// Resolves one operator definition by token and operand types.
  fn resolve_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<PluginOpDef>;

  /// Resolves one custom type descriptor by canonical name.
  fn resolve_type(&self, name: &str) -> Option<PluginTypeDef>;

  /// Reads one extension GUC value.
  fn get_guc(&self, name: &str) -> Option<Box<str>>;
}

/// Per-query mutable view over the extension registry and session GUCs.
pub trait PluginRegistryView: PluginCatalogView {
  /// Writes one extension GUC value.
  fn set_guc(&mut self, name: &str, value: &str) -> PluginResult<()>;

  /// Returns the active `(tenant, database, generation)` scope.
  fn active_scope(&self) -> PluginScope;
}
