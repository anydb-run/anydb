//! Static system-view provider carrying the plugin SPI sink of one statement.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{OwnedDatum, SqlType};
use anydb_exec::{DataRow, SysViewHostSpi};
use anydb_kv::{KvClient, TiKvClient};
use anydb_sql_dialect::SysViewProviderSpi;
use anydb_sysview::{GucWrite, PgSysViewProvider};

use super::GucUpdateLi;
use crate::{pl_host::SpiCache, plugin_host::EmbedPluginHost};

/// Static system-view provider that also carries the plugin SPI sink of one
/// statement.
///
/// The wrapper keeps [`PgSysViewProvider`] free of engine and plugin types
/// while giving the executor a concrete, non-dynamic implementation of both
/// the compile-time and the session-bound system-view contracts.
#[derive(Clone)]
pub(crate) struct PgExecProvider<B: KvClient = TiKvClient> {
  inner: PgSysViewProvider,
  plugin_host: Rc<EmbedPluginHost>,
  guc_update_li: Option<GucUpdateLi>,
  spi_cache: Option<Rc<RefCell<SpiCache<B>>>>,
}

impl<B: KvClient> PgExecProvider<B> {
  /// Builds a query-scoped provider.
  pub(crate) fn new(
    inner: PgSysViewProvider,
    plugin_host: Rc<EmbedPluginHost>,
    guc_update_li: Option<GucUpdateLi>,
    spi_cache: Option<Rc<RefCell<SpiCache<B>>>>,
  ) -> Self {
    Self {
      inner,
      plugin_host,
      guc_update_li,
      spi_cache,
    }
  }
}

impl PgExecProvider<TiKvClient> {
  /// Builds a provider for standalone routine hosts without an SPI cache.
  pub(crate) fn base(inner: PgSysViewProvider, plugin_host: Rc<EmbedPluginHost>) -> Self {
    Self {
      inner,
      plugin_host,
      guc_update_li: None,
      spi_cache: None,
    }
  }
}

impl<B: KvClient> SysViewProviderSpi for PgExecProvider<B> {
  fn is_system_schema(schema: &str) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_system_schema(schema)
  }

  fn implicit_system_schema() -> Option<&'static str> {
    <PgSysViewProvider as SysViewProviderSpi>::implicit_system_schema()
  }

  fn system_schema_id() -> anydb_base::SchemaId {
    <PgSysViewProvider as SysViewProviderSpi>::system_schema_id()
  }

  fn system_schema_name() -> &'static str {
    <PgSysViewProvider as SysViewProviderSpi>::system_schema_name()
  }

  fn system_schema_of(schema: &str) -> Option<anydb_base::SchemaId> {
    <PgSysViewProvider as SysViewProviderSpi>::system_schema_of(schema)
  }

  fn system_schema_name_of(schema: &str) -> Option<&'static str> {
    <PgSysViewProvider as SysViewProviderSpi>::system_schema_name_of(schema)
  }

  fn system_schema_name_of_id(schema_id: anydb_base::SchemaId) -> Option<&'static str> {
    <PgSysViewProvider as SysViewProviderSpi>::system_schema_name_of_id(schema_id)
  }

  fn is_system_relation(schema: &str, name: &str) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_system_relation(schema, name)
  }

  fn is_billing_view(view_id: u32) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_billing_view(view_id)
  }

  fn is_tenant_scope_view(view_id: u32) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_tenant_scope_view(view_id)
  }

  fn is_readonly_system_id(id: u32) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_readonly_system_id(id)
  }

  fn is_typeof_fn(name: &str) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_typeof_fn(name)
  }
}

impl<B: KvClient> SysViewHostSpi for PgExecProvider<B> {
  fn eval_builtin(&self, name: &str, arg_li: &[OwnedDatum]) -> anydb_exec::Result<OwnedDatum> {
    self.inner.eval_builtin(name, arg_li)
  }

  fn resolve_relation_id(&self, text: &str) -> anydb_exec::Result<u32> {
    self.inner.resolve_relation_id(text)
  }

  fn resolve_namespace_id(&self, text: &str) -> anydb_exec::Result<u32> {
    self.inner.resolve_namespace_id(text)
  }

  fn resolve_reg_id(&self, target: SqlType, text: &str) -> anydb_exec::Result<u32> {
    self.inner.resolve_reg_id(target, text)
  }

  fn render_reg_name(&self, target: SqlType, oid: u32) -> anydb_exec::Result<String> {
    self.inner.render_reg_name(target, oid)
  }

  fn setting(&self, name: &str) -> Option<String> {
    self.inner.setting(name)
  }

  fn materialize_scan(
    &self,
    view_id: u32,
    key_opt: Option<u32>,
  ) -> anydb_exec::Result<Vec<DataRow>> {
    self.inner.materialize_scan(view_id, key_opt)
  }

  fn exec_spi(
    &self,
    sql: &str,
    read_only: bool,
    max_row: u64,
  ) -> anydb_exec::PluginResult<anydb_exec::PluginSqlResult> {
    let Some(cache) = &self.spi_cache else {
      return Err(anydb_exec::plugin_feature_not_supported(
        "SPI SQL execution requires an active SQL session host",
      ));
    };
    cache.borrow_mut().exec(sql, read_only, max_row)
  }

  fn sync_plugin_guc(&self, name: &str, value: &str) {
    if let Some(staged) = &self.guc_update_li {
      // Never write the core-shared registry: stage the assignment so the
      // owning session can apply it to its private GUC map after the statement.
      staged.borrow_mut().push(GucWrite {
        key: name.to_ascii_lowercase(),
        value: Some(value.to_owned()),
        is_local: false,
      });
    }
    self.plugin_host.sync_guc_to_abi(name, value);
  }

  fn eval_typeof(
    &self,
    value: &OwnedDatum,
    fallback_ty: SqlType,
  ) -> anydb_exec::Result<OwnedDatum> {
    self.inner.eval_typeof(value, fallback_ty)
  }

  fn wait_advisory(&self) -> impl Future<Output = anydb_exec::Result<()>> {
    self.inner.wait_advisory()
  }

  fn refill_sequence(&self) -> impl Future<Output = anydb_exec::Result<()>> {
    self.inner.refill_sequence()
  }

  fn begin_eval(&self) {
    self.inner.begin_eval();
  }

  fn reset_eval_cursor(&self) {
    self.inner.reset_eval_cursor();
  }

  fn finish_eval(&self) {
    self.inner.finish_eval();
  }
}
