//! Conformance checks for `anydb_spi_plugin` bridges in `anydb_plugin_spi`.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::borrow::Cow;

use anydb_base::{
  DatabaseId as BaseDatabaseId, OrgId, OwnedDatum, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SqlType as BaseSqlType,
};
use anydb_engine_spi::{
  PluginAbort, PluginFuncDef, PluginHost as EnginePluginHost, PluginOpDef,
  PluginScope as EngineScope, PluginSqlResult, PluginTypeDef, Result as EngineResult,
};
use anydb_mock_plugin::conformance::{
  check_plugin_catalog_view, check_plugin_host, check_plugin_registry_view,
};
use anydb_plugin_spi::{
  ExtName, LocalHostBridge, LocalPluginCallCtx, PgPlugin, PluginGucDef, PluginManifest,
  PluginRegistry, PluginSpec, SpiCatalogBridge, SpiHostBridge, SpiRegistryBridge,
};
use anydb_spi_plugin::{
  PluginCatalogView as SpiCatalogView, PluginErr as SpiPluginErr, PluginHost as SpiPluginHost,
  PluginScope as SpiScope,
};
use anydb_spi_type::{DatabaseId as SpiDatabaseId, SqlType as SpiSqlType, TenantId};
use hio_sync::AbortSource;
use ihash::{HashMap, HashMapExt};

fn poll_ready<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("plugin SPI bridge future unexpectedly returned Pending"),
  }
}

fn identity(arg_li: &[OwnedDatum], _host: &mut dyn EnginePluginHost) -> EngineResult<OwnedDatum> {
  Ok(arg_li.first().cloned().unwrap_or(OwnedDatum::Null))
}

struct ProbePlugin;

impl PgPlugin for ProbePlugin {
  fn spec(&self) -> PluginSpec {
    PluginSpec::new(PluginManifest::simple(
      "probe_ext",
      "1.2",
      "conformance probe extension",
    ))
    .with_func_li(vec![PluginFuncDef::static_scalar(
      "probe_id",
      &[BaseSqlType::Int4],
      BaseSqlType::Int4,
      identity,
    )])
    .with_op_li(vec![PluginOpDef::static_binary(
      "%%",
      Some(BaseSqlType::Int4),
      BaseSqlType::Int4,
      BaseSqlType::Int4,
      "probe_id",
    )])
    .with_type_li(vec![PluginTypeDef::static_def(
      "probe_ty",
      BaseSqlType::Int4,
      false,
      None,
      None,
    )])
    .with_guc_li(vec![PluginGucDef::static_def(
      "probe_ext.threshold",
      "7",
      "probe threshold",
    )])
  }
}

fn build_registry(org_id: u64, db_id: u64, db_gen: u64) -> PluginRegistry {
  let mut registry = PluginRegistry::new();
  registry.set_scope(EngineScope::with_gen(
    OrgId::new(org_id),
    BaseDatabaseId::new(db_id),
    db_gen,
  ));
  registry.register_builtin(&ProbePlugin);
  registry
    .install_builtin("probe_ext", None, None, false, false)
    .expect("install probe_ext");
  registry
}

/// Thin test wrapper supplying a no-op SQL reply on top of `LocalPluginCallCtx`,
/// since `LocalPluginCallCtx::exec_sql` intentionally rejects SQL without a session host.
struct LocalSqlStubHost<'a>(LocalPluginCallCtx<'a>);

impl EnginePluginHost for LocalSqlStubHost<'_> {
  fn exec_sql(
    &mut self,
    _sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> EngineResult<PluginSqlResult> {
    Ok(PluginSqlResult::default())
  }

  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    self.0.get_guc(name)
  }

  fn set_guc(&mut self, name: &str, value: &str) -> EngineResult<()> {
    self.0.set_guc(name, value)
  }

  fn is_aborted(&self) -> bool {
    self.0.is_aborted()
  }

  fn is_request_aborted(&self) -> bool {
    self.0.is_request_aborted()
  }

  fn abort_reason(&self) -> Option<PluginAbort> {
    self.0.abort_reason()
  }

  fn scope(&self) -> EngineScope {
    self.0.scope()
  }
}

#[test]
fn host_bridge_passes_spi_conformance() {
  let mut guc_map: HashMap<ExtName, String> = HashMap::new();
  let abort_src = AbortSource::new();
  let token = abort_src.token();
  let expected_tenant = TenantId::new(11).expect("non-zero tenant");
  let expected_db = SpiDatabaseId::new(22);

  let local = LocalPluginCallCtx::new(Some(&mut guc_map), Some(&token)).with_scope(
    EngineScope::with_gen(OrgId::new(11), BaseDatabaseId::new(22), 5),
  );
  let mut stub = LocalSqlStubHost(local);
  let mut bridge = SpiHostBridge(&mut stub);

  assert_eq!(
    poll_ready(check_plugin_host(
      &mut bridge,
      expected_tenant,
      expected_db
    )),
    Ok(())
  );
  assert_eq!(bridge.scope().db_gen, 5);
}

#[test]
fn local_host_bridge_forwards_guc_abort_and_sql_err() {
  let mut guc_map: HashMap<ExtName, String> = HashMap::new();
  let abort_src = AbortSource::new();
  let token = abort_src.token();

  let mut local = LocalPluginCallCtx::new(Some(&mut guc_map), Some(&token)).with_scope(
    EngineScope::with_gen(OrgId::new(3), BaseDatabaseId::new(9), 2),
  );
  let mut bridge = LocalHostBridge(&mut local);
  let live_tok = bridge.abort_token();
  assert!(!live_tok.is_aborted());
  assert_eq!(bridge.tenant_id(), TenantId::new(3).expect("tenant"));
  assert_eq!(bridge.db_id(), SpiDatabaseId::new(9));
  assert_eq!(bridge.scope().db_gen, 2);

  bridge.set_guc("Demo_Ext.Mode", "strict").expect("set_guc");
  assert_eq!(bridge.get_guc("demo_ext.mode").as_deref(), Some("strict"));

  let err = poll_ready(bridge.query_sql("SELECT 1", true, 1)).expect_err("no SQL host");
  match err {
    SpiPluginErr::Diag(diag) => assert_eq!(diag.sqlstate, SQLSTATE_FEATURE_NOT_SUPPORTED),
    other => panic!("unexpected error variant: {other}"),
  }

  abort_src.abort();
  assert!(live_tok.is_aborted());
  assert!(bridge.abort_token().is_aborted());
}

#[test]
fn catalog_and_registry_views_pass_spi_conformance() {
  let mut registry = build_registry(17, 8, 4);
  let expected_scope = SpiScope::with_gen(
    TenantId::new(17).expect("non-zero tenant"),
    SpiDatabaseId::new(8),
    4,
  );

  let catalog = SpiCatalogBridge(&registry);
  assert_eq!(
    check_plugin_catalog_view(
      &catalog,
      "probe_ext",
      "probe_id",
      &[SpiSqlType::Int4],
      "probe_ext.threshold",
    ),
    Ok(())
  );
  assert!(
    catalog
      .resolve_op("%%", Some(SpiSqlType::Int4), SpiSqlType::Int4)
      .is_some()
  );
  assert!(catalog.resolve_type("probe_ty").is_some());

  let mut view = SpiRegistryBridge(&mut registry);
  assert_eq!(
    check_plugin_registry_view(
      &mut view,
      "probe_ext",
      "probe_id",
      &[SpiSqlType::Int4],
      "probe_ext.threshold",
      expected_scope,
    ),
    Ok(())
  );
}
