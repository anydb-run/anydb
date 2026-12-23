//! Conformance checks against `anydb_mock_plugin` directly on `PluginRegistry` and `LocalPluginCallCtx`.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_plugin::{
  MockPluginHost,
  conformance::{check_plugin_catalog_view, check_plugin_host, check_plugin_registry_view},
};
use anydb_plugin_core::{
  ExtName, LocalPluginCallCtx, PgPlugin, PluginFuncDef, PluginGucDef, PluginManifest,
  PluginRegistry, PluginSpec,
};
use anydb_spi_plugin::{
  PluginCatalogView, PluginErr, PluginHost as SpiPluginHost, PluginResult, PluginScope,
  PluginVolatility,
};
use anydb_spi_type::{DatabaseId, OwnedDatum, SqlType, TenantId};
use ihash::{HashMap, HashMapExt};

#[derive(Clone, Copy)]
struct SamplePlugin;

fn fn_echo(
  arg_li: &[OwnedDatum],
  _host: &mut dyn anydb_plugin_core::PluginHost,
) -> PluginResult<OwnedDatum> {
  Ok(arg_li.first().cloned().unwrap_or(OwnedDatum::Null))
}

impl PgPlugin for SamplePlugin {
  fn spec(&self) -> PluginSpec {
    PluginSpec::new(PluginManifest::simple("sample", "1.0.0", "sample plugin"))
      .with_func_li(vec![
        PluginFuncDef::static_scalar("sample_echo", &[SqlType::Text], SqlType::Text, fn_echo)
          .with_volatility(PluginVolatility::Immutable),
      ])
      .with_guc_li(vec![PluginGucDef::static_def(
        "sample.guc",
        "on",
        "sample guc",
      )])
  }
}

fn block_ready<F: Future>(fut: F) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut = pin!(fut);
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("unexpected pending future in local conformance check"),
  }
}

#[test]
fn registry_and_local_ctx_satisfy_spi_conformance() {
  let mut guc_map: HashMap<ExtName, String> = HashMap::new();
  let tenant_id = TenantId::new(1).expect("non-zero");
  let db_id = DatabaseId::new(2);
  let scope = PluginScope::new(tenant_id, db_id);
  let mut ctx = LocalPluginCallCtx::new(&mut guc_map).with_scope(scope);
  SpiPluginHost::set_guc(&mut ctx, "sample.guc", "on").expect("set_guc");
  assert_eq!(
    SpiPluginHost::get_guc(&ctx, "sample.guc").as_deref(),
    Some("on")
  );
  assert_eq!(SpiPluginHost::tenant_id(&ctx), tenant_id);
  assert_eq!(SpiPluginHost::db_id(&ctx), db_id);
  assert!(matches!(
    block_ready(SpiPluginHost::query_sql(&mut ctx, "SELECT 1", true, 1)),
    Err(PluginErr::Diag(diag)) if diag.sqlstate == "0A000"
  ));

  let mut mock_host = MockPluginHost::new(tenant_id, db_id);
  block_ready(check_plugin_host(&mut mock_host, tenant_id, db_id)).expect("host conformance");

  let mut reg = PluginRegistry::new();
  reg.register_builtin(&SamplePlugin);
  reg.set_scope(scope);
  assert!(
    reg
      .install_builtin("sample", None, None, false, false)
      .expect("install")
  );
  assert_eq!(
    PluginCatalogView::resolve_func(&reg, "sample_echo", 1).map(|d| d.name.into_owned()),
    Some(String::from("sample_echo"))
  );

  check_plugin_catalog_view(&reg, "sample", "sample_echo", &[SqlType::Text], "sample.guc")
    .expect("catalog view conformance");
  check_plugin_registry_view(
    &mut reg,
    "sample",
    "sample_echo",
    &[SqlType::Text],
    "sample.guc",
    scope,
  )
  .expect("registry view conformance");
}
