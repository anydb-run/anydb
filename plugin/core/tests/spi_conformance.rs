//! Conformance checks sharing one canonical `PluginSet` and `PluginRegistry` across
//! `anydb_mock_plugin` doubles and compiled-in `PgPlugin` implementations.

use anydb_mock_plugin::{
  MockPlugin, MockPluginHost,
  conformance::{check_plugin_catalog_view, check_plugin_host, check_plugin_registry_view},
};
use anydb_plugin_core::{ExtName, LocalPluginCallCtx, PluginRegistry, PluginSet};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginGucDef, PluginHost, PluginManifest,
  PluginResult, PluginScope, PluginSetBuf, PluginVolatility,
};
use anydb_spi_type::{DatabaseId, Datum, OwnedDatum, SqlType, TenantId};
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

const SAMPLE_FUNC_LI: &[SpiPluginFuncDef] =
  &[
    SpiPluginFuncDef::static_scalar("sample_echo", &[SqlType::Text], SqlType::Text)
      .with_volatility(PluginVolatility::Immutable),
  ];
const SAMPLE_GUC_LI: &[PluginGucDef] =
  &[PluginGucDef::static_def("sample.guc", "on", "sample guc")];

#[derive(Clone)]
struct SamplePlugin {
  manifest: PluginManifest,
}

impl Default for SamplePlugin {
  fn default() -> Self {
    Self {
      manifest: PluginManifest::static_simple("sample", "1.0.0", "sample plugin"),
    }
  }
}

impl PgPlugin for SamplePlugin {
  fn manifest(&self) -> &PluginManifest {
    &self.manifest
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    SAMPLE_FUNC_LI
  }

  fn guc_li(&self) -> &[PluginGucDef] {
    SAMPLE_GUC_LI
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    if name.eq_ignore_ascii_case("sample_echo") {
      return Ok(arg_li.first().map_or(OwnedDatum::Null, Datum::to_owned));
    }
    Err(PluginErr::NotFound(name.into()))
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    Err(PluginErr::NotFound(name.into()))
  }
}

fn mock_add_i32(arg_li: &[Datum<'_>], token: AbortToken) -> PluginResult<OwnedDatum> {
  if token.is_aborted() {
    return Err(PluginErr::Aborted);
  }
  match (arg_li.first(), arg_li.get(1)) {
    (Some(Datum::Int4(a)), Some(Datum::Int4(b))) => Ok(OwnedDatum::Int4(a + b)),
    _ => Err(PluginErr::UnsupportedType(
      "expected two int4 values".into(),
    )),
  }
}

fn build_mock_plugin() -> PluginResult<MockPlugin> {
  let manifest = PluginManifest::static_simple("mock_demo", "1.0.0", "mock plugin");
  let add_fn =
    SpiPluginFuncDef::static_scalar("mock_add", &[SqlType::Int4, SqlType::Int4], SqlType::Int4)
      .with_volatility(PluginVolatility::Immutable);
  Ok(
    MockPlugin::new(manifest)
      .with_scalar(add_fn, mock_add_i32)
      .with_guc(PluginGucDef::static_def("mock_demo.flag", "on", "mock guc")),
  )
}

#[test]
fn registry_and_local_ctx_satisfy_spi_conformance() {
  let mut guc_map: HashMap<ExtName, String> = HashMap::new();
  let tenant_id = TenantId::new(1).expect("non-zero");
  let db_id = DatabaseId::new(2);
  let scope = PluginScope::new(tenant_id, db_id);
  let mut ctx = LocalPluginCallCtx::new(&mut guc_map).with_scope(scope);
  PluginHost::set_guc(&mut ctx, "sample.guc", "on");
  assert_eq!(
    PluginHost::get_guc(&ctx, "sample.guc").as_deref(),
    Some("on")
  );
  assert_eq!(PluginHost::tenant_id(&ctx), tenant_id);
  assert_eq!(PluginHost::db_id(&ctx), db_id);
  assert!(matches!(
    PluginHost::exec_sql(&mut ctx, "SELECT 1", true, 1),
    Err(PluginErr::Diag(diag)) if diag.sqlstate == "0A000"
  ));

  let mut mock_host = MockPluginHost::new(tenant_id, db_id);
  check_plugin_host(&mut mock_host, tenant_id, db_id).expect("host conformance");

  // Both SamplePlugin and MockPlugin populate the same real PluginRegistry via PluginSet.
  let set = PluginSet::new()
    .with_plugin(SamplePlugin::default())
    .with_plugin_factory(|| build_mock_plugin().expect("build mock plugin"));
  let mut reg = PluginRegistry::new();
  set.populate(&mut reg).expect("populate shared plugin set");
  reg.set_scope(scope);

  assert!(
    reg
      .install_builtin_with_host("sample", Default::default(), Some(&mut mock_host))
      .expect("install sample")
  );
  assert!(
    reg
      .install_builtin_with_host("mock_demo", Default::default(), Some(&mut mock_host))
      .expect("install mock_demo")
  );

  let sample_def = reg.resolve_func("sample_echo", 1).expect("sample_echo");
  assert_eq!(
    sample_def
      .invoke_scalar(&[Datum::Text("ok")], &mut ctx)
      .expect("invoke sample_echo"),
    OwnedDatum::Text("ok".into())
  );

  let mock_def = reg.resolve_func("mock_add", 2).expect("mock_add");
  assert_eq!(
    mock_def
      .invoke_scalar(&[Datum::Int4(10), Datum::Int4(32)], &mut mock_host)
      .expect("invoke mock_add"),
    OwnedDatum::Int4(42)
  );
  assert_eq!(mock_host.get_guc("mock_demo.flag").as_deref(), Some("on"));

  check_plugin_catalog_view(
    &reg,
    "sample",
    "sample_echo",
    &[SqlType::Text],
    "sample.guc",
  )
  .expect("sample catalog view conformance");
  check_plugin_catalog_view(
    &reg,
    "mock_demo",
    "mock_add",
    &[SqlType::Int4, SqlType::Int4],
    "mock_demo.flag",
  )
  .expect("mock catalog view conformance");
  check_plugin_registry_view(
    &mut reg,
    "sample",
    "sample_echo",
    &[SqlType::Text],
    "sample.guc",
    scope,
  )
  .expect("registry view conformance");

  assert!(
    reg
      .drop_extension_with_host("mock_demo", false, Some(&mut mock_host))
      .expect("drop mock_demo")
  );
}
