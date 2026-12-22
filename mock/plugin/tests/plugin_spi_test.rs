//! Integration tests covering `anydb_spi_plugin` and `anydb_mock_plugin` contracts.

use core::{
  future::Future,
  mem::size_of,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_plugin::{
  MockPlugin, MockPluginFactory, MockPluginHost, MockPluginRegistry, conformance,
};
use anydb_spi_plugin::{
  PgPlugin, PluginCatalogView, PluginErr, PluginFactory, PluginFuncDef, PluginGucDef, PluginHost,
  PluginIndexAmDef, PluginManifest, PluginOpDef, PluginOutCol, PluginRegistryView, PluginResult,
  PluginScope, PluginSqlResult, PluginSqlRow, PluginTypeDef, PluginVolatility,
};
use anydb_spi_type::{DatabaseId, OwnedDatum, SqlType, TenantId};
use hio_sync::AbortToken;

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(val) => val,
    Poll::Pending => panic!("mock future unexpectedly returned Pending"),
  }
}

const ARG_INT4: &[SqlType] = &[SqlType::Int4];
const ARG_INT4_PAIR: &[SqlType] = &[SqlType::Int4, SqlType::Int4];
const OUT_PAIR: &[PluginOutCol] = &[
  PluginOutCol::static_def("idx", SqlType::Int4),
  PluginOutCol::static_def("val", SqlType::Text),
];

fn add_i32(arg_li: &[OwnedDatum], token: AbortToken) -> PluginResult<OwnedDatum> {
  if token.is_aborted() {
    return Err(PluginErr::Aborted);
  }
  match (arg_li.first(), arg_li.get(1)) {
    (Some(OwnedDatum::Int4(lhs)), Some(OwnedDatum::Int4(rhs))) => Ok(OwnedDatum::Int4(lhs + rhs)),
    _ => Err(PluginErr::UnsupportedType("expected two int4 values".into())),
  }
}

fn expand_rows(arg_li: &[OwnedDatum], token: AbortToken) -> PluginResult<Vec<Vec<OwnedDatum>>> {
  if token.is_aborted() {
    return Err(PluginErr::Aborted);
  }
  let Some(OwnedDatum::Int4(cnt)) = arg_li.first() else {
    return Err(PluginErr::UnsupportedType("expected int4 count".into()));
  };
  let mut out = Vec::new();
  for idx in 0..(*cnt).max(0) {
    out.push(vec![
      OwnedDatum::Int4(idx),
      OwnedDatum::Text(format!("row_{idx}").into_boxed_str()),
    ]);
  }
  Ok(out)
}

fn build_demo_plugin() -> PluginResult<MockPlugin> {
  let manifest = PluginManifest::static_simple("demo_ext", "1.0", "demo extension");
  let add_fn = PluginFuncDef::static_scalar("demo_add", ARG_INT4_PAIR, SqlType::Int4)
    .with_volatility(PluginVolatility::Immutable);
  let gen_fn = PluginFuncDef::static_set("demo_rows", ARG_INT4, SqlType::Int4, OUT_PAIR)
    .with_volatility(PluginVolatility::Volatile);
  let plugin = MockPlugin::new(manifest)
    .with_scalar(add_fn, add_i32)
    .with_set(gen_fn, expand_rows)
    .with_op(PluginOpDef::static_binary(
      "+#",
      Some(SqlType::Int4),
      SqlType::Int4,
      SqlType::Int4,
      "demo_add",
    ))
    .with_type(PluginTypeDef::static_def(
      "demo_num",
      SqlType::Int4,
      false,
      None,
      None,
    ))
    .with_guc(PluginGucDef::static_def(
      "demo_ext.threshold",
      "0.5",
      "match threshold",
    ))
    .with_index_am(PluginIndexAmDef::static_def("demo_am", &[]));
  Ok(plugin)
}

#[test]
fn plugin_err_size_within_24_bytes() {
  assert!(size_of::<PluginErr>() <= 24);
  let diag = PluginErr::diag("22023", "bad value");
  assert_eq!(diag.to_string(), "bad value");
}

#[test]
fn host_guc_sql_and_abort_token() {
  block_on(async {
    let tenant = TenantId::new(7).expect("non-zero tenant");
    let db = DatabaseId::new(42);
    let mut host = MockPluginHost::new(tenant, db).with_gen(3);

    assert_eq!(host.tenant_id(), tenant);
    assert_eq!(host.db_id(), db);
    assert_eq!(host.scope(), PluginScope::with_gen(tenant, db, 3));

    host.set_guc("Demo_Ext.Threshold", "0.8").expect("set guc");
    assert_eq!(host.get_guc("demo_ext.threshold").as_deref(), Some("0.8"));

    host.set_fail_guc(Some(PluginErr::Guc("read-only".into())));
    assert!(matches!(
      host.set_guc("demo_ext.threshold", "0.9"),
      Err(PluginErr::Guc(_))
    ));
    host.set_fail_guc(None);

    host.push_sql_reply(Ok(PluginSqlResult {
      col_name_li: vec!["x".into()],
      col_ty_li: vec![SqlType::Int4],
      row_li: vec![PluginSqlRow {
        value_li: vec![OwnedDatum::Int4(9)],
      }],
      affected_row_cnt: 1,
    }));
    let res = host
      .query_sql("SELECT 9 AS x", true, 10)
      .await
      .expect("query_sql");
    assert_eq!(res.affected_row_cnt, 1);
    assert_eq!(host.sql_log_li().len(), 1);
    assert!(host.sql_log_li()[0].read_only);

    let tok = host.abort_token();
    assert!(!tok.is_aborted());
    host.trigger_abort();
    assert!(tok.is_aborted());
    assert_eq!(
      host.query_sql("SELECT 1", true, 0).await,
      Err(PluginErr::Aborted)
    );
    assert_eq!(host.set_guc("a", "b"), Err(PluginErr::Aborted));
  });
}

#[test]
fn registry_lookup_and_guc_mutation() {
  let tenant = TenantId::new(1).expect("root tenant");
  let scope = PluginScope::with_gen(tenant, DatabaseId::new(5), 2);
  let plugin = build_demo_plugin().expect("build demo plugin");
  let mut registry = MockPluginRegistry::new(scope);
  registry.register_plugin(&plugin);

  assert_eq!(registry.active_scope(), scope);
  let manifest = registry.manifest("DEMO_EXT").expect("manifest");
  assert_eq!(manifest.default_version.as_ref(), "1.0");
  assert!(registry.resolve_func("demo_add", 2).is_some());
  assert!(registry.resolve_func("demo_add", 1).is_none());
  assert!(!registry.func_returns_set("demo_add", 2));
  assert!(registry.func_returns_set("demo_rows", 1));
  assert!(
    registry
      .resolve_func_typed("demo_add", ARG_INT4_PAIR)
      .is_some()
  );
  assert!(
    registry
      .resolve_op("+#", Some(SqlType::Int4), SqlType::Int4)
      .is_some()
  );
  assert!(registry.resolve_type("DEMO_NUM").is_some());
  assert_eq!(
    registry.get_guc("demo_ext.threshold").as_deref(),
    Some("0.5")
  );
  registry
    .set_guc("demo_ext.threshold", "0.75")
    .expect("update guc");
  assert_eq!(
    registry.get_guc("demo_ext.threshold").as_deref(),
    Some("0.75")
  );
}

#[test]
fn factory_lifecycle_and_function_invocation() {
  block_on(async {
    let factory = MockPluginFactory::new("demo_ext", build_demo_plugin);
    assert_eq!(factory.name(), "demo_ext");
    let mut plugin = factory.create().expect("create plugin");

    let tenant = TenantId::new(3).expect("non-zero tenant");
    let mut host = MockPluginHost::new(tenant, DatabaseId::new(11));

    plugin.on_install(&mut host).await.expect("install");
    assert_eq!(plugin.install_cnt(), 1);
    assert_eq!(host.get_guc("demo_ext.threshold").as_deref(), Some("0.5"));

    let sum = plugin
      .invoke_scalar(
        "demo_add",
        &[OwnedDatum::Int4(19), OwnedDatum::Int4(23)],
        &mut host,
      )
      .await
      .expect("invoke demo_add");
    assert_eq!(sum, OwnedDatum::Int4(42));

    let null_res = plugin
      .invoke_scalar("demo_add", &[OwnedDatum::Null, OwnedDatum::Int4(5)], &mut host)
      .await
      .expect("strict null");
    assert_eq!(null_res, OwnedDatum::Null);

    assert!(matches!(
      plugin
        .invoke_scalar("demo_add", &[OwnedDatum::Int4(1)], &mut host)
        .await,
      Err(PluginErr::ArityMismatch {
        expected: 2,
        actual: 1
      })
    ));

    let row_li = plugin
      .invoke_set("demo_rows", &[OwnedDatum::Int4(2)], &mut host)
      .await
      .expect("invoke demo_rows");
    assert_eq!(row_li.len(), 2);
    assert_eq!(plugin.call_cnt(), 3);

    plugin.on_drop(&mut host).await.expect("drop");
    assert_eq!(plugin.drop_cnt(), 1);

    host.trigger_abort();
    assert_eq!(
      plugin
        .invoke_scalar(
          "demo_add",
          &[OwnedDatum::Int4(1), OwnedDatum::Int4(2)],
          &mut host
        )
        .await,
      Err(PluginErr::Aborted)
    );
  });
}

#[test]
fn plugin_conformance_suite_passes() {
  block_on(async {
    let tenant = TenantId::new(17).expect("non-zero tenant");
    let db = DatabaseId::new(8);
    let scope = PluginScope::with_gen(tenant, db, 4);
    let mut host = MockPluginHost::new(tenant, db).with_gen(4);
    conformance::check_plugin_host(&mut host, tenant, db)
      .await
      .expect("plugin host conformance");

    let mut plugin = build_demo_plugin().expect("build demo plugin");
    let mut registry = MockPluginRegistry::new(scope);
    registry.register_plugin(&plugin);
    conformance::check_plugin_catalog_view(
      &registry,
      "demo_ext",
      "demo_add",
      ARG_INT4_PAIR,
      "demo_ext.threshold",
    )
    .expect("plugin catalog view conformance");
    conformance::check_plugin_registry_view(
      &mut registry,
      "demo_ext",
      "demo_add",
      ARG_INT4_PAIR,
      "demo_ext.threshold",
      scope,
    )
    .expect("plugin registry view conformance");

    let set_arg = [OwnedDatum::Int4(2)];
    conformance::check_pg_plugin(
      &mut plugin,
      &mut host,
      "demo_add",
      &[OwnedDatum::Int4(10), OwnedDatum::Int4(32)],
      &OwnedDatum::Int4(42),
      Some(("demo_rows", &set_arg)),
    )
    .await
    .expect("pg plugin conformance");
  });
}
