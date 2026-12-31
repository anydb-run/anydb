//! Catalog view and typed overload resolution parity checks.

use std::ptr;

use anydb_mock_plugin::{MockPlugin, MockPluginRegistry};
use anydb_plugin_core::PluginRegistry;
use anydb_spi_plugin::{
  PluginCatalogView, PluginFuncDef as SpiPluginFuncDef, PluginGucDef, PluginManifest, PluginOpDef,
  PluginRegistryView, PluginResult, PluginScope, PluginSetBuf, PluginTypeDef,
};
use anydb_spi_type::{DatabaseId, Datum, OwnedDatum, SqlType, TenantId};
use hio_sync::AbortToken;

use super::mock_parity_add;

fn mock_noop_set(
  _arg_li: &[Datum<'_>],
  _token: AbortToken,
  out: &mut PluginSetBuf,
) -> PluginResult<()> {
  out.push_row_1(OwnedDatum::Int4(1))
}

fn assert_catalog_parity(real: &dyn PluginCatalogView, mock: &dyn PluginCatalogView) {
  let manifest_r = real.manifest("PARITY_CAT").expect("real manifest");
  let manifest_m = mock.manifest("PARITY_CAT").expect("mock manifest");
  assert_eq!(manifest_r, manifest_m);
  assert!(ptr::eq(
    manifest_r,
    real.manifest("parity_cat").expect("real manifest repeat")
  ));
  assert!(ptr::eq(
    manifest_m,
    mock.manifest("parity_cat").expect("mock manifest repeat")
  ));
  assert!(real.manifest("__missing_ext__").is_none());
  assert!(mock.manifest("__missing_ext__").is_none());

  let exact_r = real.resolve_func("poly_fn", 1).expect("real exact");
  let exact_m = mock.resolve_func("poly_fn", 1).expect("mock exact");
  assert_eq!(exact_r, exact_m);
  assert!(!exact_r.variadic);
  assert!(!exact_m.variadic);
  assert!(ptr::eq(
    exact_r,
    real.resolve_func("POLY_FN", 1).expect("real exact repeat")
  ));
  assert!(ptr::eq(
    exact_m,
    mock.resolve_func("POLY_FN", 1).expect("mock exact repeat")
  ));

  let var_r = real.resolve_func("poly_fn", 2).expect("real variadic");
  let var_m = mock.resolve_func("poly_fn", 2).expect("mock variadic");
  assert_eq!(var_r, var_m);
  assert!(var_r.variadic);
  assert!(var_m.variadic);
  assert!(real.resolve_func("poly_fn", 0).is_none());
  assert!(mock.resolve_func("poly_fn", 0).is_none());

  assert!(!real.func_returns_set("poly_fn", 1));
  assert!(!mock.func_returns_set("poly_fn", 1));
  assert!(real.func_returns_set("poly_set", 1));
  assert!(mock.func_returns_set("poly_set", 1));
  assert!(!real.func_returns_set("__missing_fn__", 1));
  assert!(!mock.func_returns_set("__missing_fn__", 1));

  let typed_exact_r = real
    .resolve_func_typed("poly_fn", &[SqlType::Int4])
    .expect("real typed exact");
  let typed_exact_m = mock
    .resolve_func_typed("poly_fn", &[SqlType::Int4])
    .expect("mock typed exact");
  assert_eq!(typed_exact_r, typed_exact_m);
  assert!(!typed_exact_r.variadic);
  assert!(!typed_exact_m.variadic);
  assert!(ptr::eq(typed_exact_r, exact_r));
  assert!(ptr::eq(typed_exact_m, exact_m));
  assert!(ptr::eq(
    typed_exact_r,
    real
      .resolve_func_typed("POLY_FN", &[SqlType::Int4])
      .expect("real typed exact repeat")
  ));
  assert!(ptr::eq(
    typed_exact_m,
    mock
      .resolve_func_typed("POLY_FN", &[SqlType::Int4])
      .expect("mock typed exact repeat")
  ));

  let typed_r = real
    .resolve_func_typed("poly_fn", &[SqlType::Int4, SqlType::Int4])
    .expect("real typed");
  let typed_m = mock
    .resolve_func_typed("poly_fn", &[SqlType::Int4, SqlType::Int4])
    .expect("mock typed");
  assert_eq!(typed_r, typed_m);
  assert!(typed_r.variadic);
  assert!(typed_m.variadic);
  assert!(ptr::eq(typed_r, var_r));
  assert!(ptr::eq(typed_m, var_m));
  assert!(ptr::eq(
    typed_r,
    real
      .resolve_func_typed("POLY_FN", &[SqlType::Int4, SqlType::Int4])
      .expect("real typed repeat")
  ));
  assert!(
    real
      .resolve_func_typed("poly_fn", &[SqlType::Bool])
      .is_none()
  );
  assert!(
    mock
      .resolve_func_typed("poly_fn", &[SqlType::Bool])
      .is_none()
  );

  let op_r = real
    .resolve_op("+~", Some(SqlType::Int4), SqlType::Int4)
    .expect("real op");
  let op_m = mock
    .resolve_op("+~", Some(SqlType::Int4), SqlType::Int4)
    .expect("mock op");
  assert_eq!(op_r, op_m);
  assert!(ptr::eq(
    op_r,
    real
      .resolve_op("+~", Some(SqlType::Int4), SqlType::Int4)
      .expect("real op repeat")
  ));
  assert!(real.resolve_op("??", None, SqlType::Int4).is_none());
  assert!(mock.resolve_op("??", None, SqlType::Int4).is_none());

  let ty_r = real.resolve_type("PARITY_TY").expect("real type");
  let ty_m = mock.resolve_type("PARITY_TY").expect("mock type");
  assert_eq!(ty_r, ty_m);
  assert!(ptr::eq(
    ty_r,
    real.resolve_type("parity_ty").expect("real type repeat")
  ));
  assert!(real.resolve_type("__missing_ty__").is_none());
  assert!(mock.resolve_type("__missing_ty__").is_none());

  let guc_r = real.get_guc("PARITY_CAT.MODE").expect("real guc");
  let guc_m = mock.get_guc("PARITY_CAT.MODE").expect("mock guc");
  assert_eq!(guc_r, guc_m);
  assert!(ptr::eq(
    guc_r,
    real.get_guc("parity_cat.mode").expect("real guc repeat")
  ));
  assert!(real.get_guc("parity_cat.missing").is_none());
  assert!(mock.get_guc("parity_cat.missing").is_none());
}

fn build_parity_catalog_plugin() -> MockPlugin {
  MockPlugin::new(PluginManifest::static_simple(
    "parity_cat",
    "1.2",
    "catalog parity test",
  ))
  .with_scalar(
    SpiPluginFuncDef::static_scalar("poly_fn", &[SqlType::Int4], SqlType::Int4).with_variadic(true),
    mock_parity_add,
  )
  .with_scalar(
    SpiPluginFuncDef::static_scalar("poly_fn", &[SqlType::Int4], SqlType::Int4),
    mock_parity_add,
  )
  .with_set(
    SpiPluginFuncDef::static_set("poly_set", &[SqlType::Text], SqlType::Text, &[]),
    mock_noop_set,
  )
  .with_op(PluginOpDef::static_binary(
    "+~",
    Some(SqlType::Int4),
    SqlType::Int4,
    SqlType::Int4,
    "poly_fn",
  ))
  .with_type(PluginTypeDef::static_def(
    "parity_ty",
    SqlType::Text,
    true,
    None,
    None,
  ))
  .with_guc(PluginGucDef::static_def("parity_cat.mode", "fast", "mode"))
}

#[test]
fn real_and_mock_catalog_views_match_overloads_missing_guc_and_scope() {
  let tenant = TenantId::new(3).expect("non-zero tenant");
  let scope_a = PluginScope::with_gen(tenant, DatabaseId::new(10), 1);
  let scope_b = PluginScope::with_gen(tenant, DatabaseId::new(20), 2);

  let mut real = PluginRegistry::new();
  real.register_builtin(build_parity_catalog_plugin());
  real.set_scope(scope_a);
  real
    .install_builtin("parity_cat", None, None, false, false)
    .expect("install in scope_a");

  let mut mock_a = MockPluginRegistry::new(scope_a);
  mock_a.register_plugin(&build_parity_catalog_plugin());

  assert_catalog_parity(&real, &mock_a);

  let reg_r: &mut dyn PluginRegistryView = &mut real;
  let reg_m: &mut dyn PluginRegistryView = &mut mock_a;
  assert_eq!(reg_r.active_scope(), scope_a);
  assert_eq!(reg_m.active_scope(), scope_a);
  reg_r.set_guc("PARITY_CAT.MODE", "strict");
  reg_m.set_guc("PARITY_CAT.MODE", "strict");
  assert_eq!(reg_r.get_guc("parity_cat.mode"), Some("strict"));
  assert_eq!(reg_m.get_guc("parity_cat.mode"), Some("strict"));

  real.set_scope(scope_b);
  let mock_b = MockPluginRegistry::new(scope_b);
  assert_eq!(real.active_scope(), scope_b);
  assert_eq!(mock_b.active_scope(), scope_b);
  assert!(real.resolve_func("poly_fn", 1).is_none());
  assert!(mock_b.resolve_func("poly_fn", 1).is_none());
  assert!(real.get_guc("parity_cat.mode").is_none());
  assert!(mock_b.get_guc("parity_cat.mode").is_none());
}
