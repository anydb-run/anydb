//! Verifies `PluginRegistry` implements the narrow SQL-facing view traits.

use anydb_base::{DatabaseId, OrgId, OwnedDatum, SqlType};
use anydb_engine_spi::{
  PluginCatalogView, PluginFuncDef, PluginHost, PluginRegistryView, PluginScope, PluginTypeDef,
  Result as PluginResult,
};
use anydb_plugin_spi::{PluginGucDef, PluginRegistry};

fn identity(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  match arg_li.first() {
    Some(value) => Ok(value.clone()),
    None => Ok(OwnedDatum::Null),
  }
}

fn emit_row(
  _arg_li: &[OwnedDatum],
  _host: &mut dyn PluginHost,
) -> PluginResult<Vec<Vec<OwnedDatum>>> {
  Ok(vec![vec![OwnedDatum::Int4(1)]])
}

fn probe_scope() -> PluginScope {
  PluginScope::new(OrgId::new(7), DatabaseId::new(8))
}

fn probe_registry() -> PluginRegistry {
  let mut registry = PluginRegistry::new();
  registry.set_scope(probe_scope());
  registry.register_func(PluginFuncDef::static_scalar(
    "scalar_probe",
    &[SqlType::Int4],
    SqlType::Int4,
    identity,
  ));
  registry.register_func(PluginFuncDef::static_set(
    "set_probe",
    &[SqlType::Int4],
    SqlType::Int4,
    emit_row,
  ));
  registry.register_type(PluginTypeDef::static_def(
    "probe_type",
    SqlType::Int4,
    false,
    None,
    None,
  ));
  registry.register_guc(PluginGucDef::static_def("probe.limit", "1", "probe limit"));
  registry
}

#[test]
fn registry_view_adapter_resolves_function_and_type() {
  let registry = probe_registry();
  let view: &dyn PluginCatalogView = &registry;
  let scalar = view
    .resolve_func("scalar_probe", 1)
    .expect("scalar function resolves");
  assert_eq!(scalar.ret_ty, SqlType::Int4);
  assert!(!scalar.returns_set());
  assert!(!view.func_returns_set("scalar_probe", 1));
  assert!(view.func_returns_set("set_probe", 1));
  assert!(!view.func_returns_set("missing_probe", 1));
  let set = view
    .resolve_func_typed("set_probe", &[SqlType::Int4])
    .expect("typed function resolves");
  assert!(set.returns_set());
  let custom = view
    .resolve_type("probe_type")
    .expect("custom type resolves");
  assert_eq!(custom.base_ty, SqlType::Int4);
}

#[test]
fn registry_view_adapter_forwards_guc_and_scope() {
  let mut registry = probe_registry();
  assert_eq!(
    PluginCatalogView::get_guc(&registry, "probe.limit"),
    Some(String::from("1"))
  );
  PluginRegistryView::set_guc(&mut registry, "probe.limit", "3");
  assert_eq!(
    PluginCatalogView::get_guc(&registry, "probe.limit"),
    Some(String::from("3"))
  );
  assert_eq!(PluginRegistryView::active_scope(&registry), probe_scope());
}
