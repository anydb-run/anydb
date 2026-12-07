//! Verifies `PluginScope`, shared `BuiltinCatalog` and transactional
//! `PluginDelta` savepoint rollback.

use std::rc::Rc;

use anydb_base::{DatabaseId, OwnedDatum, SqlType, TenantId};
use anydb_plugin_spi::{
  DbPluginState, InstallExtOpt, InstalledExtension, PgPlugin, PluginDelta, PluginFuncDef,
  PluginHost, PluginManifest, PluginRegistry, PluginScope, PluginTypeDef, Result as PluginResult,
};

fn identity(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  Ok(arg_li.first().cloned().unwrap_or(OwnedDatum::Null))
}

#[derive(Clone)]
struct ScopePlugin {
  manifest: PluginManifest,
  fn_name: String,
}

impl ScopePlugin {
  fn new(name: &str) -> Self {
    Self {
      manifest: PluginManifest::simple(name, "1.0", name),
      fn_name: format!("{name}_identity"),
    }
  }

  fn with_require(mut self, require_li: &[&str]) -> Self {
    self.manifest.require_li = require_li.iter().map(|name| (*name).to_owned()).collect();
    self
  }
}

impl PgPlugin for ScopePlugin {
  fn manifest(&self) -> PluginManifest {
    self.manifest.clone()
  }

  fn func_li(&self) -> Vec<PluginFuncDef> {
    vec![PluginFuncDef::scalar_fn(
      self.fn_name.as_str(),
      vec![SqlType::Int4],
      SqlType::Int4,
      identity,
    )]
  }

  fn type_li(&self) -> Vec<PluginTypeDef> {
    vec![PluginTypeDef {
      name: format!("{}_type", self.manifest.name),
      base_ty: SqlType::Int4,
      case_insensitive: false,
      input_func: None,
      output_func: None,
    }]
  }
}

fn opt() -> InstallExtOpt<'static> {
  InstallExtOpt {
    schema: None,
    version: None,
    if_not_exists: false,
    cascade: false,
  }
}

fn registry_with(name: &str) -> PluginRegistry {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(Rc::new(ScopePlugin::new(name)));
  registry
}

#[test]
fn scope_keeps_tenant_and_database_apart() {
  let scope = PluginScope::new(TenantId::new(1), DatabaseId::new(2));
  assert_eq!(scope.tenant_id, TenantId::new(1));
  assert_eq!(scope.db_id, DatabaseId::new(2));
  assert_ne!(
    scope,
    PluginScope::new(TenantId::new(1), DatabaseId::new(3)),
    "databases of one tenant stay isolated"
  );
  let delta = PluginDelta::new(scope);
  assert_eq!(delta.scope(), scope);
  assert!(delta.is_empty());
}

fn installed(name: &str, oid: u32) -> InstalledExtension {
  InstalledExtension {
    oid,
    name: String::from(name),
    schema: String::from("public"),
    version: String::from("1.0"),
    relocatable: true,
    comment: String::new(),
    from_native_abi: false,
    func_name_li: Vec::new(),
    func_sig_li: Vec::new(),
    type_name_li: Vec::new(),
    op_def_li: Vec::new(),
    guc_name_li: Vec::new(),
    index_am_li: Vec::new(),
    require_li: Vec::new(),
  }
}

#[test]
fn db_plugin_state_stays_inside_its_scope() {
  let left_scope = PluginScope::new(TenantId::new(2), DatabaseId::new(1));
  let right_scope = PluginScope::new(TenantId::new(2), DatabaseId::new(2));
  let mut left = DbPluginState::new(left_scope);
  let right = DbPluginState::new(right_scope);

  assert!(left.is_empty());
  assert_eq!(left.insert(installed("alpha", 16_384)), None);
  assert_eq!(left.len(), 1);
  assert!(left.get("alpha").is_some());
  assert!(right.is_empty());
  assert!(right.get("alpha").is_none());
  assert_eq!(left.scope(), left_scope);
  assert_eq!(right.scope(), right_scope);
  assert_eq!(left.installed_li()[0].oid, 16_384);
  assert_eq!(left.remove("alpha").map(|ext| ext.oid), Some(16_384));
  assert!(left.is_empty());
}

#[test]
fn builtin_catalog_is_shared_independent_of_install_state() {
  let registry = registry_with("scope_ext");
  assert!(registry.has_builtin("scope_ext"));
  assert_eq!(
    registry
      .builtin_manifest("scope_ext")
      .map(|manifest| manifest.default_version),
    Some(String::from("1.0"))
  );
  assert!(!registry.is_installed("scope_ext"));
  assert_eq!(registry.available_li().len(), 1);
}

#[test]
fn install_delta_rolls_back_registered_objects() {
  let scope = PluginScope::new(TenantId::new(9), DatabaseId::new(9));
  let mut registry = registry_with("scope_ext");
  let mut delta = registry.begin_delta(scope);

  assert!(
    registry
      .install_builtin_recorded("scope_ext", opt(), None, &mut delta)
      .expect("install")
  );
  assert!(registry.is_installed("scope_ext"));
  assert!(registry.resolve_func("scope_ext_identity", 1).is_some());
  assert!(registry.resolve_type("scope_ext_type").is_some());
  assert_eq!(delta.len(), 1);

  registry.rollback_delta(&mut delta);
  assert!(!registry.is_installed("scope_ext"));
  assert!(registry.resolve_func("scope_ext_identity", 1).is_none());
  assert!(registry.resolve_type("scope_ext_type").is_none());
  assert!(delta.is_empty());
}

#[test]
fn savepoint_rollback_keeps_earlier_installs() {
  let scope = PluginScope::new(TenantId::new(3), DatabaseId::new(5));
  let mut registry = registry_with("first_ext");
  registry.register_builtin(Rc::new(ScopePlugin::new("second_ext")));
  let mut delta = registry.begin_delta(scope);

  registry
    .install_builtin_recorded("first_ext", opt(), None, &mut delta)
    .expect("install first");
  let savepoint = delta.savepoint();
  registry
    .install_builtin_recorded("second_ext", opt(), None, &mut delta)
    .expect("install second");
  assert!(registry.is_installed("first_ext"));
  assert!(registry.is_installed("second_ext"));

  let undo_li = delta.rollback_to(savepoint);
  assert_eq!(undo_li.len(), 1);
  registry.apply_undo_li(undo_li);
  assert!(registry.is_installed("first_ext"));
  assert!(!registry.is_installed("second_ext"));

  registry.rollback_delta(&mut delta);
  assert!(!registry.is_installed("first_ext"));
}

#[test]
fn drop_delta_restores_the_installed_extension() {
  let scope = PluginScope::new(TenantId::new(4), DatabaseId::new(4));
  let mut registry = registry_with("drop_ext");
  registry
    .install_builtin("drop_ext", None, None, false, false)
    .expect("install");
  let mut delta = registry.begin_delta(scope);

  assert!(
    registry
      .drop_extension_recorded("drop_ext", false, None, &mut delta)
      .expect("drop")
  );
  assert!(!registry.is_installed("drop_ext"));
  assert_eq!(delta.len(), 1);

  registry.rollback_delta(&mut delta);
  assert!(registry.is_installed("drop_ext"));
  assert!(registry.resolve_func("drop_ext_identity", 1).is_some());
  assert!(registry.resolve_type("drop_ext_type").is_some());
}

#[test]
fn recorded_install_unloads_cascaded_prerequisites_on_rollback() {
  let scope = PluginScope::new(TenantId::new(6), DatabaseId::new(6));
  let mut registry = PluginRegistry::new();
  registry.register_builtin(Rc::new(ScopePlugin::new("base_ext")));
  registry.register_builtin(Rc::new(
    ScopePlugin::new("main_ext").with_require(&["base_ext"]),
  ));
  let mut delta = registry.begin_delta(scope);

  registry
    .install_builtin_recorded(
      "main_ext",
      InstallExtOpt {
        cascade: true,
        ..opt()
      },
      None,
      &mut delta,
    )
    .expect("cascade install");
  assert!(registry.is_installed("base_ext"));
  assert!(registry.is_installed("main_ext"));
  assert_eq!(delta.len(), 2);

  registry.rollback_delta(&mut delta);
  assert!(!registry.is_installed("main_ext"));
  assert!(!registry.is_installed("base_ext"));
}

#[test]
fn separate_scopes_produce_independent_deltas() {
  let left_scope = PluginScope::new(TenantId::new(1), DatabaseId::new(1));
  let right_scope = PluginScope::new(TenantId::new(1), DatabaseId::new(2));
  let mut registry = registry_with("shared_ext");
  let mut left = registry.begin_delta(left_scope);
  let right = registry.begin_delta(right_scope);

  registry
    .install_builtin_recorded("shared_ext", opt(), None, &mut left)
    .expect("install");

  assert_eq!(left.len(), 1);
  assert!(right.is_empty());
  assert_eq!(left.scope().db_id, DatabaseId::new(1));
  assert_eq!(right.scope().db_id, DatabaseId::new(2));
}
