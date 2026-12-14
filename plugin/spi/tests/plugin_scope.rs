//! Verifies `PluginScope`, shared `BuiltinCatalog`, per-scope isolation and
//! transactional `PluginDelta` savepoint rollback.

use std::borrow::Cow;

use anydb_base::{DatabaseId, OwnedDatum, SqlType, TenantId};
use anydb_plugin_spi::{
  DbPluginState, FuncSig, InstallExtOpt, InstalledExtension, LocalPluginCallCtx, PgPlugin,
  PluginDelta, PluginFuncDef, PluginGucDef, PluginHost, PluginIndexAmDef, PluginManifest,
  PluginOpDef, PluginRegistry, PluginScope, PluginSpec, PluginTypeDef, PluginUndoOp,
  Result as PluginResult,
};

fn identity(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  Ok(arg_li.first().cloned().unwrap_or(OwnedDatum::Null))
}

#[derive(Clone)]
struct ScopePlugin {
  manifest: PluginManifest,
  fn_name: String,
  fail_install: bool,
}

impl ScopePlugin {
  fn new(name: &str) -> Self {
    Self {
      manifest: PluginManifest::simple(name, "1.0", name),
      fn_name: format!("{name}_identity"),
      fail_install: false,
    }
  }

  fn with_require(mut self, require_li: &[&str]) -> Self {
    self.manifest.require_li = require_li.iter().map(|name| (*name).to_owned()).collect();
    self
  }

  fn failing(mut self) -> Self {
    self.fail_install = true;
    self
  }
}

fn install_failed(_host: &mut dyn PluginHost) -> PluginResult<()> {
  Err(anydb_plugin_spi::plugin_err("22000", "install hook failed"))
}

impl PgPlugin for ScopePlugin {
  fn spec(&self) -> PluginSpec {
    let spec = PluginSpec::new(self.manifest.clone())
      .with_func_li(vec![PluginFuncDef::scalar_fn(
        self.fn_name.as_str(),
        vec![SqlType::Int4],
        SqlType::Int4,
        identity,
      )])
      .with_type_li(vec![PluginTypeDef {
        name: format!("{}_type", self.manifest.name).into(),
        base_ty: SqlType::Int4,
        case_insensitive: false,
        input_func: None,
        output_func: None,
      }]);
    if self.fail_install {
      spec.with_install_hook(install_failed)
    } else {
      spec
    }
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
  registry.register_builtin(&ScopePlugin::new(name));
  registry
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
fn scope_keeps_tenant_and_database_apart() {
  let scope = PluginScope::new(TenantId::new(1), DatabaseId::new(2));
  assert_eq!(scope.tenant_id, TenantId::new(1));
  assert_eq!(scope.db_id, DatabaseId::new(2));
  assert_ne!(
    scope,
    PluginScope::new(TenantId::new(1), DatabaseId::new(3)),
    "databases of one tenant stay isolated"
  );
  let delta = PluginDelta::<PluginUndoOp>::new(scope);
  assert_eq!(delta.scope(), scope);
  assert!(delta.is_empty());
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
fn install_delta_rolls_back_registered_object() {
  let scope = PluginScope::new(TenantId::new(9), DatabaseId::new(9));
  let mut registry = registry_with("scope_ext");
  let mut delta = registry.begin_delta(scope);

  assert!(
    registry
      .install_builtin_recorded("scope_ext", opt(), None, &mut delta)
      .expect("install")
  );
  assert!(registry.is_installed_in(scope, "scope_ext"));
  assert!(
    registry
      .resolve_func_in(scope, "scope_ext_identity", 1)
      .is_some()
  );
  assert!(registry.resolve_type_in(scope, "scope_ext_type").is_some());
  assert_eq!(delta.len(), 1);

  registry.rollback_delta(&mut delta);
  assert!(!registry.is_installed_in(scope, "scope_ext"));
  assert!(
    registry
      .resolve_func_in(scope, "scope_ext_identity", 1)
      .is_none()
  );
  assert!(registry.resolve_type_in(scope, "scope_ext_type").is_none());
  assert!(delta.is_empty());
}

#[test]
fn oid_exhaustion_leaves_no_contributions() {
  let scope = PluginScope::new(TenantId::new(7), DatabaseId::new(7));
  let mut registry = registry_with("exhausted_ext");
  registry.set_next_oid(u32::MAX);

  assert!(
    registry
      .install_builtin_in(scope, "exhausted_ext", opt(), None)
      .is_err(),
    "OID exhaustion must fail the install"
  );
  assert!(!registry.is_installed_in(scope, "exhausted_ext"));
  assert!(
    registry
      .resolve_func_in(scope, "exhausted_ext_identity", 1)
      .is_none(),
    "no contributed function may leak"
  );
  assert!(
    registry
      .resolve_type_in(scope, "exhausted_ext_type")
      .is_none(),
    "no contributed type may leak"
  );
}

#[test]
fn savepoint_rollback_keeps_earlier_install() {
  let scope = PluginScope::new(TenantId::new(3), DatabaseId::new(5));
  let mut registry = registry_with("first_ext");
  registry.register_builtin(&ScopePlugin::new("second_ext"));
  let mut delta = registry.begin_delta(scope);

  registry
    .install_builtin_recorded("first_ext", opt(), None, &mut delta)
    .expect("install first");
  let savepoint = delta.savepoint();
  registry
    .install_builtin_recorded("second_ext", opt(), None, &mut delta)
    .expect("install second");
  assert!(registry.is_installed_in(scope, "first_ext"));
  assert!(registry.is_installed_in(scope, "second_ext"));

  let undo_li = delta.rollback_to(savepoint);
  assert_eq!(undo_li.len(), 1);
  registry.apply_undo_li_in(scope, undo_li);
  assert!(registry.is_installed_in(scope, "first_ext"));
  assert!(!registry.is_installed_in(scope, "second_ext"));

  registry.rollback_delta(&mut delta);
  assert!(!registry.is_installed_in(scope, "first_ext"));
}

#[test]
fn drop_delta_restores_the_installed_extension() {
  let scope = PluginScope::new(TenantId::new(4), DatabaseId::new(4));
  let mut registry = registry_with("drop_ext");
  registry
    .install_builtin_in(scope, "drop_ext", opt(), None)
    .expect("install");
  let mut delta = registry.begin_delta(scope);

  assert!(
    registry
      .drop_extension_recorded("drop_ext", false, false, None, &mut delta)
      .expect("drop")
  );
  assert!(!registry.is_installed_in(scope, "drop_ext"));
  assert_eq!(delta.len(), 1);

  registry.rollback_delta(&mut delta);
  assert!(registry.is_installed_in(scope, "drop_ext"));
  assert!(
    registry
      .resolve_func_in(scope, "drop_ext_identity", 1)
      .is_some()
  );
  assert!(registry.resolve_type_in(scope, "drop_ext_type").is_some());
}

#[test]
fn recorded_install_unloads_cascaded_prerequisites_on_rollback() {
  let scope = PluginScope::new(TenantId::new(6), DatabaseId::new(6));
  let mut registry = PluginRegistry::new();
  registry.register_builtin(&ScopePlugin::new("base_ext"));
  registry.register_builtin(&ScopePlugin::new("main_ext").with_require(&["base_ext"]));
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
  assert!(registry.is_installed_in(scope, "base_ext"));
  assert!(registry.is_installed_in(scope, "main_ext"));
  assert_eq!(delta.len(), 2);

  registry.rollback_delta(&mut delta);
  assert!(!registry.is_installed_in(scope, "main_ext"));
  assert!(!registry.is_installed_in(scope, "base_ext"));
}

#[test]
fn failed_cascade_install_leaks_no_prerequisite() {
  let scope = PluginScope::new(TenantId::new(7), DatabaseId::new(1));
  let mut registry = PluginRegistry::new();
  registry.register_builtin(&ScopePlugin::new("prereq_ext"));
  registry.register_builtin(
    &ScopePlugin::new("broken_ext")
      .with_require(&["prereq_ext"])
      .failing(),
  );
  let mut delta = registry.begin_delta(scope);
  let mut host = LocalPluginCallCtx::new(None, None);

  let err = registry
    .install_builtin_recorded(
      "broken_ext",
      InstallExtOpt {
        cascade: true,
        ..opt()
      },
      Some(&mut host),
      &mut delta,
    )
    .expect_err("install hook must fail");
  assert_eq!(err.sqlstate, "22000");
  assert!(
    !registry.is_installed_in(scope, "prereq_ext"),
    "failed cascade leaked its prerequisite"
  );
  assert!(!registry.is_installed_in(scope, "broken_ext"));
  assert!(
    registry
      .resolve_func_in(scope, "prereq_ext_identity", 1)
      .is_none()
  );
  assert!(delta.is_empty());
}

#[test]
fn cascade_drop_restores_builtin_and_native_object() {
  let scope = PluginScope::new(TenantId::new(8), DatabaseId::new(2));
  let mut registry = PluginRegistry::new();
  registry.register_builtin(&ScopePlugin::new("base_ext"));
  registry.register_builtin(&ScopePlugin::new("native_dep").with_require(&["base_ext"]));
  registry
    .install_builtin_in(scope, "base_ext", opt(), None)
    .expect("install base");
  // Register a native ABI extension with objects that no built-in provider owns.
  registry.register_func_in(
    scope,
    PluginFuncDef::scalar_fn("native_add", vec![SqlType::Int4], SqlType::Int4, identity),
  );
  registry.register_type_in(
    scope,
    PluginTypeDef {
      name: "native_ty".into(),
      base_ty: SqlType::Int4,
      case_insensitive: false,
      input_func: None,
      output_func: None,
    },
  );
  registry.register_guc_in(
    scope,
    PluginGucDef {
      name: "native_ext.limit".into(),
      default_val: "7".into(),
      short_desc: String::new().into(),
    },
  );
  registry.register_op_in(
    scope,
    PluginOpDef {
      symbol: "@@".into(),
      left_ty: Some(SqlType::Int4),
      right_ty: SqlType::Int4,
      ret_ty: SqlType::Int4,
      func_name: "native_add".into(),
    },
  );
  let am = PluginIndexAmDef {
    name: "native_am".into(),
    opclass_li: Cow::Owned(vec!["native_ops".into()]),
  };
  let mut native = installed("native_dep", 0);
  native.from_native_abi = true;
  native.func_name_li = vec![String::from("native_add")];
  native.func_sig_li = vec![FuncSig {
    name: String::from("native_add"),
    arg_ty_li: vec![SqlType::Int4],
    variadic: false,
  }];
  native.type_name_li = vec![String::from("native_ty")];
  native.guc_name_li = vec![String::from("native_ext.limit")];
  native.op_def_li = vec![PluginOpDef {
    symbol: "@@".into(),
    left_ty: Some(SqlType::Int4),
    right_ty: SqlType::Int4,
    ret_ty: SqlType::Int4,
    func_name: "native_add".into(),
  }];
  native.index_am_li = vec![am];
  native.require_li = vec![String::from("base_ext")];
  registry
    .record_installed_in(scope, native)
    .expect("record native extension");

  let mut delta = registry.begin_delta(scope);
  assert!(
    registry
      .drop_extension_recorded("base_ext", false, true, None, &mut delta)
      .expect("cascade drop")
  );
  assert_eq!(delta.len(), 2, "base and its dependent are both recorded");
  assert!(!registry.is_installed_in(scope, "base_ext"));
  assert!(!registry.is_installed_in(scope, "native_dep"));
  assert!(registry.resolve_func_in(scope, "native_add", 1).is_none());
  assert!(registry.resolve_type_in(scope, "native_ty").is_none());
  assert!(registry.get_guc_in(scope, "native_ext.limit").is_none());
  assert!(registry.index_am_in(scope, "native_am").is_none());

  registry.rollback_delta(&mut delta);
  assert!(registry.is_installed_in(scope, "base_ext"));
  assert!(registry.is_installed_in(scope, "native_dep"));
  assert!(
    registry
      .resolve_func_in(scope, "base_ext_identity", 1)
      .is_some()
  );
  assert!(registry.resolve_func_in(scope, "native_add", 1).is_some());
  assert_eq!(
    registry
      .resolve_type_in(scope, "native_ty")
      .map(|ty| ty.base_ty),
    Some(SqlType::Int4)
  );
  assert_eq!(registry.get_guc_in(scope, "native_ext.limit"), Some("7"));
  assert!(registry.index_am_in(scope, "native_am").is_some());
}

#[test]
fn scoped_view_keeps_scope_state_when_active_scope_differs() {
  let left = PluginScope::new(TenantId::new(11), DatabaseId::new(1));
  let right = PluginScope::new(TenantId::new(11), DatabaseId::new(2));
  let mut registry = registry_with("view_ext");
  registry
    .install_builtin_in(left, "view_ext", opt(), None)
    .expect("install left");
  registry.register_op_in(
    left,
    PluginOpDef {
      symbol: "?#".into(),
      left_ty: Some(SqlType::Int4),
      right_ty: SqlType::Int4,
      ret_ty: SqlType::Int4,
      func_name: "view_ext_identity".into(),
    },
  );
  registry.register_guc_in(
    left,
    PluginGucDef {
      name: "view_ext.limit".into(),
      default_val: "7".into(),
      short_desc: String::new().into(),
    },
  );

  // The shared registry is currently pointing at another database.
  registry.set_scope(right);
  let view = registry.scoped_view(left);

  assert_eq!(view.active_scope(), left);
  assert!(view.is_installed_in(left, "view_ext"));
  assert!(view.resolve_func_in(left, "view_ext_identity", 1).is_some());
  assert!(view.resolve_type_in(left, "view_ext_type").is_some());
  assert!(
    view
      .resolve_op_in(left, "?#", Some(SqlType::Int4), SqlType::Int4)
      .is_some()
  );
  assert_eq!(view.get_guc_in(left, "view_ext.limit"), Some("7"));
  assert!(!view.is_installed_in(right, "view_ext"));
}

#[test]
fn cross_scope_installs_stay_invisible() {
  let left = PluginScope::new(TenantId::new(1), DatabaseId::new(1));
  let right = PluginScope::new(TenantId::new(1), DatabaseId::new(2));
  let other_tenant = PluginScope::new(TenantId::new(2), DatabaseId::new(1));
  let mut registry = registry_with("shared_ext");
  registry.register_builtin(&ScopePlugin::new("other_ext"));

  let mut left_delta = registry.begin_delta(left);
  registry
    .install_builtin_recorded("shared_ext", opt(), None, &mut left_delta)
    .expect("install left");
  registry
    .install_builtin_in(right, "other_ext", opt(), None)
    .expect("install right");

  assert!(registry.is_installed_in(left, "shared_ext"));
  assert!(!registry.is_installed_in(right, "shared_ext"));
  assert!(!registry.is_installed_in(other_tenant, "shared_ext"));
  assert!(
    registry
      .resolve_func_in(left, "shared_ext_identity", 1)
      .is_some()
  );
  assert!(
    registry
      .resolve_func_in(right, "shared_ext_identity", 1)
      .is_none()
  );
  assert!(registry.is_installed_in(right, "other_ext"));
  assert!(!registry.is_installed_in(left, "other_ext"));
  assert_eq!(registry.installed_li_in(left).len(), 1);
  assert_eq!(registry.installed_li_in(right).len(), 1);

  // Scope-less lookups follow the active scope, never another database.
  registry.set_scope(left);
  assert!(registry.is_installed("shared_ext"));
  assert!(!registry.is_installed("other_ext"));
  registry.set_scope(right);
  assert!(!registry.is_installed("shared_ext"));
  assert!(registry.is_installed("other_ext"));

  let mut right_delta = registry.begin_delta(right);
  registry
    .drop_extension_recorded("other_ext", false, false, None, &mut right_delta)
    .expect("drop right");
  assert!(registry.is_installed_in(left, "shared_ext"));
  assert!(!registry.is_installed_in(right, "other_ext"));
  registry.rollback_delta(&mut right_delta);
  assert!(registry.is_installed_in(right, "other_ext"));
}

#[test]
fn separate_scope_produce_independent_delta() {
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

#[test]
fn savepoint_rollback_restores_only_the_later_drop() {
  let scope = PluginScope::new(TenantId::new(12), DatabaseId::new(3));
  let mut registry = registry_with("first_ext");
  registry.register_builtin(&ScopePlugin::new("second_ext"));
  registry
    .install_builtin_in(scope, "first_ext", opt(), None)
    .expect("install first");
  registry
    .install_builtin_in(scope, "second_ext", opt(), None)
    .expect("install second");
  let mut delta = registry.begin_delta(scope);

  registry
    .drop_extension_recorded("first_ext", false, false, None, &mut delta)
    .expect("drop first");
  let savepoint = delta.savepoint();
  registry
    .drop_extension_recorded("second_ext", false, false, None, &mut delta)
    .expect("drop second");
  assert!(!registry.is_installed_in(scope, "first_ext"));
  assert!(!registry.is_installed_in(scope, "second_ext"));

  let undo_li = delta.rollback_to(savepoint);
  registry.apply_undo_li_in(scope, undo_li);
  assert!(!registry.is_installed_in(scope, "first_ext"));
  assert!(registry.is_installed_in(scope, "second_ext"));
  assert!(
    registry
      .resolve_func_in(scope, "second_ext_identity", 1)
      .is_some()
  );
  assert!(registry.resolve_type_in(scope, "second_ext_type").is_some());

  registry.rollback_delta(&mut delta);
  assert!(registry.is_installed_in(scope, "first_ext"));
  assert!(
    registry
      .resolve_func_in(scope, "first_ext_identity", 1)
      .is_some()
  );
}

#[test]
fn same_extension_name_stays_isolated_across_tenants() {
  let left = PluginScope::new(TenantId::new(21), DatabaseId::new(1));
  let right = PluginScope::new(TenantId::new(22), DatabaseId::new(1));
  let mut registry = registry_with("tenant_ext");
  let mut left_delta = registry.begin_delta(left);

  registry
    .install_builtin_recorded("tenant_ext", opt(), None, &mut left_delta)
    .expect("install left");
  registry
    .install_builtin_in(right, "tenant_ext", opt(), None)
    .expect("install right");

  assert!(registry.is_installed_in(left, "tenant_ext"));
  assert!(registry.is_installed_in(right, "tenant_ext"));
  assert_eq!(left_delta.scope(), left);
  assert_eq!(left_delta.len(), 1);

  registry
    .drop_extension_in(right, "tenant_ext", false)
    .expect("drop right");
  assert!(registry.is_installed_in(left, "tenant_ext"));
  assert!(!registry.is_installed_in(right, "tenant_ext"));
  assert!(
    registry
      .resolve_func_in(left, "tenant_ext_identity", 1)
      .is_some()
  );
  assert!(
    registry
      .resolve_func_in(right, "tenant_ext_identity", 1)
      .is_none()
  );

  registry.rollback_delta(&mut left_delta);
  assert!(!registry.is_installed_in(left, "tenant_ext"));
}

#[test]
fn tenant_install_never_mutates_preinstalled_view() {
  let mut registry = registry_with("auto_ext");
  registry
    .install_preinstalled("auto_ext")
    .expect("preinstall into the core-wide view");
  assert!(registry.is_preinstalled("auto_ext"));
  assert!(registry.preinstalled_snapshot("auto_ext").is_some());

  let scope = PluginScope::new(TenantId::new(31), DatabaseId::new(4));
  registry
    .install_builtin_in(scope, "auto_ext", opt(), None)
    .expect("tenant install");
  registry
    .drop_extension_in(scope, "auto_ext", false)
    .expect("tenant drop");

  assert!(registry.installed_snapshot_in(scope, "auto_ext").is_none());
  assert!(registry.preinstalled_snapshot("auto_ext").is_some());
  assert!(
    registry
      .resolve_func_in(scope, "auto_ext_identity", 1)
      .is_some()
  );
}

#[test]
fn scope_generation_isolates_recreated_same_id_database() {
  let tenant_id = TenantId::new(42);
  let db_id = DatabaseId::new(7);
  let gen1 = PluginScope::with_gen(tenant_id, db_id, 1);
  let gen2 = PluginScope::with_gen(tenant_id, db_id, 2);
  assert_ne!(gen1, gen2);
  assert!(gen1.same_db(gen2));
  assert_eq!(gen1.db_gen(), 1);
  assert_eq!(gen2.db_gen(), 2);

  let mut registry = registry_with("gen_ext");
  registry
    .install_builtin_in(gen1, "gen_ext", opt(), None)
    .expect("install gen1");
  registry.set_guc_in(gen1, "gen_ext.mode", "legacy");

  assert!(registry.is_installed_in(gen1, "gen_ext"));
  assert!(!registry.is_installed_in(gen2, "gen_ext"));
  assert!(
    registry
      .resolve_func_in(gen2, "gen_ext_identity", 1)
      .is_none()
  );
  assert_eq!(registry.get_guc_in(gen2, "gen_ext.mode"), None);

  assert_eq!(registry.remove_db_scope_li(tenant_id, db_id), 1);
  assert!(!registry.has_scope(gen1));
  assert_eq!(registry.scope_cnt(), 0);
}

#[test]
fn drop_and_remove_scope_prune_db_map_and_cap_bounds_churn() {
  let mut registry = registry_with("churn_ext").with_max_scope_cnt(16);
  assert_eq!(registry.max_scope_cnt(), 16);

  // Drop removes empty scope view automatically so db_map stays clean.
  let ephemeral = PluginScope::with_gen(TenantId::new(1), DatabaseId::new(1), 1);
  registry
    .install_builtin_in(ephemeral, "churn_ext", opt(), None)
    .expect("install ephemeral");
  assert_eq!(registry.scope_cnt(), 1);
  registry
    .drop_extension_in(ephemeral, "churn_ext", false)
    .expect("drop ephemeral");
  assert!(!registry.has_scope(ephemeral));
  assert_eq!(registry.scope_cnt(), 0);

  // High-frequency switching across 1,000 scopes stays strictly bounded at max_scope_cnt.
  for idx in 1_u64..=1_000 {
    let scope = PluginScope::with_gen(TenantId::new(idx % 4 + 1), DatabaseId::new(idx), idx);
    registry.set_scope(scope);
    registry
      .install_builtin_in(scope, "churn_ext", opt(), None)
      .expect("install churn scope");
    assert!(registry.scope_cnt() <= 16);
  }
  assert_eq!(registry.scope_cnt(), 16);

  let active = registry.active_scope();
  assert!(registry.has_scope(active));
  assert!(registry.remove_scope(active).is_some());
  assert_eq!(registry.scope_cnt(), 15);
}
