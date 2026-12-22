//! Overload, opclass and prerequisite lookups that span the preinstalled and
//! per-database views.

use std::borrow::Cow;

use anydb_base::{DatabaseId, OrgId, OwnedDatum, SqlType};
use anydb_engine_spi::{
  PluginFuncDef, PluginHost, PluginOpDef, PluginScope, Result as PluginResult,
};
use anydb_plugin_spi::{
  ExtName, InstallExtOpt, PgPlugin, PluginGucDef, PluginIndexAmDef, PluginManifest, PluginRegistry,
  PluginSpec,
};

fn identity(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  Ok(arg_li.first().cloned().unwrap_or(OwnedDatum::Null))
}

fn scalar(name: &str, arg_ty_li: Vec<SqlType>) -> PluginFuncDef {
  PluginFuncDef::scalar_fn(name, arg_ty_li, SqlType::Int4, identity)
}

fn op(symbol: &'static str, left_ty: SqlType, right_ty: SqlType) -> PluginOpDef {
  PluginOpDef {
    symbol: Cow::Borrowed(symbol),
    left_ty: Some(left_ty),
    right_ty,
    ret_ty: SqlType::Bool,
    func_name: Cow::Borrowed("probe"),
  }
}

fn am(opclass_li: &[&'static str]) -> PluginIndexAmDef {
  PluginIndexAmDef {
    name: Cow::Borrowed("gin"),
    opclass_li: Cow::Owned(opclass_li.iter().map(|name| Cow::Borrowed(*name)).collect()),
  }
}

struct SpecPlugin {
  spec: PluginSpec,
}

impl PgPlugin for SpecPlugin {
  fn spec(&self) -> PluginSpec {
    self.spec.clone()
  }
}

fn plugin(
  name: &str,
  func_li: Vec<PluginFuncDef>,
  op_li: Vec<PluginOpDef>,
  am_li: Vec<PluginIndexAmDef>,
  require_li: &[&str],
) -> SpecPlugin {
  let mut manifest = PluginManifest::simple(name, "1.0", name);
  manifest.require_li = require_li.iter().map(|req| (*req).to_owned()).collect();
  SpecPlugin {
    spec: PluginSpec::new(manifest)
      .with_func_li(func_li)
      .with_op_li(op_li)
      .with_index_am_li(am_li),
  }
}

fn opt() -> InstallExtOpt<'static> {
  InstallExtOpt::default()
}

fn scope() -> PluginScope {
  PluginScope::new(OrgId::new(41), DatabaseId::new(3))
}

#[test]
fn preinstalled_overload_survives_an_explicit_sibling() {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(&plugin(
    "pre_ext",
    vec![scalar("overlap", vec![SqlType::Int4])],
    Vec::new(),
    Vec::new(),
    &[],
  ));
  registry.register_builtin(&plugin(
    "scope_ext",
    vec![scalar("overlap", vec![SqlType::Text])],
    Vec::new(),
    Vec::new(),
    &[],
  ));
  registry
    .install_preinstalled("pre_ext")
    .expect("preinstall");
  let scope = scope();
  registry
    .install_builtin_in(scope, "scope_ext", opt(), None)
    .expect("scope install");

  let text = registry
    .resolve_func_typed_in(scope, "overlap", &[SqlType::Text])
    .expect("explicit overload");
  assert_eq!(text.arg_ty_li.as_ref(), &[SqlType::Text]);
  let int = registry
    .resolve_func_typed_in(scope, "overlap", &[SqlType::Int4])
    .expect("preinstalled overload stays visible");
  assert_eq!(int.arg_ty_li.as_ref(), &[SqlType::Int4]);
}

#[test]
fn preinstalled_operator_overload_survives_an_explicit_sibling() {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(&plugin(
    "pre_op_ext",
    Vec::new(),
    vec![op("@@", SqlType::Int4, SqlType::Int4)],
    Vec::new(),
    &[],
  ));
  registry.register_builtin(&plugin(
    "scope_op_ext",
    Vec::new(),
    vec![op("@@", SqlType::Text, SqlType::Text)],
    Vec::new(),
    &[],
  ));
  registry
    .install_preinstalled("pre_op_ext")
    .expect("preinstall");
  let scope = scope();
  registry
    .install_builtin_in(scope, "scope_op_ext", opt(), None)
    .expect("scope install");

  let text = registry
    .resolve_op_in(scope, "@@", Some(SqlType::Text), SqlType::Text)
    .expect("explicit operator");
  assert_eq!(text.left_ty, Some(SqlType::Text));
  let int = registry
    .resolve_op_in(scope, "@@", Some(SqlType::Int4), SqlType::Int4)
    .expect("preinstalled operator stays visible");
  assert_eq!(int.left_ty, Some(SqlType::Int4));
}

#[test]
fn same_access_method_merges_opclasses_across_views() {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(&plugin(
    "pre_am_ext",
    Vec::new(),
    Vec::new(),
    vec![am(&["pre_ops"])],
    &[],
  ));
  registry.register_builtin(&plugin(
    "scope_am_ext",
    Vec::new(),
    Vec::new(),
    vec![am(&["scope_ops"])],
    &[],
  ));
  registry
    .install_preinstalled("pre_am_ext")
    .expect("preinstall");
  let scope = scope();
  registry
    .install_builtin_in(scope, "scope_am_ext", opt(), None)
    .expect("scope install");

  let merged = registry.index_am_in(scope, "gin").expect("gin registered");
  assert!(merged.opclass_li.iter().any(|name| name == "pre_ops"));
  assert!(merged.opclass_li.iter().any(|name| name == "scope_ops"));
}

#[test]
fn scope_install_accepts_a_preinstalled_prerequisite() {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(&plugin("base_pre", Vec::new(), Vec::new(), Vec::new(), &[]));
  registry.register_builtin(&plugin(
    "dep_scope",
    Vec::new(),
    Vec::new(),
    Vec::new(),
    &["base_pre"],
  ));
  registry
    .install_preinstalled("base_pre")
    .expect("preinstall");
  let scope = scope();

  registry
    .install_builtin_in(scope, "dep_scope", opt(), None)
    .expect("a preinstalled prerequisite satisfies the dependency");
  assert!(registry.is_installed_in(scope, "dep_scope"));
  assert!(registry.is_installed_in(scope, "base_pre"));
  assert!(
    registry.installed_snapshot_in(scope, "base_pre").is_none(),
    "the prerequisite must not be installed a second time in the scope"
  );
  assert_eq!(registry.preinstalled_li().len(), 1);
}

#[test]
fn guc_map_mut_seeds_preinstalled_defaults() {
  let pre = SpecPlugin {
    spec: PluginSpec::new(PluginManifest::simple("pre_guc_ext", "1.0", "pre guc")).with_guc_li(
      vec![PluginGucDef::static_def(
        "pre_guc_ext.limit",
        "7",
        "preinstalled limit",
      )],
    ),
  };
  let mut registry = PluginRegistry::new();
  registry.register_builtin(&pre);
  registry
    .install_preinstalled("pre_guc_ext")
    .expect("preinstall");
  let scope = scope();
  registry.set_scope(scope);

  let map = registry.guc_map_mut();
  assert_eq!(
    map.get("pre_guc_ext.limit").map(String::as_str),
    Some("7"),
    "the mutable map must expose preinstalled defaults"
  );
  map.insert(ExtName::new("pre_guc_ext.limit"), String::from("9"));

  assert_eq!(registry.get_guc_in(scope, "pre_guc_ext.limit"), Some("9"));
}

#[test]
fn cascade_does_not_duplicate_a_preinstalled_prerequisite() {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(&plugin("base_pre", Vec::new(), Vec::new(), Vec::new(), &[]));
  registry.register_builtin(&plugin(
    "dep_scope",
    Vec::new(),
    Vec::new(),
    Vec::new(),
    &["base_pre"],
  ));
  registry
    .install_preinstalled("base_pre")
    .expect("preinstall");
  let scope = scope();

  registry
    .install_builtin_in(
      scope,
      "dep_scope",
      InstallExtOpt {
        cascade: true,
        ..opt()
      },
      None,
    )
    .expect("cascade install");
  assert!(registry.installed_snapshot_in(scope, "base_pre").is_none());
  assert_eq!(registry.preinstalled_li().len(), 1);
}
