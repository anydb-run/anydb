//! Trait-only contract conformance checks for `anydb_spi_plugin`.

use anydb_spi_plugin::{
  PgPlugin, PluginCatalogView, PluginErr, PluginHost, PluginRegistryView, PluginScope, PluginSetBuf,
};
use anydb_spi_type::{DatabaseId, Datum, OwnedDatum, SqlType, TenantId};

fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond { Ok(()) } else { Err(Box::from(msg)) }
}

/// Verifies scope identity, case-insensitive GUC read/write, abort token, and SQL execution on [`PluginHost`].
pub fn check_plugin_host<H>(
  host: &mut H,
  expected_tenant: TenantId,
  expected_db: DatabaseId,
) -> Result<(), Box<str>>
where
  H: PluginHost + ?Sized,
{
  check(
    host.tenant_id() == expected_tenant,
    "host tenant_id did not match expected tenant",
  )?;
  check(
    host.db_id() == expected_db,
    "host db_id did not match expected database",
  )?;
  let scope = host.scope();
  check(
    scope.tenant_id == expected_tenant && scope.db_id == expected_db,
    "host scope did not match tenant/db identity",
  )?;
  check(
    !host.abort_token().is_aborted(),
    "fresh host abort_token must not be aborted",
  )?;
  check(
    host.get_guc("conformance_ext.missing").is_none(),
    "missing GUC lookup must return None",
  )?;

  host.set_guc("Conformance_Ext.Flag", "enabled");
  check(
    host.get_guc("conformance_ext.flag").as_deref() == Some("enabled"),
    "get_guc must resolve GUC names case-insensitively",
  )?;

  host
    .exec_sql("SELECT 1", true, 1)
    .map_err(|err| Box::<str>::from(format!("exec_sql failed: {err}")))?;
  Ok(())
}

/// Verifies manifest, function, set-returning, and GUC lookups on [`PluginCatalogView`].
pub fn check_plugin_catalog_view<C>(
  view: &C,
  ext_name: &str,
  scalar_name: &str,
  scalar_arg_ty_li: &[SqlType],
  guc_name: &str,
) -> Result<(), Box<str>>
where
  C: PluginCatalogView,
{
  check(
    view.manifest(ext_name).is_some(),
    "catalog view must find registered manifest",
  )?;
  check(
    view.manifest(&ext_name.to_ascii_uppercase()).is_some(),
    "catalog manifest lookup must be ASCII case-insensitive",
  )?;
  check(
    view.manifest("__nonexistent_conformance_ext__").is_none(),
    "catalog view must return None for unknown manifest",
  )?;
  check(
    view
      .resolve_func(scalar_name, scalar_arg_ty_li.len())
      .is_some(),
    "catalog view must resolve registered scalar function by arity",
  )?;
  check(
    !view.func_returns_set(scalar_name, scalar_arg_ty_li.len()),
    "scalar function must not report returns_set",
  )?;
  check(
    view
      .resolve_func_typed(scalar_name, scalar_arg_ty_li)
      .is_some(),
    "catalog view must resolve registered scalar function by types",
  )?;
  check(
    view.get_guc(guc_name).is_some(),
    "catalog view must return default value for registered GUC",
  )?;
  check(
    view
      .with_manifest(ext_name, |m| m.name.eq_ignore_ascii_case(ext_name))
      .is_some_and(|ok| ok),
    "with_manifest must borrow matching manifest",
  )?;
  check(
    view
      .with_func(scalar_name, scalar_arg_ty_li.len(), |f| !f.returns_set)
      .is_some_and(|ok| ok),
    "with_func must borrow matching scalar function",
  )?;
  check(
    view
      .with_func_typed(scalar_name, scalar_arg_ty_li, |f| !f.returns_set)
      .is_some_and(|ok| ok),
    "with_func_typed must borrow matching typed function",
  )?;
  check(
    view.with_guc(guc_name, |v| !v.is_empty()).is_some(),
    "with_guc must borrow registered GUC value",
  )?;
  Ok(())
}

/// Verifies catalog lookup, active scope, and reversible GUC mutation on [`PluginRegistryView`].
pub fn check_plugin_registry_view<R>(
  view: &mut R,
  ext_name: &str,
  scalar_name: &str,
  scalar_arg_ty_li: &[SqlType],
  guc_name: &str,
  expected_scope: PluginScope,
) -> Result<(), Box<str>>
where
  R: PluginRegistryView,
{
  check_plugin_catalog_view(view, ext_name, scalar_name, scalar_arg_ty_li, guc_name)?;
  check(
    view.active_scope() == expected_scope,
    "registry active_scope did not match expected scope",
  )?;

  let prev = view.get_guc(guc_name);
  view.set_guc(guc_name, "conformance_val");
  check(
    view.get_guc(guc_name).as_deref() == Some("conformance_val"),
    "registry get_guc did not observe updated value",
  )?;
  if let Some(orig) = prev {
    view.set_guc(guc_name, orig.as_ref());
  }
  Ok(())
}

/// Verifies manifest metadata, install/drop hooks, scalar/set calls, and missing lookup on [`PgPlugin`].
pub fn check_pg_plugin<P, H>(
  plugin: &mut P,
  host: &mut H,
  scalar_name: &str,
  scalar_arg_li: &[Datum<'_>],
  expected_scalar: &OwnedDatum,
  set_call: Option<(&str, &[Datum<'_>])>,
) -> Result<(), Box<str>>
where
  P: PgPlugin + ?Sized,
  H: PluginHost + ?Sized,
{
  check(
    !plugin.manifest().name.is_empty(),
    "plugin manifest name must be non-empty",
  )?;
  plugin
    .on_install(host)
    .map_err(|err| Box::<str>::from(format!("on_install failed: {err}")))?;

  let scalar_out = plugin
    .invoke_scalar(scalar_name, scalar_arg_li, host)
    .map_err(|err| Box::<str>::from(format!("invoke_scalar failed: {err}")))?;
  check(
    scalar_out == *expected_scalar,
    "invoke_scalar output did not match expected datum",
  )?;

  let missing = plugin.invoke_scalar("__missing_conformance_fn__", &[], host);
  check(
    matches!(missing, Err(PluginErr::NotFound(_))),
    "missing scalar function must return PluginErr::NotFound",
  )?;

  if let Some((set_name, set_arg_li)) = set_call {
    let mut set_buf = PluginSetBuf::new();
    plugin
      .invoke_set(set_name, set_arg_li, host, &mut set_buf)
      .map_err(|err| Box::<str>::from(format!("invoke_set failed: {err}")))?;
  }

  plugin
    .on_drop(host)
    .map_err(|err| Box::<str>::from(format!("on_drop failed: {err}")))?;
  Ok(())
}
