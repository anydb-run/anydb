//! Extension installation, recording, reconciliation and drop.

use anydb_base::{
  SQLSTATE_DATA_EXCEPTION, SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_UNDEFINED_OBJECT, SqlDiag,
};

use super::{
  FuncSig, InstallExtOpt, InstalledExtension, PluginRegistry, PluginTarget, merge_index_am_into,
  normalize_type_key, register_func_into, register_guc_into, register_op_into, register_type_into,
};
use crate::{
  def::{PluginIndexAmDef, PluginOpDef, normalize_ext_name},
  host::{PluginHost, Result, plugin_err},
  scope::{BuiltinEntry, DbPluginState, InstalledSnapshot, PluginDelta, PluginScope, PluginUndoOp},
};

/// SQLSTATE `dependent_objects_still_exist` (`DROP EXTENSION` without `CASCADE`).
const SQLSTATE_DEPENDENT_OBJECTS_EXIST: &str = "2BP01";

/// Mutable state threaded through a recursive built-in install.
struct InstallCtx<'h, 'd> {
  target: PluginTarget,
  host: Option<&'h mut dyn PluginHost>,
  in_progress: Vec<String>,
  delta: Option<&'d mut PluginDelta>,
}

/// Contributions registered into the runtime maps by one extension install.
#[derive(Default)]
struct Contribution {
  func_sig_li: Vec<FuncSig>,
  func_name_li: Vec<String>,
  op_def_li: Vec<PluginOpDef>,
  type_name_li: Vec<String>,
  guc_name_li: Vec<String>,
  index_am_li: Vec<PluginIndexAmDef>,
}

impl PluginRegistry {
  /// Installs a compiled-in Rust plugin into the active database.
  pub fn install_builtin(
    &mut self,
    name: &str,
    schema: Option<&str>,
    version: Option<&str>,
    if_not_exists: bool,
    cascade: bool,
  ) -> Result<bool> {
    let opt = InstallExtOpt {
      schema,
      version,
      if_not_exists,
      cascade,
    };
    self.install_builtin_in(self.active_scope(), name, opt, None)
  }

  /// Installs a compiled-in Rust plugin into `scope`, executing its
  /// [`crate::set::PluginSpec::install_hook`] hook when `host` is active.
  pub fn install_builtin_in(
    &mut self,
    scope: PluginScope,
    name: &str,
    opt: InstallExtOpt<'_>,
    host: Option<&mut dyn PluginHost>,
  ) -> Result<bool> {
    let mut scratch = PluginDelta::new(scope);
    let mut ctx = InstallCtx {
      target: PluginTarget::Scope(scope),
      host,
      in_progress: Vec::new(),
      delta: Some(&mut scratch),
    };
    let outcome = self.install_builtin_inner(name, opt, &mut ctx);
    if outcome.is_err() {
      let undo_li = scratch.take_all();
      self.apply_undo_target(PluginTarget::Scope(scope), undo_li);
    }
    outcome
  }

  /// Installs a compiled-in Rust plugin into the core-wide preinstalled view.
  ///
  /// Used by [`crate::PluginSet::populate`] for providers enabled with
  /// `with_auto_plugin`; prerequisites are installed under `CASCADE` and a
  /// failure rolls every contribution back.
  pub fn install_preinstalled(&mut self, name: &str) -> Result<bool> {
    let mut scratch = PluginDelta::new(PluginScope::default());
    let mut ctx = InstallCtx {
      target: PluginTarget::Preinstalled,
      host: None,
      in_progress: Vec::new(),
      delta: Some(&mut scratch),
    };
    let opt = InstallExtOpt {
      schema: None,
      version: None,
      if_not_exists: true,
      cascade: true,
    };
    let outcome = self.install_builtin_inner(name, opt, &mut ctx);
    if outcome.is_err() {
      let undo_li = scratch.take_all();
      self.apply_undo_target(PluginTarget::Preinstalled, undo_li);
    }
    outcome
  }

  /// Installs a compiled-in Rust plugin, executing its [`crate::set::PluginSpec::install_hook`] hook when `host` is active.
  pub fn install_builtin_with_host(
    &mut self,
    name: &str,
    opt: InstallExtOpt<'_>,
    host: Option<&mut dyn PluginHost>,
  ) -> Result<bool> {
    self.install_builtin_in(self.active_scope(), name, opt, host)
  }

  fn install_builtin_inner(
    &mut self,
    name: &str,
    opt: InstallExtOpt<'_>,
    ctx: &mut InstallCtx<'_, '_>,
  ) -> Result<bool> {
    let target = ctx.target;
    let key = normalize_ext_name(name);
    if self
      .target_state(target)
      .is_some_and(|state| state.installed_map.contains_key(&key))
    {
      if opt.if_not_exists {
        return Ok(false);
      }
      return Err(plugin_err(
        SQLSTATE_DUPLICATE_OBJECT,
        format!("extension \"{key}\" already exists"),
      ));
    }
    if ctx.in_progress.iter().any(|item| item == &key) {
      return Err(plugin_err(
        SQLSTATE_DATA_EXCEPTION,
        format!("extension dependency cycle detected at \"{key}\""),
      ));
    }
    ctx.in_progress.push(key.clone());
    let outcome = self.install_builtin_checked(&key, opt, ctx);
    ctx.in_progress.pop();
    outcome
  }

  fn install_builtin_checked(
    &mut self,
    key: &str,
    opt: InstallExtOpt<'_>,
    ctx: &mut InstallCtx<'_, '_>,
  ) -> Result<bool> {
    let target = ctx.target;
    let entry = self.builtin.get(key).cloned().ok_or_else(|| {
      plugin_err(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("extension \"{key}\" is not available"),
      )
    })?;
    let manifest = entry.manifest.clone();
    if let Some(requested_ver) = opt.version
      && requested_ver != manifest.default_version
    {
      return Err(plugin_err(
        SQLSTATE_DATA_EXCEPTION,
        format!("extension \"{key}\" has no installation script for version \"{requested_ver}\""),
      ));
    }
    for req in &manifest.require_li {
      let req_key = normalize_ext_name(req);
      // A scope install also sees the core-wide preinstalled view, so a
      // preinstalled prerequisite is already satisfied and must not be
      // installed a second time under CASCADE.
      let present = match target {
        PluginTarget::Preinstalled => self.preinstalled.installed_map.contains_key(&req_key),
        PluginTarget::Scope(scope) => self.is_installed_in(scope, &req_key),
      };
      if !present {
        if opt.cascade {
          self.install_builtin_inner(
            &req_key,
            InstallExtOpt {
              schema: opt.schema,
              version: None,
              if_not_exists: true,
              cascade: true,
            },
            ctx,
          )?;
        } else {
          return Err(Box::new(
            SqlDiag::new(
              SQLSTATE_UNDEFINED_OBJECT,
              format!("required extension \"{req_key}\" is not installed"),
            )
            .with_hint("Use CASCADE to install required extensions."),
          ));
        }
      }
    }

    let target_schema = opt
      .schema
      .map(str::to_owned)
      .or(manifest.schema.clone())
      .unwrap_or_else(|| String::from("public"));
    // Allocate before mutating the scope so an exhausted OID space leaves no
    // contributed functions, operators, types, GUCs or index AMs behind.
    let oid = self.alloc_oid()?;
    let contribution = register_contribution_into(self.target_state_mut(target), &entry);
    if let Some(sql_host) = ctx.host.as_deref_mut()
      && let Some(hook) = entry.install_hook
      && let Err(err) = hook(sql_host)
    {
      undo_contribution_in(self.target_state_mut(target), &contribution);
      return Err(err);
    }
    let Contribution {
      func_sig_li,
      func_name_li,
      op_def_li,
      type_name_li,
      guc_name_li,
      index_am_li,
    } = contribution;
    self.target_state_mut(target).insert(InstalledExtension {
      oid,
      name: key.to_owned(),
      schema: target_schema,
      version: opt
        .version
        .map(str::to_owned)
        .unwrap_or(manifest.default_version),
      relocatable: manifest.relocatable,
      comment: manifest.comment,
      from_native_abi: false,
      func_name_li,
      func_sig_li,
      type_name_li,
      op_def_li,
      guc_name_li,
      index_am_li,
      require_li: manifest.require_li,
    });
    if let Some(delta) = ctx.delta.as_mut() {
      delta.push(PluginUndoOp::RemoveInstalled(key.to_owned()));
    }
    Ok(true)
  }

  /// Records an installed extension (including extensions loaded via `plugin/pg_abi`).
  ///
  /// Returns the assigned OID, or a `program_limit_exceeded` error when the OID
  /// space is exhausted rather than silently wrapping.
  pub fn record_installed(&mut self, ext: InstalledExtension) -> Result<u32> {
    self.record_installed_in(self.active_scope(), ext)
  }

  /// Records an installed extension inside `scope`.
  pub fn record_installed_in(
    &mut self,
    scope: PluginScope,
    mut ext: InstalledExtension,
  ) -> Result<u32> {
    if ext.oid == 0 {
      ext.oid = self.alloc_oid()?;
    } else if ext.oid >= self.next_oid {
      self.next_oid = ext.oid.saturating_add(1);
    }
    let key = normalize_ext_name(&ext.name);
    ext.name = key;
    let oid = ext.oid;
    self.state_in_mut(scope).insert(ext);
    Ok(oid)
  }

  /// Atomically replaces the active database view from a TiKV catalog snapshot.
  pub fn reconcile(&mut self, installed_li: Vec<InstalledExtension>) -> Result<()> {
    let scope = self.active_scope();
    let mut state = DbPluginState::new(scope);
    for ext in installed_li {
      let key = normalize_ext_name(&ext.name);
      if !ext.from_native_abi
        && let Some(entry) = self.builtin.get(&key).cloned()
      {
        register_contribution_into(&mut state, &entry);
      }
      state.insert(ext);
    }
    self.db_map.insert(scope, state);
    Ok(())
  }

  /// Removes an installed extension and any functions/operators/types/GUCs/opclasses it owns.
  pub fn drop_extension(&mut self, name: &str, if_exists: bool) -> Result<bool> {
    self.drop_extension_cascade_in(self.active_scope(), name, if_exists, None, false)
  }

  /// Removes an installed extension inside `scope` without cascading.
  pub fn drop_extension_in(
    &mut self,
    scope: PluginScope,
    name: &str,
    if_exists: bool,
  ) -> Result<bool> {
    self.drop_extension_cascade_in(scope, name, if_exists, None, false)
  }

  /// Removes an installed extension, running [`crate::set::PluginSpec::drop_hook`] when `host` is supplied.
  pub fn drop_extension_with_host(
    &mut self,
    name: &str,
    if_exists: bool,
    host: Option<&mut dyn PluginHost>,
  ) -> Result<bool> {
    self.drop_extension_cascade_in(self.active_scope(), name, if_exists, host, false)
  }

  /// Removes an installed extension, optionally cascading through dependent extensions.
  pub fn drop_extension_cascade(
    &mut self,
    name: &str,
    if_exists: bool,
    host: Option<&mut dyn PluginHost>,
    cascade: bool,
  ) -> Result<bool> {
    self.drop_extension_cascade_in(self.active_scope(), name, if_exists, host, cascade)
  }

  /// Removes an installed extension inside `scope`, optionally cascading.
  pub fn drop_extension_cascade_in(
    &mut self,
    scope: PluginScope,
    name: &str,
    if_exists: bool,
    host: Option<&mut dyn PluginHost>,
    cascade: bool,
  ) -> Result<bool> {
    let key = normalize_ext_name(name);
    if !self
      .state_in(scope)
      .is_some_and(|state| state.installed_map.contains_key(&key))
    {
      if if_exists {
        return Ok(false);
      }
      return Err(plugin_err(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("extension \"{key}\" does not exist"),
      ));
    }
    let mut order_li = Vec::new();
    self.drop_order_in(scope, &key, &mut order_li);
    if !cascade
      && order_li.len() > 1
      && let Some(dependent) = order_li.first()
    {
      let dependent = dependent.clone();
      return Err(Box::new(
        SqlDiag::new(
          SQLSTATE_DEPENDENT_OBJECTS_EXIST,
          format!(
            "cannot drop extension \"{key}\" because extension \"{dependent}\" depends on it"
          ),
        )
        .with_hint("Use CASCADE to drop the dependent extension as well."),
      ));
    }
    let mut host = host;
    for drop_key in order_li {
      self.drop_one_in(scope, &drop_key, &mut host)?;
    }
    Ok(true)
  }

  /// Extensions that must be dropped before `key`, deepest dependents first.
  fn drop_order_in(&self, scope: PluginScope, key: &str, out: &mut Vec<String>) {
    let Some(state) = self.state_in(scope) else {
      return;
    };
    let dependent_li: Vec<String> = state
      .installed_map
      .values()
      .filter(|ext| {
        ext.name != key
          && ext
            .require_li
            .iter()
            .any(|req| normalize_ext_name(req) == key)
      })
      .map(|ext| ext.name.clone())
      .collect();
    for dependent in dependent_li {
      self.drop_order_in(scope, &dependent, out);
    }
    if !out.iter().any(|item| item == key) {
      out.push(key.to_owned());
    }
  }

  /// Removes one extension from `scope`, running its lifecycle hook when present.
  fn drop_one_in(
    &mut self,
    scope: PluginScope,
    key: &str,
    host: &mut Option<&mut dyn PluginHost>,
  ) -> Result<Option<InstalledSnapshot>> {
    let Some(ext) = self
      .state_in(scope)
      .and_then(|state| state.get(key))
      .cloned()
    else {
      return Ok(None);
    };
    let snapshot = self.state_in(scope).map_or_else(
      || DbPluginState::new(scope).snapshot_of(&ext),
      |state| state.snapshot_of(&ext),
    );
    if let Some(hook) = self.builtin.get(key).and_then(|entry| entry.drop_hook)
      && let Some(sql_host) = host.as_mut()
    {
      hook(&mut **sql_host)?;
    }
    if let Some(removed) = self.state_in_mut(scope).remove(key) {
      self.state_in_mut(scope).remove_owned(&removed);
    }
    Ok(Some(snapshot))
  }

  /// Moves a relocatable installed extension of the active database to `new_schema`.
  pub fn rename_extension_schema(&mut self, name: &str, new_schema: &str) -> Result<()> {
    self.rename_extension_schema_in(self.active_scope(), name, new_schema)
  }

  /// Moves a relocatable installed extension inside `scope` to `new_schema`.
  pub fn rename_extension_schema_in(
    &mut self,
    scope: PluginScope,
    name: &str,
    new_schema: &str,
  ) -> Result<()> {
    let key = normalize_ext_name(name);
    let ext = self
      .db_map
      .get_mut(&scope)
      .and_then(|state| state.installed_map.get_mut(&key))
      .ok_or_else(|| {
        plugin_err(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("extension \"{key}\" does not exist"),
        )
      })?;
    if !ext.relocatable {
      return Err(plugin_err(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("extension \"{key}\" does not support SET SCHEMA"),
      ));
    }
    ext.schema = new_schema.to_owned();
    Ok(())
  }

  /// Updates an installed extension's recorded version string.
  pub fn update_extension_version(&mut self, name: &str, new_version: &str) -> Result<()> {
    self.update_extension_version_in(self.active_scope(), name, new_version)
  }

  /// Updates an installed extension's version inside `scope`.
  pub fn update_extension_version_in(
    &mut self,
    scope: PluginScope,
    name: &str,
    new_version: &str,
  ) -> Result<()> {
    let key = normalize_ext_name(name);
    let ext = self
      .db_map
      .get_mut(&scope)
      .and_then(|state| state.installed_map.get_mut(&key))
      .ok_or_else(|| {
        plugin_err(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("extension \"{key}\" does not exist"),
        )
      })?;
    ext.version = new_version.to_owned();
    Ok(())
  }

  /// Installs a built-in plugin into `delta.scope()` and records every undo op.
  ///
  /// Prerequisites installed by `CASCADE` are recorded as they succeed. If any
  /// later step fails the operations queued by this call are rolled back, so a
  /// failed cascade install leaves no extension behind.
  pub fn install_builtin_recorded(
    &mut self,
    name: &str,
    opt: InstallExtOpt<'_>,
    host: Option<&mut dyn PluginHost>,
    delta: &mut PluginDelta,
  ) -> Result<bool> {
    let scope = delta.scope();
    let mark = delta.savepoint();
    let mut ctx = InstallCtx {
      target: PluginTarget::Scope(scope),
      host,
      in_progress: Vec::new(),
      delta: Some(delta),
    };
    let outcome = self.install_builtin_inner(name, opt, &mut ctx);
    if outcome.is_err() {
      let undo_li = delta.rollback_to(mark);
      self.apply_undo_li_in(scope, undo_li);
    }
    outcome
  }

  /// Drops extensions inside `delta.scope()` and records their full snapshots.
  ///
  /// With `cascade` every dependent extension is dropped as well, and rolling
  /// the delta back restores both built-in and native ABI objects.
  pub fn drop_extension_recorded(
    &mut self,
    name: &str,
    if_exists: bool,
    cascade: bool,
    host: Option<&mut dyn PluginHost>,
    delta: &mut PluginDelta,
  ) -> Result<bool> {
    let scope = delta.scope();
    let key = normalize_ext_name(name);
    if !self
      .state_in(scope)
      .is_some_and(|state| state.installed_map.contains_key(&key))
    {
      if if_exists {
        return Ok(false);
      }
      return Err(plugin_err(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("extension \"{key}\" does not exist"),
      ));
    }
    let mut order_li = Vec::new();
    self.drop_order_in(scope, &key, &mut order_li);
    if !cascade
      && order_li.len() > 1
      && let Some(dependent) = order_li.first()
    {
      let dependent = dependent.clone();
      return Err(Box::new(
        SqlDiag::new(
          SQLSTATE_DEPENDENT_OBJECTS_EXIST,
          format!(
            "cannot drop extension \"{key}\" because extension \"{dependent}\" depends on it"
          ),
        )
        .with_hint("Use CASCADE to drop the dependent extension as well."),
      ));
    }
    let mark = delta.savepoint();
    let mut host = host;
    for drop_key in order_li {
      match self.drop_one_in(scope, &drop_key, &mut host) {
        Ok(Some(snapshot)) => delta.push(PluginUndoOp::RestoreInstalled(Box::new(snapshot))),
        Ok(None) => {}
        Err(err) => {
          let undo_li = delta.rollback_to(mark);
          self.apply_undo_li_in(scope, undo_li);
          return Err(err);
        }
      }
    }
    Ok(true)
  }
}

/// Registers every object contributed by `plugin`, recording exact ownership.
fn register_contribution_into(state: &mut DbPluginState, entry: &BuiltinEntry) -> Contribution {
  let mut contribution = Contribution::default();
  for func in &entry.func_li {
    let sig = FuncSig {
      name: func.name.to_string(),
      arg_ty_li: func.arg_ty_li.to_vec(),
      variadic: func.variadic,
    };
    if !contribution
      .func_name_li
      .iter()
      .any(|name| name == func.name.as_ref())
    {
      contribution.func_name_li.push(func.name.to_string());
    }
    register_func_into(state, func.clone());
    contribution.func_sig_li.push(sig);
  }
  for op in &entry.op_li {
    register_op_into(state, op.clone());
    contribution.op_def_li.push(op.clone());
  }
  for ty in &entry.type_li {
    contribution.type_name_li.push(ty.name.to_string());
    register_type_into(state, ty.clone());
  }
  for guc in &entry.guc_li {
    contribution.guc_name_li.push(guc.name.to_string());
    register_guc_into(state, guc.clone());
  }
  for am in &entry.index_am_li {
    merge_index_am_into(state, am);
    contribution.index_am_li.push(am.clone());
  }
  contribution
}

fn undo_contribution_in(state: &mut DbPluginState, contribution: &Contribution) {
  for sig in &contribution.func_sig_li {
    state.remove_func_sig(&sig.name, &sig.arg_ty_li, sig.variadic);
  }
  for op in &contribution.op_def_li {
    state.remove_op(op);
  }
  for name in &contribution.type_name_li {
    state.type_map.remove(&normalize_type_key(name));
  }
  for name in &contribution.guc_name_li {
    let key = normalize_type_key(name);
    state.guc_map.remove(&key);
    state.guc_def_map.remove(&key);
  }
  for am in &contribution.index_am_li {
    state.remove_index_am(am);
  }
}
