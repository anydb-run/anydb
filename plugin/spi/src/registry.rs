//! Per-core extension registry.
//!
//! The registry splits cleanly into three layers:
//! 1. an immutable built-in catalog (manifests captured once at boot);
//! 2. per-database runtime views keyed by [`PluginScope`];
//! 3. the per-view registries (functions/operators/types/GUCs/index AMs)
//!    derived from the installed views inside each [`DbPluginState`].
//!
//! Runtime session GUC overrides do not live here; callers pass them through
//! [`crate::PluginHost`] so concurrent sessions never share mutable GUC state.

use core::fmt;
use std::rc::Rc;

use anydb_base::{
  SQLSTATE_DATA_EXCEPTION, SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_UNDEFINED_OBJECT, SqlDiag, SqlType,
};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  def::{
    PluginGucDef, PluginIndexAmDef, PluginManifest, PluginOpDef, PluginTypeDef, ascii_lower,
    normalize_ext_name,
  },
  func::{PluginFuncDef, func_key},
  host::{PluginHost, Result, plugin_err},
  scope::{
    BuiltinCatalog, DbPluginState, InstalledSnapshot, PluginDelta, PluginScope, PluginUndoOp,
  },
  set::PgPlugin,
};

/// SQLSTATE `dependent_objects_still_exist` (`DROP EXTENSION` without `CASCADE`).
const SQLSTATE_DEPENDENT_OBJECTS_EXIST: &str = "2BP01";

/// View shared by every scope for auto-installed providers.
fn global_scope() -> PluginScope {
  PluginScope::default()
}

/// Exact function signature owned by an installed extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuncSig {
  /// Lower-case SQL function name.
  pub name: String,
  /// Positional input parameter types.
  pub arg_ty_li: Vec<SqlType>,
  /// Whether the function accepts trailing extra arguments.
  pub variadic: bool,
}

/// Mutable state threaded through a recursive built-in install.
struct InstallCtx<'h, 'd> {
  scope: PluginScope,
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

/// Persistent + runtime record of an installed extension (`pg_extension`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstalledExtension {
  /// Catalog OID matching PostgreSQL `pg_extension.oid`.
  pub oid: u32,
  /// Canonical extension name.
  pub name: String,
  /// Installed target schema name.
  pub schema: String,
  /// Installed version string.
  pub version: String,
  /// Whether schema relocation is permitted.
  pub relocatable: bool,
  /// Extension description.
  pub comment: String,
  /// `true` when loaded via `.control`/`.so` native ABI; `false` for built-in Rust plugins.
  pub from_native_abi: bool,
  /// Lower-case function names registered by this extension.
  pub func_name_li: Vec<String>,
  /// Exact function signatures owned by this extension (for precise drop).
  pub func_sig_li: Vec<FuncSig>,
  /// Lower-case type names registered by this extension.
  pub type_name_li: Vec<String>,
  /// Operators owned by this extension.
  pub op_def_li: Vec<PluginOpDef>,
  /// GUC names registered by this extension.
  pub guc_name_li: Vec<String>,
  /// Index access methods and the opclasses contributed by this extension.
  pub index_am_li: Vec<PluginIndexAmDef>,
  /// Required prerequisite extension names recorded at install time.
  pub require_li: Vec<String>,
}

/// Summary row for `pg_available_extensions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvailableExtension {
  /// Extension name.
  pub name: String,
  /// Default version from built-in manifest or `.control` file.
  pub default_version: String,
  /// Currently installed version in the database, if installed.
  pub installed_version: Option<String>,
  /// Description string.
  pub comment: String,
}

/// Options passed to [`PluginRegistry::install_builtin_with_host`].
#[derive(Debug, Clone, Copy, Default)]
pub struct InstallExtOpt<'a> {
  /// Optional target schema override.
  pub schema: Option<&'a str>,
  /// Optional version override.
  pub version: Option<&'a str>,
  /// Ignore when already installed.
  pub if_not_exists: bool,
  /// Recursively install missing prerequisites.
  pub cascade: bool,
}

/// Single-core extension & custom C-function registry shared across SQL bind and execution.
pub struct PluginRegistry {
  next_oid: u32,
  builtin: BuiltinCatalog,
  /// Database view selected by scope-less lookups.
  active_scope: PluginScope,
  /// Per-`(tenant, database)` runtime object views.
  db_map: HashMap<PluginScope, DbPluginState>,
}

impl Default for PluginRegistry {
  fn default() -> Self {
    Self::new()
  }
}

impl fmt::Debug for PluginRegistry {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let state = self.state();
    f.debug_struct("PluginRegistry")
      .field("builtin_cnt", &self.builtin.len())
      .field("scope_cnt", &self.db_map.len())
      .field("installed_cnt", &state.map_or(0, DbPluginState::len))
      .field("func_cnt", &state.map_or(0, |state| state.func_map.len()))
      .finish_non_exhaustive()
  }
}

impl PluginRegistry {
  /// First synthetic `pg_extension.oid` assigned to installed extensions.
  const FIRST_EXT_OID: u32 = 16_384;

  /// Creates an empty registry bound to the global scope.
  pub fn new() -> Self {
    Self {
      next_oid: Self::FIRST_EXT_OID,
      builtin: BuiltinCatalog::new(),
      active_scope: global_scope(),
      db_map: HashMap::new(),
    }
  }

  /// Scope-less lookups operate on this database view.
  #[inline]
  pub const fn active_scope(&self) -> PluginScope {
    self.active_scope
  }

  /// Selects the database view used by scope-less lookups.
  #[inline]
  pub fn set_scope(&mut self, scope: PluginScope) {
    self.active_scope = scope;
  }

  /// Current next candidate extension OID (catalog-assigned OIDs should be seeded here).
  #[must_use]
  pub const fn next_oid(&self) -> u32 {
    self.next_oid
  }

  /// Seeds the next extension OID from a TiKV catalog snapshot.
  pub fn set_next_oid(&mut self, next_oid: u32) {
    self.next_oid = next_oid.max(Self::FIRST_EXT_OID);
  }

  /// Allocates a fresh monotonic extension OID, erroring instead of saturating on overflow.
  fn alloc_oid(&mut self) -> Result<u32> {
    let oid = self.next_oid.max(Self::FIRST_EXT_OID);
    let next = oid.checked_add(1).ok_or_else(|| {
      plugin_err(
        SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
        "extension OID space exhausted",
      )
    })?;
    self.next_oid = next;
    Ok(oid)
  }

  fn state(&self) -> Option<&DbPluginState> {
    self.db_map.get(&self.active_scope)
  }

  fn state_mut(&mut self) -> &mut DbPluginState {
    let scope = self.active_scope;
    self
      .db_map
      .entry(scope)
      .or_insert_with(|| DbPluginState::new(scope))
  }

  fn state_in(&self, scope: PluginScope) -> Option<&DbPluginState> {
    self.db_map.get(&scope)
  }

  fn state_in_mut(&mut self, scope: PluginScope) -> &mut DbPluginState {
    self
      .db_map
      .entry(scope)
      .or_insert_with(|| DbPluginState::new(scope))
  }

  /// Looks up one map in `scope`, falling back to the global auto-install view.
  fn func_cand_li<'a>(&'a self, scope: PluginScope, key: &str) -> Option<&'a Vec<PluginFuncDef>> {
    self
      .state_in(scope)
      .and_then(|state| state.func_map.get(key))
      .or_else(|| {
        self
          .state_in(global_scope())
          .and_then(|state| state.func_map.get(key))
      })
  }

  /// Registers an available built-in Rust [`PgPlugin`] provider, capturing its manifest once.
  pub fn register_builtin(&mut self, plugin: Rc<dyn PgPlugin>) {
    let manifest = plugin.manifest();
    let name = normalize_ext_name(&manifest.name);
    self.register_builtin_with_manifest(name, plugin, manifest);
  }

  /// Registers an available built-in provider with an already captured manifest.
  pub fn register_builtin_with_manifest(
    &mut self,
    name: impl Into<String>,
    plugin: Rc<dyn PgPlugin>,
    manifest: PluginManifest,
  ) {
    let key = normalize_ext_name(&name.into());
    self.builtin.register(key, plugin, manifest);
  }

  /// Borrows the immutable compiled-in catalog shared by every database.
  #[inline]
  pub const fn builtin_catalog(&self) -> &BuiltinCatalog {
    &self.builtin
  }

  /// Returns whether a built-in Rust plugin with `name` is compiled in and available.
  pub fn has_builtin(&self, name: &str) -> bool {
    let key = normalize_ext_name(name);
    self.builtin.contains(&key)
  }

  /// Looks up a built-in manifest without installing it.
  pub fn builtin_manifest(&self, name: &str) -> Option<PluginManifest> {
    let key = normalize_ext_name(name);
    self.builtin.get(&key).map(|entry| entry.manifest.clone())
  }

  /// Returns whether an extension is installed in the active database.
  pub fn is_installed(&self, name: &str) -> bool {
    self.is_installed_in(self.active_scope, name)
  }

  /// Returns whether an extension is installed in `scope`.
  ///
  /// The global auto-install view is consulted as a fallback so plugins loaded
  /// without `CREATE EXTENSION` stay visible to every database.
  pub fn is_installed_in(&self, scope: PluginScope, name: &str) -> bool {
    let key = normalize_ext_name(name);
    self
      .state_in(scope)
      .is_some_and(|state| state.installed_map.contains_key(&key))
      || (scope != global_scope()
        && self
          .state_in(global_scope())
          .is_some_and(|state| state.installed_map.contains_key(&key)))
  }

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
    self.install_builtin_in(self.active_scope, name, opt, None)
  }

  /// Installs a compiled-in Rust plugin into `scope`, executing its
  /// [`PgPlugin::on_install`] hook when `host` is active.
  pub fn install_builtin_in(
    &mut self,
    scope: PluginScope,
    name: &str,
    opt: InstallExtOpt<'_>,
    host: Option<&mut dyn PluginHost>,
  ) -> Result<bool> {
    let mut scratch = PluginDelta::new(scope);
    let mut ctx = InstallCtx {
      scope,
      host,
      in_progress: Vec::new(),
      delta: Some(&mut scratch),
    };
    let outcome = self.install_builtin_inner(name, opt, &mut ctx);
    if outcome.is_err() {
      let undo_li = scratch.take_all();
      self.apply_undo_li_in(scope, undo_li);
    }
    outcome
  }

  /// Installs a compiled-in Rust plugin, executing its [`PgPlugin::on_install`] hook when `host` is active.
  pub fn install_builtin_with_host(
    &mut self,
    name: &str,
    opt: InstallExtOpt<'_>,
    host: Option<&mut dyn PluginHost>,
  ) -> Result<bool> {
    self.install_builtin_in(self.active_scope, name, opt, host)
  }

  fn install_builtin_inner(
    &mut self,
    name: &str,
    opt: InstallExtOpt<'_>,
    ctx: &mut InstallCtx<'_, '_>,
  ) -> Result<bool> {
    let scope = ctx.scope;
    let key = normalize_ext_name(name);
    if self
      .state_in(scope)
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
    let scope = ctx.scope;
    let entry = self.builtin.get(key).cloned().ok_or_else(|| {
      plugin_err(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("extension \"{key}\" is not available"),
      )
    })?;
    let manifest = entry.manifest;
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
      let present = self
        .state_in(scope)
        .is_some_and(|state| state.installed_map.contains_key(&req_key));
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
    let contribution = register_contribution_into(self.state_in_mut(scope), &entry.plugin);
    if let Some(sql_host) = ctx.host.as_deref_mut()
      && let Err(err) = entry.plugin.on_install(sql_host)
    {
      undo_contribution_in(self.state_in_mut(scope), &contribution);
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
    let oid = self.alloc_oid()?;
    self.state_in_mut(scope).insert(InstalledExtension {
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
    self.record_installed_in(self.active_scope, ext)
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
    let scope = self.active_scope;
    let mut state = DbPluginState::new(scope);
    for ext in installed_li {
      let key = normalize_ext_name(&ext.name);
      if !ext.from_native_abi
        && let Some(entry) = self.builtin.get(&key).cloned()
      {
        register_contribution_into(&mut state, &entry.plugin);
      }
      state.insert(ext);
    }
    self.db_map.insert(scope, state);
    Ok(())
  }

  /// Removes an installed extension and any functions/operators/types/GUCs/opclasses it owns.
  pub fn drop_extension(&mut self, name: &str, if_exists: bool) -> Result<bool> {
    self.drop_extension_cascade_in(self.active_scope, name, if_exists, None, false)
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

  /// Removes an installed extension, running [`PgPlugin::on_drop`] when `host` is supplied.
  pub fn drop_extension_with_host(
    &mut self,
    name: &str,
    if_exists: bool,
    host: Option<&mut dyn PluginHost>,
  ) -> Result<bool> {
    self.drop_extension_cascade_in(self.active_scope, name, if_exists, host, false)
  }

  /// Removes an installed extension, optionally cascading through dependent extensions.
  pub fn drop_extension_cascade(
    &mut self,
    name: &str,
    if_exists: bool,
    host: Option<&mut dyn PluginHost>,
    cascade: bool,
  ) -> Result<bool> {
    self.drop_extension_cascade_in(self.active_scope, name, if_exists, host, cascade)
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
    if let Some(plugin) = self.builtin.get(key).map(|entry| entry.plugin.clone())
      && let Some(sql_host) = host.as_mut()
    {
      plugin.on_drop(&mut **sql_host)?;
    }
    if let Some(removed) = self.state_in_mut(scope).remove(key) {
      self.state_in_mut(scope).remove_owned(&removed);
    }
    Ok(Some(snapshot))
  }

  /// Moves a relocatable installed extension of the active database to `new_schema`.
  pub fn rename_extension_schema(&mut self, name: &str, new_schema: &str) -> Result<()> {
    self.rename_extension_schema_in(self.active_scope, name, new_schema)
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
    self.update_extension_version_in(self.active_scope, name, new_version)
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

  /// Looks up a registered custom index access method in the active database.
  pub fn index_am(&self, name: &str) -> Option<&PluginIndexAmDef> {
    self.index_am_in(self.active_scope, name)
  }

  /// Looks up a registered custom index access method in `scope`.
  pub fn index_am_in(&self, scope: PluginScope, name: &str) -> Option<&PluginIndexAmDef> {
    self
      .state_in(scope)
      .and_then(|state| state.index_am_map.get(ascii_lower(name).as_ref()))
      .or_else(|| {
        self
          .state_in(global_scope())
          .and_then(|state| state.index_am_map.get(ascii_lower(name).as_ref()))
      })
  }

  /// Returns whether a custom index access method is currently registered.
  pub fn has_index_am(&self, name: &str) -> bool {
    self.index_am(name).is_some()
  }

  /// Looks up the registered definition of a custom GUC.
  pub fn guc_def(&self, name: &str) -> Option<&PluginGucDef> {
    self.guc_def_in(self.active_scope, name)
  }

  /// Looks up a custom GUC definition inside `scope`.
  pub fn guc_def_in(&self, scope: PluginScope, name: &str) -> Option<&PluginGucDef> {
    let key = ascii_lower(name);
    self
      .state_in(scope)
      .and_then(|state| state.guc_def_map.get(key.as_ref()))
      .or_else(|| {
        self
          .state_in(global_scope())
          .and_then(|state| state.guc_def_map.get(key.as_ref()))
      })
  }

  /// Iterates every registered custom GUC definition visible in the active database.
  pub fn guc_def_iter(&self) -> impl Iterator<Item = &PluginGucDef> {
    let mut out: Vec<&PluginGucDef> = Vec::new();
    for scope in [self.active_scope, global_scope()] {
      if let Some(state) = self.state_in(scope) {
        for guc in state.guc_def_map.values() {
          if !out.iter().any(|existing| existing.name == guc.name) {
            out.push(guc);
          }
        }
      }
    }
    out.into_iter()
  }

  /// Looks up a single installed extension record by name.
  pub fn installed(&self, name: &str) -> Option<&InstalledExtension> {
    self.installed_in(self.active_scope, name)
  }

  /// Looks up a single installed extension record inside `scope`.
  pub fn installed_in(&self, scope: PluginScope, name: &str) -> Option<&InstalledExtension> {
    self
      .state_in(scope)
      .and_then(|state| state.get(name))
      .or_else(|| {
        self
          .state_in(global_scope())
          .and_then(|state| state.get(name))
      })
  }

  /// Resolves a plugin function matching `name` and `arg_cnt` in the active database.
  pub fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<&PluginFuncDef> {
    self.resolve_func_in(self.active_scope, name, arg_cnt)
  }

  /// Resolves a plugin function matching `name` and `arg_cnt` inside `scope`.
  pub fn resolve_func_in(
    &self,
    scope: PluginScope,
    name: &str,
    arg_cnt: usize,
  ) -> Option<&PluginFuncDef> {
    let key = func_key(name);
    let cand_li = self.func_cand_li(scope, key.as_ref())?;
    cand_li
      .iter()
      .find(|func| func.arg_ty_li.len() == arg_cnt)
      .or_else(|| {
        cand_li
          .iter()
          .find(|func| func.variadic && arg_cnt >= func.arg_ty_li.len())
      })
  }

  /// Resolves a plugin function by exact argument types in the active database.
  pub fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SqlType]) -> Option<&PluginFuncDef> {
    self.resolve_func_typed_in(self.active_scope, name, arg_ty_li)
  }

  /// Resolves a plugin function by exact argument types inside `scope`.
  pub fn resolve_func_typed_in(
    &self,
    scope: PluginScope,
    name: &str,
    arg_ty_li: &[SqlType],
  ) -> Option<&PluginFuncDef> {
    let key = func_key(name);
    let cand_li = self.func_cand_li(scope, key.as_ref())?;
    let mut best: Option<(u32, &PluginFuncDef)> = None;
    for func in cand_li {
      let Some(score) = func_match_score(arg_ty_li, func) else {
        continue;
      };
      if best.is_none_or(|(best_score, _)| score < best_score) {
        best = Some((score, func));
      }
    }
    best.map(|(_, func)| func)
  }

  /// Resolves a plugin operator by token and operand types in the active database.
  pub fn resolve_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<&PluginOpDef> {
    self.resolve_op_in(self.active_scope, symbol, left_ty, right_ty)
  }

  /// Resolves a plugin operator by token and operand types inside `scope`.
  pub fn resolve_op_in(
    &self,
    scope: PluginScope,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<&PluginOpDef> {
    let cand_li = self
      .state_in(scope)
      .and_then(|state| state.op_map.get(symbol))
      .or_else(|| {
        self
          .state_in(global_scope())
          .and_then(|state| state.op_map.get(symbol))
      })?;
    cand_li
      .iter()
      .find(|op| op.left_ty == left_ty && op.right_ty == right_ty)
      .or_else(|| {
        if left_ty == Some(SqlType::Unknown) || right_ty == SqlType::Unknown {
          let norm_left = left_ty.map(|ty| {
            if ty == SqlType::Unknown {
              SqlType::Text
            } else {
              ty
            }
          });
          let norm_right = if right_ty == SqlType::Unknown {
            SqlType::Text
          } else {
            right_ty
          };
          cand_li
            .iter()
            .find(|op| op.left_ty == norm_left && op.right_ty == norm_right)
        } else {
          None
        }
      })
      .or_else(|| {
        cand_li
          .iter()
          .find(|op| op.left_ty == left_ty && op.right_ty == SqlType::AnyElement)
      })
      .or_else(|| {
        cand_li
          .iter()
          .find(|op| op.left_ty == Some(SqlType::AnyElement) && op.right_ty == right_ty)
      })
      .or_else(|| {
        cand_li
          .iter()
          .find(|op| op.left_ty == Some(SqlType::AnyElement) && op.right_ty == SqlType::AnyElement)
      })
  }

  /// Resolves a custom type registered by an installed extension in the active database.
  pub fn resolve_type(&self, name: &str) -> Option<&PluginTypeDef> {
    self.resolve_type_in(self.active_scope, name)
  }

  /// Resolves a custom type registered inside `scope`.
  pub fn resolve_type_in(&self, scope: PluginScope, name: &str) -> Option<&PluginTypeDef> {
    self
      .state_in(scope)
      .and_then(|state| state.type_map.get(ascii_lower(name).as_ref()))
      .or_else(|| {
        self
          .state_in(global_scope())
          .and_then(|state| state.type_map.get(ascii_lower(name).as_ref()))
      })
  }

  /// Reads a registered extension GUC value in the active database.
  pub fn get_guc(&self, name: &str) -> Option<&str> {
    self.get_guc_in(self.active_scope, name)
  }

  /// Reads a registered extension GUC value inside `scope`.
  pub fn get_guc_in(&self, scope: PluginScope, name: &str) -> Option<&str> {
    self
      .state_in(scope)
      .and_then(|state| state.guc_map.get(ascii_lower(name).as_ref()))
      .or_else(|| {
        self
          .state_in(global_scope())
          .and_then(|state| state.guc_map.get(ascii_lower(name).as_ref()))
      })
      .map(String::as_str)
  }

  /// Updates an extension GUC value in the active database.
  pub fn set_guc(&mut self, name: &str, value: impl Into<String>) {
    self.set_guc_in(self.active_scope, name, value);
  }

  /// Updates an extension GUC value inside `scope`.
  pub fn set_guc_in(&mut self, scope: PluginScope, name: &str, value: impl Into<String>) {
    self
      .state_in_mut(scope)
      .guc_map
      .insert(ascii_lower(name).into_owned(), value.into());
  }

  /// Direct mutable access to the active GUC map for building [`crate::LocalPluginCallCtx`].
  pub fn guc_map_mut(&mut self) -> &mut HashMap<String, String> {
    &mut self.state_mut().guc_map
  }

  /// Borrows every installed extension record visible in the active database.
  pub fn installed_iter(&self) -> impl Iterator<Item = &InstalledExtension> {
    let mut out: Vec<&InstalledExtension> = Vec::new();
    for scope in [self.active_scope, global_scope()] {
      if let Some(state) = self.state_in(scope) {
        for ext in state.installed_map.values() {
          if !out.iter().any(|existing| existing.name == ext.name) {
            out.push(ext);
          }
        }
      }
    }
    out.into_iter()
  }

  /// Borrows every registered function overload visible in the active database.
  pub fn func_iter(&self) -> impl Iterator<Item = &PluginFuncDef> {
    let mut out: Vec<&PluginFuncDef> = Vec::new();
    for scope in [self.active_scope, global_scope()] {
      if let Some(state) = self.state_in(scope) {
        for cand_li in state.func_map.values() {
          for func in cand_li {
            if !out.iter().any(|existing| same_overload(existing, func)) {
              out.push(func);
            }
          }
        }
      }
    }
    out.into_iter()
  }

  /// Lists every installed extension sorted by OID (`pg_extension`).
  pub fn installed_li(&self) -> Vec<InstalledExtension> {
    self.installed_li_in(self.active_scope)
  }

  /// Lists every installed extension visible inside `scope`, sorted by OID.
  pub fn installed_li_in(&self, scope: PluginScope) -> Vec<InstalledExtension> {
    let mut seen: HashSet<String> = HashSet::new();
    let mut out = Vec::new();
    for view in [scope, global_scope()] {
      if let Some(state) = self.state_in(view) {
        for ext in state.installed_map.values() {
          if seen.insert(ext.name.clone()) {
            out.push(ext.clone());
          }
        }
      }
    }
    out.sort_by_key(|ext| ext.oid);
    out
  }

  /// Lists every built-in and installed extension sorted by name (`pg_available_extensions`).
  pub fn available_li(&self) -> Vec<AvailableExtension> {
    self.available_li_in(self.active_scope)
  }

  /// Lists every built-in and installed extension visible inside `scope`.
  pub fn available_li_in(&self, scope: PluginScope) -> Vec<AvailableExtension> {
    let mut out = Vec::with_capacity(self.builtin.len());
    for (name, entry) in self.builtin.iter() {
      let installed = self.installed_in(scope, name);
      out.push(AvailableExtension {
        name: name.clone(),
        default_version: entry.manifest.default_version.clone(),
        installed_version: installed.map(|ext| ext.version.clone()),
        comment: entry.manifest.comment.clone(),
      });
    }
    let mut seen: HashSet<String> = HashSet::new();
    for view in [scope, global_scope()] {
      if let Some(state) = self.state_in(view) {
        for (name, installed) in &state.installed_map {
          if self.builtin.contains(name) || !seen.insert(name.clone()) {
            continue;
          }
          out.push(AvailableExtension {
            name: name.clone(),
            default_version: installed.version.clone(),
            installed_version: Some(installed.version.clone()),
            comment: installed.comment.clone(),
          });
        }
      }
    }
    out.sort_by(|left, right| left.name.cmp(&right.name));
    out
  }

  /// Lists every registered plugin function across all installed extensions.
  pub fn all_func_li(&self) -> Vec<PluginFuncDef> {
    self.all_func_li_in(self.active_scope)
  }

  /// Lists every registered plugin function visible inside `scope`.
  pub fn all_func_li_in(&self, scope: PluginScope) -> Vec<PluginFuncDef> {
    let mut out: Vec<PluginFuncDef> = Vec::new();
    for view in [scope, global_scope()] {
      if let Some(state) = self.state_in(view) {
        for cand_li in state.func_map.values() {
          for func in cand_li {
            if !out.iter().any(|existing| same_overload(existing, func)) {
              out.push(func.clone());
            }
          }
        }
      }
    }
    out.sort_by(|left, right| left.name.cmp(&right.name));
    out
  }

  /// Builds an isolated read view of `scope` for one query.
  ///
  /// The returned registry shares the immutable built-in catalog but owns a
  /// private copy of the scope's installed extensions, functions, operators,
  /// types and GUCs, so query-time mutation cannot leak across databases.
  #[must_use]
  pub fn scoped_view(&self, scope: PluginScope) -> PluginRegistry {
    let mut out = Self::new();
    out.builtin = self.builtin.clone();
    out.next_oid = self.next_oid;
    let mut state = DbPluginState::new(scope);
    if let Some(source) = self.state_in(scope) {
      state.merge_from(source);
    }
    if scope != global_scope()
      && let Some(global) = self.state_in(global_scope())
    {
      state.merge_absent(global);
    }
    out.db_map.insert(scope, state);
    out.active_scope = scope;
    out
  }

  /// Registers a scalar or set-returning function in the active database.
  pub fn register_func(&mut self, func: PluginFuncDef) {
    register_func_into(self.state_mut(), func);
  }

  /// Registers a scalar or set-returning function inside `scope`.
  pub fn register_func_in(&mut self, scope: PluginScope, func: PluginFuncDef) {
    register_func_into(self.state_in_mut(scope), func);
  }

  /// Registers an operator backed by a plugin function in the active database.
  pub fn register_op(&mut self, op: PluginOpDef) {
    register_op_into(self.state_mut(), op);
  }

  /// Registers an operator inside `scope`; duplicate keys overwrite.
  pub fn register_op_in(&mut self, scope: PluginScope, op: PluginOpDef) {
    register_op_into(self.state_in_mut(scope), op);
  }

  /// Registers a custom plugin SQL type in the active database.
  pub fn register_type(&mut self, ty: PluginTypeDef) {
    register_type_into(self.state_mut(), ty);
  }

  /// Registers a custom plugin SQL type inside `scope`.
  pub fn register_type_in(&mut self, scope: PluginScope, ty: PluginTypeDef) {
    register_type_into(self.state_in_mut(scope), ty);
  }

  /// Registers a custom plugin GUC variable in the active database.
  pub fn register_guc(&mut self, guc: PluginGucDef) {
    register_guc_into(self.state_mut(), guc);
  }

  /// Registers a custom plugin GUC variable inside `scope`.
  pub fn register_guc_in(&mut self, scope: PluginScope, guc: PluginGucDef) {
    register_guc_into(self.state_in_mut(scope), guc);
  }

  /// Captures the exact objects of one installed extension inside `scope`.
  #[must_use]
  pub fn installed_snapshot_in(&self, scope: PluginScope, name: &str) -> Option<InstalledSnapshot> {
    let state = self.state_in(scope)?;
    let ext = state.get(name)?;
    Some(state.snapshot_of(ext))
  }

  /// Opens a transactional undo log bound to one database scope.
  #[must_use]
  pub fn begin_delta(&self, scope: PluginScope) -> PluginDelta {
    PluginDelta::new(scope)
  }

  /// Applies the recorded reverse operations and empties `delta`.
  pub fn rollback_delta(&mut self, delta: &mut PluginDelta) {
    let op_li = delta.take_all();
    self.apply_undo_li_in(delta.scope(), op_li);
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
      scope,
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

  /// Applies reverse operations in the order supplied by [`PluginDelta`].
  pub fn apply_undo_li(&mut self, op_li: Vec<PluginUndoOp>) {
    self.apply_undo_li_in(self.active_scope, op_li);
  }

  /// Applies reverse operations to exactly one database scope.
  pub fn apply_undo_li_in(&mut self, scope: PluginScope, op_li: Vec<PluginUndoOp>) {
    for op in op_li {
      match op {
        PluginUndoOp::RemoveFunc(func) => {
          self
            .state_in_mut(scope)
            .remove_func_sig(&func.name, &func.arg_ty_li, func.variadic);
        }
        PluginUndoOp::RestoreFunc(func) => register_func_into(self.state_in_mut(scope), func),
        PluginUndoOp::RemoveOp(op) => self.state_in_mut(scope).remove_op(&op),
        PluginUndoOp::RestoreOp(op) => register_op_into(self.state_in_mut(scope), op),
        PluginUndoOp::RemoveType(name) => {
          self
            .state_in_mut(scope)
            .type_map
            .remove(&normalize_type_key(&name));
        }
        PluginUndoOp::RestoreType(ty) => register_type_into(self.state_in_mut(scope), ty),
        PluginUndoOp::RemoveGuc(name) => {
          let key = normalize_type_key(&name);
          let state = self.state_in_mut(scope);
          state.guc_map.remove(&key);
          state.guc_def_map.remove(&key);
        }
        PluginUndoOp::RestoreGuc(guc) => register_guc_into(self.state_in_mut(scope), guc),
        PluginUndoOp::RemoveIndexAm(am) => self.state_in_mut(scope).remove_index_am(&am),
        PluginUndoOp::RestoreIndexAm(am) => merge_index_am_into(self.state_in_mut(scope), &am),
        PluginUndoOp::RemoveInstalled(name) => {
          let key = normalize_ext_name(&name);
          if let Some(ext) = self.state_in_mut(scope).remove(&key) {
            self.state_in_mut(scope).remove_owned(&ext);
          }
        }
        PluginUndoOp::RestoreInstalled(snapshot) => restore_snapshot_into(self, scope, *snapshot),
      }
    }
  }
}

fn restore_snapshot_into(
  registry: &mut PluginRegistry,
  scope: PluginScope,
  snapshot: InstalledSnapshot,
) {
  let state = registry.state_in_mut(scope);
  for func in snapshot.func_li {
    register_func_into(state, func);
  }
  for op in snapshot.op_li {
    register_op_into(state, op);
  }
  for ty in snapshot.type_li {
    register_type_into(state, ty);
  }
  for guc in snapshot.guc_li {
    register_guc_into(state, guc);
  }
  for am in &snapshot.index_am_li {
    merge_index_am_into(state, am);
  }
  state.insert(snapshot.ext);
}

fn register_func_into(state: &mut DbPluginState, mut func: PluginFuncDef) {
  func.name = func.name.to_ascii_lowercase();
  let entry = state.func_map.entry(func.name.clone()).or_default();
  if let Some(existing) = entry
    .iter_mut()
    .find(|prev| prev.arg_ty_li == func.arg_ty_li && prev.variadic == func.variadic)
  {
    *existing = func;
  } else {
    entry.push(func);
  }
}

fn register_op_into(state: &mut DbPluginState, op: PluginOpDef) {
  let entry = state.op_map.entry(op.symbol.clone()).or_default();
  if let Some(existing) = entry
    .iter_mut()
    .find(|prev| prev.left_ty == op.left_ty && prev.right_ty == op.right_ty)
  {
    *existing = op;
  } else {
    entry.push(op);
  }
}

fn register_type_into(state: &mut DbPluginState, mut ty: PluginTypeDef) {
  ty.name = ty.name.to_ascii_lowercase();
  state.type_map.insert(ty.name.clone(), ty);
}

fn register_guc_into(state: &mut DbPluginState, mut guc: PluginGucDef) {
  guc.name = guc.name.to_ascii_lowercase();
  state
    .guc_map
    .entry(guc.name.clone())
    .or_insert_with(|| guc.default_val.clone());
  state.guc_def_map.insert(guc.name.clone(), guc);
}

fn merge_index_am_into(state: &mut DbPluginState, am: &PluginIndexAmDef) {
  let key = am.name.to_ascii_lowercase();
  let entry = state
    .index_am_map
    .entry(key.clone())
    .or_insert_with(|| PluginIndexAmDef {
      name: key,
      opclass_li: Vec::new(),
    });
  for opclass in &am.opclass_li {
    if !entry.opclass_li.contains(opclass) {
      entry.opclass_li.push(opclass.clone());
    }
  }
}

/// Registers every object contributed by `plugin`, recording exact ownership.
fn register_contribution_into(
  state: &mut DbPluginState,
  plugin: &Rc<dyn PgPlugin>,
) -> Contribution {
  let mut contribution = Contribution::default();
  for func in plugin.func_li() {
    let sig = FuncSig {
      name: func.name.clone(),
      arg_ty_li: func.arg_ty_li.clone(),
      variadic: func.variadic,
    };
    if !contribution.func_name_li.contains(&func.name) {
      contribution.func_name_li.push(func.name.clone());
    }
    register_func_into(state, func);
    contribution.func_sig_li.push(sig);
  }
  for op in plugin.op_li() {
    register_op_into(state, op.clone());
    contribution.op_def_li.push(op);
  }
  for ty in plugin.type_li() {
    contribution.type_name_li.push(ty.name.clone());
    register_type_into(state, ty);
  }
  for guc in plugin.guc_li() {
    contribution.guc_name_li.push(guc.name.clone());
    register_guc_into(state, guc);
  }
  for am in plugin.index_am_li() {
    merge_index_am_into(state, &am);
    contribution.index_am_li.push(am);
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

pub(crate) fn normalize_type_key(name: &str) -> String {
  name.to_ascii_lowercase()
}

/// Whether two function definitions name the same overload.
fn same_overload(left: &PluginFuncDef, right: &PluginFuncDef) -> bool {
  left.name == right.name && left.arg_ty_li == right.arg_ty_li && left.variadic == right.variadic
}

/// Scores how well `actual_li` matches one function signature; `None` means no match.
fn func_match_score(actual_li: &[SqlType], func: &PluginFuncDef) -> Option<u32> {
  let fixed = func.arg_ty_li.len();
  if actual_li.len() < fixed || (!func.variadic && actual_li.len() != fixed) {
    return None;
  }
  let mut score = 0_u32;
  for (actual, target) in actual_li.iter().zip(&func.arg_ty_li) {
    score = score.saturating_add(type_match_score(*actual, *target)?);
  }
  if func.variadic && actual_li.len() > fixed {
    let last = *func.arg_ty_li.last()?;
    for actual in &actual_li[fixed..] {
      score = score.saturating_add(type_match_score(*actual, last)?);
    }
  }
  Some(score)
}

fn type_match_score(actual: SqlType, target: SqlType) -> Option<u32> {
  if actual == target {
    return Some(0);
  }
  match target {
    SqlType::AnyElement
    | SqlType::AnyNonArray
    | SqlType::AnyArray
    | SqlType::AnyCompatible
    | SqlType::AnyCompatibleArray
    | SqlType::AnyCompatibleNonArray => Some(1),
    SqlType::Text if matches!(actual, SqlType::Unknown | SqlType::Varchar) => Some(2),
    _ => None,
  }
}
