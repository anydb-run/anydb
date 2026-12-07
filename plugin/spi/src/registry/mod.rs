//! Per-core extension registry.
//!
//! The registry splits cleanly into focused submodules:
//! 1. `mod` owns the per-core state, the immutable built-in catalog handle and
//!    the per-`(tenant, database)` view map;
//! 2. `install` installs, records, reconciles and drops extensions;
//! 3. `resolve` resolves functions, operators, types and GUCs and lists views;
//! 4. `undo` applies the savepoint-aware reverse operations of `PluginDelta`.
//!
//! Runtime session GUC overrides do not live here; callers pass them through
//! [`crate::PluginHost`] so concurrent sessions never share mutable GUC state.

mod install;
mod resolve;
mod undo;

use core::fmt;
use std::rc::Rc;

use anydb_base::{SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SqlType};
use ihash::{HashMap, HashMapExt};
pub use resolve::{AvailableExtension, FuncSig, InstalledExtension};
pub(crate) use undo::normalize_type_key;
use undo::{
  merge_index_am_into, register_func_into, register_guc_into, register_op_into, register_type_into,
};

use crate::{
  def::{
    PluginGucDef, PluginManifest, PluginOpDef, PluginTypeDef, ascii_lower, normalize_ext_name,
  },
  func::PluginFuncDef,
  host::{Result, plugin_err},
  scope::{BuiltinCatalog, DbPluginState, InstalledSnapshot, PluginDelta, PluginScope},
  set::PgPlugin,
};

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

/// View shared by every scope for auto-installed providers.
fn global_scope() -> PluginScope {
  PluginScope::default()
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

  /// Registers a scalar or set-returning function in the active database.
  pub fn register_func(&mut self, func: PluginFuncDef) {
    register_func_into(self.state_mut(), func);
  }

  /// Registers a scalar or set-returning function inside `scope`.
  pub fn register_func_in(&mut self, scope: PluginScope, func: PluginFuncDef) {
    register_func_into(self.state_in_mut(scope), func);
  }

  /// Removes one exact function signature inside `scope`.
  pub fn remove_func_in(
    &mut self,
    scope: PluginScope,
    name: &str,
    arg_ty_li: &[SqlType],
    variadic: bool,
  ) {
    if let Some(state) = self.db_map.get_mut(&scope) {
      state.remove_func_sig(name, arg_ty_li, variadic);
    }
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
}
