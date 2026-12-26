//! Core-local plugin registry isolated per `(tenant_id, db_id, db_gen)`.

mod install;
mod resolve;
mod undo;

use core::cell::RefCell;
use std::rc::Rc;

use anydb_spi_plugin::{
  PgPlugin, PluginGucDef, PluginManifest, PluginOpDef, PluginResult, PluginScope, PluginTypeDef,
};
use anydb_spi_type::{DatabaseId, SqlType, TenantId};
use ihash::{HashMap, HashMapExt};

pub use self::resolve::{AvailableExtension, FuncSig, InstalledExtension};
use self::undo::{
  merge_index_am_into, register_func_into, register_guc_into, register_op_into, register_type_into,
};
use crate::{
  datum::plugin_err,
  def::{PluginFuncDef, normalize_ext_name},
  name::{ExtName, NameFold},
  scope::{BuiltinCatalog, DbPluginState, ErasedPlugin, InstalledSnapshot, PluginDelta},
  sqlstate::SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
};

/// Options controlling `CREATE EXTENSION`.
#[derive(Debug, Clone, Copy, Default)]
pub struct InstallExtOpt<'a> {
  /// Target schema override.
  pub schema: Option<&'a str>,
  /// Requested version override.
  pub version: Option<&'a str>,
  /// Ignore already-installed extensions when `true`.
  pub if_not_exists: bool,
  /// Recursively install required prerequisite extensions when `true`.
  pub cascade: bool,
}

/// Target view inside [`PluginRegistry`] mutated during extension installation.
#[derive(Clone, Copy)]
enum PluginTarget {
  /// Core-wide preinstalled extensions visible to every database scope.
  Preinstalled,
  /// Database-specific explicit extension scope.
  Scope(PluginScope),
}

/// Core-local plugin registry supporting multi-database isolation and undo deltas.
#[derive(Clone)]
pub struct PluginRegistry {
  builtin: BuiltinCatalog,
  preinstalled: DbPluginState,
  db_map: HashMap<PluginScope, DbPluginState>,
  active_scope: PluginScope,
  next_oid: u32,
  max_scope_cnt: usize,
}

impl Default for PluginRegistry {
  fn default() -> Self {
    Self::new()
  }
}

impl PluginRegistry {
  /// First synthetic OID assigned to installed extension records.
  const FIRST_EXT_OID: u32 = 16_384;
  /// Default soft cap on distinct scope entries before empty views are pruned.
  pub const DEFAULT_MAX_SCOPE_CNT: usize = 512;

  /// Creates an empty plugin registry positioned at the default scope.
  #[must_use]
  pub fn new() -> Self {
    Self {
      builtin: BuiltinCatalog::new(),
      preinstalled: DbPluginState::new(PluginScope::default()),
      db_map: HashMap::new(),
      active_scope: PluginScope::default(),
      next_oid: Self::FIRST_EXT_OID,
      max_scope_cnt: Self::DEFAULT_MAX_SCOPE_CNT,
    }
  }

  /// Active database scope targeted by scope-less helpers.
  #[inline]
  #[must_use]
  pub const fn active_scope(&self) -> PluginScope {
    self.active_scope
  }

  /// Switches the active database scope.
  #[inline]
  pub fn set_scope(&mut self, scope: PluginScope) {
    self.active_scope = scope;
  }

  /// Configured empty-scope prune threshold.
  #[inline]
  #[must_use]
  pub const fn max_scope_cnt(&self) -> usize {
    self.max_scope_cnt
  }

  /// Builder override for [`Self::max_scope_cnt`].
  #[must_use]
  pub const fn with_max_scope_cnt(mut self, cap: usize) -> Self {
    self.max_scope_cnt = cap;
    self
  }

  /// Updates the scope capacity cap, immediately pruning empty views if exceeded.
  pub fn set_max_scope_cnt(&mut self, cap: usize) {
    self.max_scope_cnt = cap;
    if self.db_map.len() > cap {
      let _ = self.prune_empty_scope_li();
    }
  }

  /// Number of explicit database scopes currently held.
  #[inline]
  #[must_use]
  pub fn scope_cnt(&self) -> usize {
    self.db_map.len()
  }

  /// Whether `scope` currently holds explicit plugin state.
  #[inline]
  #[must_use]
  pub fn has_scope(&self, scope: PluginScope) -> bool {
    self.db_map.contains_key(&scope)
  }

  /// Removes and returns explicit plugin state for `scope`.
  pub fn remove_scope(&mut self, scope: PluginScope) -> Option<DbPluginState> {
    self.db_map.remove(&scope)
  }

  /// Removes all explicit scopes matching `(tenant_id, db_id)` across all generations.
  pub fn remove_db_scope_li(&mut self, tenant_id: TenantId, db_id: DatabaseId) -> usize {
    let before = self.db_map.len();
    self
      .db_map
      .retain(|scope, _| !(scope.tenant_id == tenant_id && scope.db_id == db_id));
    before.saturating_sub(self.db_map.len())
  }

  /// Drops every empty explicit scope and returns how many were removed.
  pub fn prune_empty_scope_li(&mut self) -> usize {
    let before = self.db_map.len();
    self.db_map.retain(|_, state| !state.is_empty_view());
    before.saturating_sub(self.db_map.len())
  }

  pub(self) fn prune_if_empty(&mut self, scope: PluginScope) {
    if self
      .db_map
      .get(&scope)
      .is_some_and(DbPluginState::is_empty_view)
    {
      self.db_map.remove(&scope);
    }
  }

  /// Next OID that will be assigned on extension installation.
  #[inline]
  #[must_use]
  pub const fn next_oid(&self) -> u32 {
    self.next_oid
  }

  /// Advances the monotonic OID allocator watermark.
  pub fn set_next_oid(&mut self, next_oid: u32) {
    if next_oid > self.next_oid {
      self.next_oid = next_oid;
    }
  }

  fn alloc_oid(&mut self) -> PluginResult<u32> {
    let oid = self.next_oid;
    self.next_oid = oid.checked_add(1).ok_or_else(|| {
      plugin_err(
        SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
        "plugin OID counter exhausted",
      )
    })?;
    Ok(oid)
  }

  pub(self) fn state(&self) -> Option<&DbPluginState> {
    self.db_map.get(&self.active_scope)
  }

  pub(self) fn state_mut(&mut self) -> &mut DbPluginState {
    self.state_in_mut(self.active_scope)
  }

  pub(self) fn state_in(&self, scope: PluginScope) -> Option<&DbPluginState> {
    self.db_map.get(&scope)
  }

  pub(self) fn state_in_mut(&mut self, scope: PluginScope) -> &mut DbPluginState {
    if !self.db_map.contains_key(&scope) && self.db_map.len() >= self.max_scope_cnt {
      let _ = self.prune_empty_scope_li();
    }
    self
      .db_map
      .entry(scope)
      .or_insert_with(|| DbPluginState::new(scope))
  }

  pub(self) fn target_state(&self, target: PluginTarget) -> Option<&DbPluginState> {
    match target {
      PluginTarget::Preinstalled => Some(&self.preinstalled),
      PluginTarget::Scope(scope) => self.state_in(scope),
    }
  }

  pub(self) fn target_state_mut(&mut self, target: PluginTarget) -> &mut DbPluginState {
    match target {
      PluginTarget::Preinstalled => &mut self.preinstalled,
      PluginTarget::Scope(scope) => self.state_in_mut(scope),
    }
  }

  pub(self) fn target_state_exists_mut(
    &mut self,
    target: PluginTarget,
  ) -> Option<&mut DbPluginState> {
    match target {
      PluginTarget::Preinstalled => Some(&mut self.preinstalled),
      PluginTarget::Scope(scope) => self.db_map.get_mut(&scope),
    }
  }

  /// Registers a compiled-in [`PgPlugin`] in the shared catalog.
  pub fn register_builtin<P: PgPlugin + 'static>(&mut self, plugin: P) {
    self.register_builtin_rc(Rc::new(RefCell::new(plugin)));
  }

  /// Registers a shared compiled-in [`PgPlugin`] handle in the shared catalog.
  pub fn register_builtin_rc(&mut self, plugin: Rc<RefCell<dyn ErasedPlugin>>) {
    self.builtin.register(plugin);
  }

  /// Borrows the shared compiled-in catalog.
  #[inline]
  #[must_use]
  pub const fn builtin_catalog(&self) -> &BuiltinCatalog {
    &self.builtin
  }

  /// Whether `name` exists in the compiled-in catalog.
  #[must_use]
  pub fn has_builtin(&self, name: &str) -> bool {
    self.builtin.contains(name)
  }

  /// Returns the built-in manifest for `name`, if registered.
  #[must_use]
  pub fn builtin_manifest(&self, name: &str) -> Option<PluginManifest> {
    self.builtin.get(name).map(|entry| entry.manifest.clone())
  }

  /// Whether `name` is installed (explicitly or preinstalled) in the active database.
  #[must_use]
  pub fn is_installed(&self, name: &str) -> bool {
    self.is_installed_in(self.active_scope, name)
  }

  /// Whether `name` is installed (explicitly or preinstalled) inside `scope`.
  #[must_use]
  pub fn is_installed_in(&self, scope: PluginScope, name: &str) -> bool {
    let key = NameFold::canonical(name);
    self
      .state_in(scope)
      .is_some_and(|state| state.installed_map.contains_key(key.as_str()))
      || self.preinstalled.installed_map.contains_key(key.as_str())
  }

  /// Whether `name` is in the core-wide preinstalled view.
  #[must_use]
  pub fn is_preinstalled(&self, name: &str) -> bool {
    let key = NameFold::canonical(name);
    self.preinstalled.installed_map.contains_key(key.as_str())
  }

  /// Returns all core-wide preinstalled extension records sorted by OID.
  #[must_use]
  pub fn preinstalled_li(&self) -> Vec<InstalledExtension> {
    self.preinstalled.installed_li()
  }

  /// Captures a snapshot of a core-wide preinstalled extension.
  #[must_use]
  pub fn preinstalled_snapshot(&self, name: &str) -> Option<InstalledSnapshot> {
    let ext = self.preinstalled.get(name)?;
    Some(self.preinstalled.snapshot_of(ext))
  }

  /// Registers a function overload in the active database.
  pub fn register_func(&mut self, func: PluginFuncDef) {
    register_func_into(self.state_mut(), func);
  }

  /// Registers a function overload inside `scope`.
  pub fn register_func_in(&mut self, scope: PluginScope, func: PluginFuncDef) {
    register_func_into(self.state_in_mut(scope), func);
  }

  /// Removes a specific function overload inside `scope`.
  pub fn remove_func_in(
    &mut self,
    scope: PluginScope,
    name: &str,
    arg_ty_li: &[SqlType],
    variadic: bool,
  ) {
    if let Some(state) = self.db_map.get_mut(&scope) {
      state.remove_func_sig(name, arg_ty_li, variadic);
      self.prune_if_empty(scope);
    }
  }

  /// Registers an operator overload in the active database.
  pub fn register_op(&mut self, op: PluginOpDef) {
    register_op_into(self.state_mut(), op);
  }

  /// Registers an operator overload inside `scope`.
  pub fn register_op_in(&mut self, scope: PluginScope, op: PluginOpDef) {
    register_op_into(self.state_in_mut(scope), op);
  }

  /// Registers a custom SQL type in the active database.
  pub fn register_type(&mut self, ty: PluginTypeDef) {
    register_type_into(self.state_mut(), ty);
  }

  /// Registers a custom SQL type inside `scope`.
  pub fn register_type_in(&mut self, scope: PluginScope, ty: PluginTypeDef) {
    register_type_into(self.state_in_mut(scope), ty);
  }

  /// Registers a custom GUC definition in the active database.
  pub fn register_guc(&mut self, guc: PluginGucDef) {
    register_guc_into(self.state_mut(), guc);
  }

  /// Registers a custom GUC definition inside `scope`.
  pub fn register_guc_in(&mut self, scope: PluginScope, guc: PluginGucDef) {
    register_guc_into(self.state_in_mut(scope), guc);
  }

  /// Reads a custom GUC value visible in the active database.
  #[must_use]
  pub fn get_guc(&self, name: &str) -> Option<&str> {
    self.get_guc_in(self.active_scope, name)
  }

  /// Reads a custom GUC value inside `scope` or the preinstalled view.
  #[must_use]
  pub fn get_guc_in(&self, scope: PluginScope, name: &str) -> Option<&str> {
    let key = NameFold::plain(name);
    self
      .state_in(scope)
      .and_then(|state| state.guc_map.get(key.as_str()))
      .or_else(|| self.preinstalled.guc_map.get(key.as_str()))
      .map(String::as_str)
  }

  /// Updates a custom GUC value in the active database.
  pub fn set_guc(&mut self, name: &str, value: impl Into<String>) {
    self.set_guc_in(self.active_scope, name, value);
  }

  /// Updates a custom GUC value inside `scope`.
  pub fn set_guc_in(&mut self, scope: PluginScope, name: &str, value: impl Into<String>) {
    self
      .state_in_mut(scope)
      .guc_map
      .insert(ExtName::lower(name), value.into());
  }

  /// Exposes the active scope's mutable GUC map for [`crate::LocalPluginCallCtx`].
  pub fn guc_map_mut(&mut self) -> &mut HashMap<ExtName, String> {
    &mut self.state_mut().guc_map
  }

  /// Captures a snapshot of an explicitly installed extension inside `scope`.
  #[must_use]
  pub fn installed_snapshot_in(&self, scope: PluginScope, name: &str) -> Option<InstalledSnapshot> {
    let key = normalize_ext_name(name);
    let state = self.state_in(scope)?;
    let ext = state.get(&key)?;
    Some(state.snapshot_of(ext))
  }

  /// Starts a transaction-local undo journal bound to `scope`.
  #[must_use]
  pub const fn begin_delta(&self, scope: PluginScope) -> PluginDelta {
    PluginDelta::new(scope)
  }

  /// Rolls back every operation recorded in `delta`.
  pub fn rollback_delta(&mut self, delta: &mut PluginDelta) {
    let scope = delta.scope();
    let op_li = delta.take_all();
    self.apply_undo_li_in(scope, op_li);
  }
}
