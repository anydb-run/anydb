//! Per-core extension registry.
//!
//! The registry splits cleanly into focused submodules:
//! 1. `mod` owns the per-core state, the immutable built-in catalog handle, the
//!    core-wide preinstalled view and the per-`(tenant, database)` explicit view map;
//! 2. `install` installs, records and drops extensions;
//! 3. `resolve` resolves functions, operators, types and GUCs and lists views;
//! 4. `undo` applies the savepoint-aware reverse operations of `PluginDelta`.
//!
//! Preinstalled providers and per-database installs live in separate fields, so
//! lookups never guess a database by consulting a sentinel scope.
//!
//! Runtime session GUC overrides do not live here; callers pass them through
//! [`crate::PluginHost`] so concurrent sessions never share mutable GUC state.

mod install;
mod resolve;
mod undo;

use core::fmt;

use anydb_base::{DatabaseId, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SqlType, TenantId};
use ihash::{HashMap, HashMapExt};
pub use resolve::{AvailableExtension, FuncSig, InstalledExtension};
use undo::{
  merge_index_am_into, register_func_into, register_guc_into, register_op_into, register_type_into,
};

use crate::{
  def::{PluginGucDef, PluginManifest, PluginOpDef, PluginTypeDef},
  func::PluginFuncDef,
  host::{Result, plugin_err},
  name::{ExtName, NameFold},
  scope::{BuiltinCatalog, DbPluginState, InstalledSnapshot, PluginDelta, PluginScope},
  set::{PgPlugin, PluginSpec},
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

/// Runtime view that one install or undo mutation targets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PluginTarget {
  /// Core-wide view shared by every database.
  Preinstalled,
  /// Explicit install view owned by one `(tenant, database)`.
  Scope(PluginScope),
}

/// Single-core extension & custom C-function registry shared across SQL bind and execution.
pub struct PluginRegistry {
  next_oid: u32,
  builtin: BuiltinCatalog,
  /// Providers preinstalled on boot and visible to every database on this core.
  preinstalled: DbPluginState,
  /// Database view selected by scope-less lookups.
  active_scope: PluginScope,
  /// Per-`(tenant, database, generation)` explicit install views.
  db_map: HashMap<PluginScope, DbPluginState>,
  /// Monotonic access counter for LRU eviction of inactive scopes.
  access_tick: u64,
  /// Maximum number of explicit database views retained in `db_map`.
  max_scope_cnt: usize,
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
      .field("preinstalled_cnt", &self.preinstalled.len())
      .field("scope_cnt", &self.db_map.len())
      .field("installed_cnt", &state.map_or(0, DbPluginState::len))
      .field("func_cnt", &state.map_or(0, |state| state.func_map.len()))
      .finish_non_exhaustive()
  }
}

impl PluginRegistry {
  /// First synthetic `pg_extension.oid` assigned to installed extensions.
  const FIRST_EXT_OID: u32 = 16_384;
  /// Default cap on active per-database views retained in `db_map`.
  pub const DEFAULT_MAX_SCOPE_CNT: usize = 512;

  /// Creates an empty registry bound to the default database view.
  pub fn new() -> Self {
    let scope = PluginScope::default();
    Self {
      next_oid: Self::FIRST_EXT_OID,
      builtin: BuiltinCatalog::new(),
      preinstalled: DbPluginState::new(scope),
      active_scope: scope,
      db_map: HashMap::new(),
      access_tick: 0,
      max_scope_cnt: Self::DEFAULT_MAX_SCOPE_CNT,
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
    self.touch_scope(scope);
  }

  /// Configured active-scope capacity bound for `db_map`.
  #[inline]
  pub const fn max_scope_cnt(&self) -> usize {
    self.max_scope_cnt
  }

  /// Configures the maximum number of explicit scopes kept in `db_map`.
  #[must_use]
  pub fn with_max_scope_cnt(mut self, cap: usize) -> Self {
    self.set_max_scope_cnt(cap);
    self
  }

  /// Updates the active-scope capacity bound and evicts excess inactive scopes immediately.
  pub fn set_max_scope_cnt(&mut self, cap: usize) {
    self.max_scope_cnt = cap.max(1);
    self.evict_excess_scope_li(self.active_scope);
  }

  /// Number of explicit scopes currently resident in `db_map`.
  #[must_use]
  #[inline]
  pub fn scope_cnt(&self) -> usize {
    self.db_map.len()
  }

  /// Whether `scope` currently has a resident explicit view in `db_map`.
  #[must_use]
  #[inline]
  pub fn has_scope(&self, scope: PluginScope) -> bool {
    self.db_map.contains_key(&scope)
  }

  /// Removes `scope` from `db_map` on database drop, uninstall, or cache eviction.
  pub fn remove_scope(&mut self, scope: PluginScope) -> Option<DbPluginState> {
    self.db_map.remove(&scope)
  }

  /// Removes every generation of `(tenant_id, db_id)` from `db_map`, returning removed count.
  pub fn remove_db_scope_li(&mut self, tenant_id: TenantId, db_id: DatabaseId) -> usize {
    let target = PluginScope::new(tenant_id, db_id);
    let drop_li: Vec<PluginScope> = self
      .db_map
      .keys()
      .copied()
      .filter(|scope| scope.same_db(target))
      .collect();
    let cnt = drop_li.len();
    for scope in drop_li {
      self.db_map.remove(&scope);
    }
    cnt
  }

  /// Prunes empty explicit views left behind after uninstall or rollback.
  pub fn prune_empty_scope_li(&mut self) -> usize {
    let empty_li: Vec<PluginScope> = self
      .db_map
      .iter()
      .filter(|(_, state)| state.is_empty_view())
      .map(|(scope, _)| *scope)
      .collect();
    let cnt = empty_li.len();
    for scope in empty_li {
      self.db_map.remove(&scope);
    }
    cnt
  }

  fn next_access_seq(&mut self) -> u64 {
    self.access_tick = self.access_tick.saturating_add(1);
    self.access_tick
  }

  fn touch_scope(&mut self, scope: PluginScope) {
    if self.db_map.contains_key(&scope) {
      let seq = self.next_access_seq();
      if let Some(state) = self.db_map.get_mut(&scope) {
        state.access_seq = seq;
      }
    }
  }

  pub(super) fn prune_if_empty(&mut self, scope: PluginScope) {
    if self
      .db_map
      .get(&scope)
      .is_some_and(DbPluginState::is_empty_view)
    {
      self.db_map.remove(&scope);
    }
  }

  fn evict_excess_scope_li(&mut self, keep_scope: PluginScope) {
    if self.db_map.len() <= self.max_scope_cnt {
      return;
    }
    let empty_li: Vec<PluginScope> = self
      .db_map
      .iter()
      .filter(|(scope, state)| **scope != keep_scope && state.is_empty_view())
      .map(|(scope, _)| *scope)
      .collect();
    for scope in empty_li {
      self.db_map.remove(&scope);
    }
    if self.db_map.len() <= self.max_scope_cnt {
      return;
    }
    let excess = self.db_map.len().saturating_sub(self.max_scope_cnt);
    let mut cand_li: Vec<(u64, PluginScope)> = self
      .db_map
      .iter()
      .filter(|(scope, _)| **scope != keep_scope && **scope != self.active_scope)
      .map(|(scope, state)| (state.access_seq, *scope))
      .collect();
    if cand_li.len() < excess {
      cand_li = self
        .db_map
        .iter()
        .filter(|(scope, _)| **scope != keep_scope)
        .map(|(scope, state)| (state.access_seq, *scope))
        .collect();
    }
    cand_li.sort_by_key(|(seq, _)| *seq);
    for (_, scope) in cand_li.into_iter().take(excess) {
      self.db_map.remove(&scope);
    }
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
    self.state_in_mut(self.active_scope)
  }

  fn state_in(&self, scope: PluginScope) -> Option<&DbPluginState> {
    self.db_map.get(&scope)
  }

  fn ensure_scope_entry(&mut self, scope: PluginScope) {
    let seq = self.next_access_seq();
    if let Some(state) = self.db_map.get_mut(&scope) {
      state.access_seq = seq;
      return;
    }
    let mut fresh = DbPluginState::new(scope);
    fresh.access_seq = seq;
    self.db_map.insert(scope, fresh);
    self.evict_excess_scope_li(scope);
  }

  fn state_in_mut(&mut self, scope: PluginScope) -> &mut DbPluginState {
    self.ensure_scope_entry(scope);
    self
      .db_map
      .entry(scope)
      .or_insert_with(|| DbPluginState::new(scope))
  }

  /// Runtime view selected by an install or undo target.
  fn target_state(&self, target: PluginTarget) -> Option<&DbPluginState> {
    match target {
      PluginTarget::Preinstalled => Some(&self.preinstalled),
      PluginTarget::Scope(scope) => self.state_in(scope),
    }
  }

  /// Mutable runtime view selected by an install or undo target, without inserting an empty scope.
  pub(super) fn target_state_exists_mut(
    &mut self,
    target: PluginTarget,
  ) -> Option<&mut DbPluginState> {
    match target {
      PluginTarget::Preinstalled => Some(&mut self.preinstalled),
      PluginTarget::Scope(scope) => self.db_map.get_mut(&scope),
    }
  }

  /// Mutable runtime view selected by an install or undo target.
  fn target_state_mut(&mut self, target: PluginTarget) -> &mut DbPluginState {
    match target {
      PluginTarget::Preinstalled => &mut self.preinstalled,
      PluginTarget::Scope(scope) => self.state_in_mut(scope),
    }
  }

  /// Registers an available built-in Rust [`PgPlugin`] provider, capturing its descriptor once.
  pub fn register_builtin<P: PgPlugin + ?Sized>(&mut self, plugin: &P) {
    self.register_spec(plugin.spec());
  }

  /// Registers an already captured built-in descriptor.
  pub fn register_spec(&mut self, spec: PluginSpec) {
    self.builtin.register(spec);
  }

  /// Borrows the immutable compiled-in catalog shared by every database.
  #[inline]
  pub const fn builtin_catalog(&self) -> &BuiltinCatalog {
    &self.builtin
  }

  /// Returns whether a built-in Rust plugin with `name` is compiled in and available.
  pub fn has_builtin(&self, name: &str) -> bool {
    let key = NameFold::canonical(name);
    self.builtin.contains(key.as_str())
  }

  /// Looks up a built-in manifest without installing it.
  pub fn builtin_manifest(&self, name: &str) -> Option<PluginManifest> {
    let key = NameFold::canonical(name);
    self
      .builtin
      .get(key.as_str())
      .map(|entry| entry.manifest.clone())
  }

  /// Returns whether an extension is installed in the active database.
  pub fn is_installed(&self, name: &str) -> bool {
    self.is_installed_in(self.active_scope, name)
  }

  /// Returns whether an extension is explicitly installed in `scope` or preinstalled.
  #[must_use]
  pub fn is_installed_in(&self, scope: PluginScope, name: &str) -> bool {
    let key = NameFold::canonical(name);
    self
      .state_in(scope)
      .is_some_and(|state| state.installed_map.contains_key(key.as_str()))
      || self.preinstalled.installed_map.contains_key(key.as_str())
  }

  /// Returns whether `name` names a core-wide preinstalled extension.
  #[must_use]
  pub fn is_preinstalled(&self, name: &str) -> bool {
    let key = NameFold::canonical(name);
    self.preinstalled.installed_map.contains_key(key.as_str())
  }

  /// Every preinstalled extension, sorted by OID.
  #[must_use]
  pub fn preinstalled_li(&self) -> Vec<InstalledExtension> {
    self.preinstalled.installed_li()
  }

  /// Snapshot of one preinstalled extension's exact objects.
  #[must_use]
  pub fn preinstalled_snapshot(&self, name: &str) -> Option<InstalledSnapshot> {
    let ext = self.preinstalled.get(name)?;
    Some(self.preinstalled.snapshot_of(ext))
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
    self.prune_if_empty(scope);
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

  /// Reads a registered extension GUC value inside `scope` or the preinstalled view.
  pub fn get_guc_in(&self, scope: PluginScope, name: &str) -> Option<&str> {
    let key = NameFold::plain(name);
    self
      .state_in(scope)
      .and_then(|state| state.guc_map.get(key.as_str()))
      .or_else(|| self.preinstalled.guc_map.get(key.as_str()))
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
      .insert(ExtName::lower(name), value.into());
  }

  /// Direct mutable access to the active GUC map for building [`crate::LocalPluginCallCtx`].
  ///
  /// Preinstalled defaults fill every key the active scope has not overridden
  /// yet, so a caller holding only the mutable map still sees the core-wide
  /// extension settings.
  pub fn guc_map_mut(&mut self) -> &mut HashMap<ExtName, String> {
    let scope = self.active_scope;
    self.ensure_scope_entry(scope);
    let preinstalled = &self.preinstalled.guc_map;
    let state = self
      .db_map
      .entry(scope)
      .or_insert_with(|| DbPluginState::new(scope));
    for (key, value) in preinstalled {
      state
        .guc_map
        .entry(key.clone())
        .or_insert_with(|| value.clone());
    }
    &mut state.guc_map
  }

  /// Captures the exact objects of one explicitly installed extension inside `scope`.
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
