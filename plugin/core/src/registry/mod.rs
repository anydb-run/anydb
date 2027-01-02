//! Core-local plugin registry isolated per `(tenant_id, db_id, db_gen)`.

mod install;
mod resolve;
mod undo;

use core::cell::RefCell;
use std::rc::Rc;

use anydb_spi_plugin::{
  PgPlugin, PluginGucDef, PluginManifest, PluginResult, PluginScope, PluginTypeDef,
};
use anydb_spi_type::{DatabaseId, SqlType, TenantId};
use ihash::{HashMap, HashMapExt};
use wsieve::WSieve;

pub use self::resolve::{AvailableExtension, FuncSig, InstalledExtension};
use self::undo::{
  merge_index_am_into, register_func_into, register_guc_into, register_shared_func_into,
  register_shared_op_into, register_type_into,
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

/// Bounded SIEVE index over the resident explicit scopes.
struct ScopeCache {
  cache: WSieve<PluginScope, ()>,
}

impl ScopeCache {
  fn new(cap: usize) -> Self {
    Self {
      cache: WSieve::with_capacity_clamped(cap),
    }
  }

  fn touch(&mut self, scope: PluginScope) {
    if self.cache.get(&scope).is_some() {
      return;
    }
    self.insert(scope);
  }

  fn insert(&mut self, scope: PluginScope) {
    let _ = self.cache.insert_on_evict(scope, (), 1, |_, _, _| {});
  }

  fn remove(&mut self, scope: PluginScope) {
    let _ = self.cache.remove(&scope);
  }

  fn remove_where(&mut self, pred: impl FnMut(&PluginScope, &()) -> bool) {
    let _ = self.cache.remove_where(pred);
  }

  fn oldest_except(
    &self,
    keep: PluginScope,
    extra_keep: Option<PluginScope>,
  ) -> Option<PluginScope> {
    let mut victim_opt = None;
    for (scope, ..) in self.cache.iter() {
      if *scope != keep && Some(*scope) != extra_keep {
        victim_opt = Some(*scope);
      }
    }
    victim_opt
  }

  fn iter(&self) -> impl Iterator<Item = PluginScope> + '_ {
    self.cache.iter().map(|(scope, ..)| *scope)
  }
}

impl Clone for ScopeCache {
  fn clone(&self) -> Self {
    let scope_li: Vec<PluginScope> = self.iter().collect();
    let mut cache = Self::new(self.cache.max_entry());
    for scope in scope_li.into_iter().rev() {
      cache.insert(scope);
    }
    cache
  }
}

/// Core-local plugin registry supporting multi-database isolation and undo deltas.
#[derive(Clone)]
pub struct PluginRegistry {
  builtin: BuiltinCatalog,
  preinstalled: Rc<DbPluginState>,
  db_map: HashMap<PluginScope, Rc<DbPluginState>>,
  scope_cache: ScopeCache,
  scope_evict_cnt: u64,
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
  /// Default soft cap on distinct scope entries before eviction runs.
  pub const DEFAULT_MAX_SCOPE_CNT: usize = 512;

  /// Creates an empty plugin registry positioned at the default scope.
  #[must_use]
  pub fn new() -> Self {
    Self {
      builtin: BuiltinCatalog::new(),
      preinstalled: Rc::new(DbPluginState::new(PluginScope::default())),
      db_map: HashMap::new(),
      scope_cache: ScopeCache::new(Self::DEFAULT_MAX_SCOPE_CNT),
      scope_evict_cnt: 0,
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

  /// Total non-empty scopes evicted due to reaching `max_scope_cnt`.
  #[inline]
  #[must_use]
  pub const fn scope_evict_cnt(&self) -> u64 {
    self.scope_evict_cnt
  }

  /// Overrides the maximum retained explicit scope count and enforces it immediately.
  pub fn set_max_scope_cnt(&mut self, cap: usize) {
    self.max_scope_cnt = cap.max(1);
    if self.db_map.len() > self.max_scope_cnt {
      let _ = self.prune_empty_scope_li();
      while self.db_map.len() > self.max_scope_cnt {
        if !self.evict_scope(self.active_scope, None) {
          break;
        }
      }
    }
    self.rebuild_scope_cache();
  }

  /// Removes and returns explicit plugin state for `scope`.
  pub fn remove_scope(&mut self, scope: PluginScope) -> Option<DbPluginState> {
    self.scope_cache.remove(scope);
    self.db_map.remove(&scope).map(Rc::unwrap_or_clone)
  }

  /// Removes all explicit scopes matching `(tenant_id, db_id)` across all generations.
  pub fn remove_db_scope_li(&mut self, tenant_id: TenantId, db_id: DatabaseId) -> usize {
    let before = self.db_map.len();
    self
      .db_map
      .retain(|scope, _| !(scope.tenant_id == tenant_id && scope.db_id == db_id));
    self
      .scope_cache
      .remove_where(|scope, _| !(scope.tenant_id == tenant_id && scope.db_id == db_id));
    before.saturating_sub(self.db_map.len())
  }

  /// Drops every empty explicit scope and returns how many were removed.
  pub fn prune_empty_scope_li(&mut self) -> usize {
    let before = self.db_map.len();
    self.db_map.retain(|_, state| !state.is_empty_view());
    let db_map = &self.db_map;
    self
      .scope_cache
      .remove_where(|scope, _| !db_map.contains_key(scope));
    before.saturating_sub(self.db_map.len())
  }

  pub(self) fn prune_if_empty(&mut self, scope: PluginScope) {
    if self
      .db_map
      .get(&scope)
      .is_some_and(|state| state.is_empty_view())
    {
      self.db_map.remove(&scope);
      self.scope_cache.remove(scope);
    }
  }

  pub(self) fn touch_scope(&mut self, scope: PluginScope) {
    if !self.db_map.contains_key(&scope) {
      return;
    }
    self.scope_cache.touch(scope);
  }

  pub(self) fn rebuild_scope_cache(&mut self) {
    let scope_li: Vec<PluginScope> = self.scope_cache.iter().collect();
    let mut cache = ScopeCache::new(self.max_scope_cnt);
    for scope in scope_li.into_iter().rev() {
      cache.insert(scope);
    }
    self.scope_cache = cache;
  }

  fn evict_scope(&mut self, keep: PluginScope, extra_keep: Option<PluginScope>) -> bool {
    let victim_opt = self
      .scope_cache
      .oldest_except(keep, extra_keep)
      .or_else(|| {
        self
          .db_map
          .keys()
          .copied()
          .find(|&scope| scope != keep && Some(scope) != extra_keep)
      });
    let Some(victim) = victim_opt else {
      return false;
    };
    self.scope_cache.remove(victim);
    if self.db_map.remove(&victim).is_some() {
      self.scope_evict_cnt = self.scope_evict_cnt.saturating_add(1);
      true
    } else {
      false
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
    self.db_map.get(&self.active_scope).map(Rc::as_ref)
  }

  pub(self) fn state_mut(&mut self) -> &mut DbPluginState {
    self.state_in_mut(self.active_scope)
  }

  pub(self) fn state_in(&self, scope: PluginScope) -> Option<&DbPluginState> {
    self.db_map.get(&scope).map(Rc::as_ref)
  }

  pub(self) fn ensure_scope_capacity(&mut self, scope: PluginScope) {
    if self.db_map.contains_key(&scope) {
      self.scope_cache.touch(scope);
      return;
    }
    if self.db_map.len() >= self.max_scope_cnt {
      let _ = self.prune_empty_scope_li();
      while self.db_map.len() >= self.max_scope_cnt {
        if !self.evict_scope(self.active_scope, Some(scope)) {
          break;
        }
      }
    }
    self.scope_cache.insert(scope);
  }

  pub(self) fn state_in_mut(&mut self, scope: PluginScope) -> &mut DbPluginState {
    self.ensure_scope_capacity(scope);
    let entry = self
      .db_map
      .entry(scope)
      .or_insert_with(|| Rc::new(DbPluginState::new(scope)));
    Rc::make_mut(entry)
  }

  pub(self) fn target_state(&self, target: PluginTarget) -> Option<&DbPluginState> {
    match target {
      PluginTarget::Preinstalled => Some(&self.preinstalled),
      PluginTarget::Scope(scope) => self.state_in(scope),
    }
  }

  pub(self) fn target_state_mut(&mut self, target: PluginTarget) -> &mut DbPluginState {
    match target {
      PluginTarget::Preinstalled => Rc::make_mut(&mut self.preinstalled),
      PluginTarget::Scope(scope) => self.state_in_mut(scope),
    }
  }

  pub(self) fn target_state_and_builtin_mut(
    &mut self,
    target: PluginTarget,
  ) -> (&mut DbPluginState, &BuiltinCatalog) {
    match target {
      PluginTarget::Preinstalled => (Rc::make_mut(&mut self.preinstalled), &self.builtin),
      PluginTarget::Scope(scope) => {
        self.ensure_scope_capacity(scope);
        let entry = self
          .db_map
          .entry(scope)
          .or_insert_with(|| Rc::new(DbPluginState::new(scope)));
        (Rc::make_mut(entry), &self.builtin)
      }
    }
  }

  pub(self) fn target_state_exists_mut(
    &mut self,
    target: PluginTarget,
  ) -> Option<&mut DbPluginState> {
    match target {
      PluginTarget::Preinstalled => Some(Rc::make_mut(&mut self.preinstalled)),
      PluginTarget::Scope(scope) => self.db_map.get_mut(&scope).map(Rc::make_mut),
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
      let state = Rc::make_mut(state);
      state.materialize_builtins();
      state.remove_func_sig(name, arg_ty_li, variadic);
      self.prune_if_empty(scope);
    }
  }

  /// Registers a custom SQL type in the active database.
  pub fn register_type(&mut self, ty: PluginTypeDef) {
    register_type_into(self.state_mut(), ty);
  }

  /// Registers a custom SQL type inside `scope`.
  pub fn register_type_in(&mut self, scope: PluginScope, ty: PluginTypeDef) {
    register_type_into(self.state_in_mut(scope), ty);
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
    let explicit = self.state_in(scope).and_then(|state| {
      state.guc_map.get(key.as_str()).or_else(|| {
        state
          .builtin_li
          .iter()
          .rev()
          .find_map(|(_, b)| b.guc_map.get(key.as_str()))
      })
    });
    explicit
      .or_else(|| {
        self.preinstalled.guc_map.get(key.as_str()).or_else(|| {
          self
            .preinstalled
            .builtin_li
            .iter()
            .rev()
            .find_map(|(_, b)| b.guc_map.get(key.as_str()))
        })
      })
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
    let state = self.state_mut();
    state.seed_builtin_gucs();
    &mut state.guc_map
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
