//! Bounded shared-library handle cache, reference-count tracking, and scope unload hooks.

use std::{path::PathBuf, rc::Rc};

use anydb_plugin_core::PluginScope;
use anydb_spi_type::{DatabaseId, TenantId};
use ihash::HashSet;

use crate::{
  PgAbiHost, clear_db_runtime, clear_scope_runtime, error::Result, loader::PgSharedLib as SharedLib,
};

/// Default cap on cached shared-library handles retained in [`PgAbiHost::lib_map`].
pub(crate) const DEFAULT_MAX_LIB_CNT: usize = 64;

pub(crate) struct LibCacheEntry {
  pub(crate) lib: Rc<SharedLib>,
  pub(crate) scope_set: HashSet<PluginScope>,
  pub(crate) last_used: u64,
}

impl PgAbiHost {
  /// Configured maximum number of dynamic library handles cached by this host.
  #[must_use]
  #[inline]
  pub const fn max_lib_cnt(&self) -> usize {
    self.max_lib_cnt
  }

  /// Configures the capacity cap on cached dynamic library handles.
  #[must_use]
  pub fn with_max_lib_cnt(mut self, cap: usize) -> Self {
    self.set_max_lib_cnt(cap);
    self
  }

  /// Updates the dynamic library cache capacity cap and evicts excess entries immediately.
  pub fn set_max_lib_cnt(&mut self, cap: usize) {
    self.max_lib_cnt = cap.max(1);
    self.evict_excess_lib_li(self.max_lib_cnt);
  }

  /// Number of dynamic library handles currently cached in this host.
  #[must_use]
  #[inline]
  pub fn lib_cache_cnt(&self) -> usize {
    self.lib_map.len()
  }

  /// Strong reference count (`Rc::strong_count`) of a cached library handle, or `0` if not cached.
  pub fn lib_ref_cnt(&self, mod_spec: &str) -> Result<usize> {
    let path = self.resolve_so_path(mod_spec)?;
    Ok(
      self
        .lib_map
        .get(&path)
        .map_or(0, |entry| Rc::strong_count(&entry.lib)),
    )
  }

  /// Drops every cached library handle no longer referenced by any live function closure.
  pub fn prune_unused_lib_li(&mut self) -> usize {
    let unused_li: Vec<PathBuf> = self
      .lib_map
      .iter()
      .filter(|(_, entry)| Rc::strong_count(&entry.lib) <= 1)
      .map(|(path, _)| path.clone())
      .collect();
    let cnt = unused_li.len();
    for path in unused_li {
      self.lib_map.remove(&path);
    }
    cnt
  }

  /// Explicitly removes `mod_spec` from this host's library cache.
  ///
  /// Live function closures continue holding their own `Rc<SharedLib>` until dropped;
  /// when no closure remains, the underlying `PgSharedLib` drops and deregisters its
  /// thread-local GUCs and function OIDs.
  pub fn unload_lib(&mut self, mod_spec: &str) -> Result<bool> {
    let path = self.resolve_so_path(mod_spec)?;
    Ok(self.lib_map.remove(&path).is_some())
  }

  /// Releases all C-ABI thread-local state and unreferenced library entries owned by `scope`.
  pub fn unload_scope(&mut self, scope: PluginScope) {
    clear_scope_runtime(scope);
    let mut drop_li = Vec::new();
    for (path, entry) in &mut self.lib_map {
      entry.scope_set.remove(&scope);
      if entry.scope_set.is_empty() && Rc::strong_count(&entry.lib) <= 1 {
        drop_li.push(path.clone());
      }
    }
    for path in drop_li {
      self.lib_map.remove(&path);
    }
  }

  /// Releases all C-ABI thread-local state and unreferenced library entries owned by `(tenant_id, db_id)`.
  pub fn unload_db(&mut self, tenant_id: TenantId, db_id: DatabaseId) {
    let target = PluginScope::new(tenant_id, db_id);
    clear_db_runtime(tenant_id, db_id);
    let mut drop_li = Vec::new();
    for (path, entry) in &mut self.lib_map {
      let remove_li: Vec<PluginScope> = entry
        .scope_set
        .iter()
        .copied()
        .filter(|scope| scope.same_db(target))
        .collect();
      for scope in remove_li {
        entry.scope_set.remove(&scope);
      }
      if entry.scope_set.is_empty() && Rc::strong_count(&entry.lib) <= 1 {
        drop_li.push(path.clone());
      }
    }
    for path in drop_li {
      self.lib_map.remove(&path);
    }
  }

  pub(crate) fn next_lib_seq(&mut self) -> u64 {
    self.access_tick = self.access_tick.saturating_add(1);
    self.access_tick
  }

  /// Evicts cached handles down to `limit`, prioritizing unreferenced (`strong_count == 1`) LRU entries.
  pub(crate) fn evict_excess_lib_li(&mut self, limit: usize) {
    if self.lib_map.len() <= limit {
      return;
    }
    let mut unused_li: Vec<(u64, PathBuf)> = self
      .lib_map
      .iter()
      .filter(|(_, entry)| Rc::strong_count(&entry.lib) <= 1)
      .map(|(path, entry)| (entry.last_used, path.clone()))
      .collect();
    unused_li.sort_by_key(|(seq, _)| *seq);
    for (_, path) in unused_li {
      if self.lib_map.len() <= limit {
        return;
      }
      self.lib_map.remove(&path);
    }
    if self.lib_map.len() <= limit {
      return;
    }
    let excess = self.lib_map.len().saturating_sub(limit);
    let mut live_li: Vec<(u64, PathBuf)> = self
      .lib_map
      .iter()
      .map(|(path, entry)| (entry.last_used, path.clone()))
      .collect();
    live_li.sort_by_key(|(seq, _)| *seq);
    for (_, path) in live_li.into_iter().take(excess) {
      self.lib_map.remove(&path);
    }
  }
}
