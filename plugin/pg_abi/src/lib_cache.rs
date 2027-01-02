//! Bounded shared-library handle cache, reference-count tracking, and scope unload hooks.

use std::{
  collections::VecDeque,
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_spi_plugin::PluginScope;
use anydb_spi_type::{DatabaseId, TenantId};
use ihash::{HashMap, HashSet};

use crate::{
  PgAbiHost, clear_db_guc, clear_db_mem, clear_scope_guc, clear_scope_mem, deregister_db_fn_li,
  deregister_scope_fn_li, error::Result, loader::PgSharedLib as SharedLib,
  reset_pending_error_for_db, reset_pending_error_for_scope,
};

/// Default cap on cached shared-library handles retained in [`PgAbiHost::lib_map`].
pub(crate) const DEFAULT_MAX_LIB_CNT: usize = 64;

/// Clears all thread-local C-ABI state (GUCs, fmgr OIDs, memory contexts, pending errors) for `scope`.
pub fn clear_scope_runtime(scope: PluginScope) {
  clear_scope_guc(scope);
  let _ = deregister_scope_fn_li(scope);
  clear_scope_mem(scope);
  reset_pending_error_for_scope(scope);
}

/// Clears all thread-local C-ABI state for every generation of `(tenant_id, db_id)`.
pub fn clear_db_runtime(tenant_id: TenantId, db_id: DatabaseId) {
  clear_db_guc(tenant_id, db_id);
  let _ = deregister_db_fn_li(tenant_id, db_id);
  clear_db_mem(tenant_id, db_id);
  reset_pending_error_for_db(tenant_id, db_id);
}

pub(crate) struct LibCacheEntry {
  pub(crate) lib: Rc<SharedLib>,
  pub(crate) scope_set: HashSet<PluginScope>,
  pub(crate) last_used: u64,
}

/// Bounded recency index split into unreferenced and live tiers.
///
/// Entries start optimistic as unreferenced. An eviction pass checks
/// `Rc::strong_count` when popping from the front of the unreferenced queue
/// and promotes still-referenced entries to the live queue, so referenced
/// handles never block eviction of unreferenced ones.
#[derive(Default)]
pub(crate) struct LibOrder {
  unused_li: VecDeque<(PathBuf, u64)>,
  live_li: VecDeque<(PathBuf, u64)>,
}

impl LibOrder {
  fn touch(
    &mut self,
    path: &Path,
    seq: u64,
    lib_map: &HashMap<PathBuf, LibCacheEntry>,
    max_cnt: usize,
  ) {
    self.unused_li.push_back((path.to_path_buf(), seq));
    let limit = max_cnt.saturating_mul(2).max(16);
    if self.unused_li.len().saturating_add(self.live_li.len()) > limit {
      self.compact(lib_map);
    }
  }

  fn compact(&mut self, lib_map: &HashMap<PathBuf, LibCacheEntry>) {
    self.unused_li.retain(|(path, seq)| {
      lib_map
        .get(path)
        .is_some_and(|entry| entry.last_used == *seq)
    });
    self.live_li.retain(|(path, seq)| {
      lib_map
        .get(path)
        .is_some_and(|entry| entry.last_used == *seq)
    });
  }

  fn pop_unused(&mut self) -> Option<(PathBuf, u64)> {
    self.unused_li.pop_front()
  }

  fn push_live(&mut self, path: PathBuf, seq: u64) {
    self.live_li.push_back((path, seq));
  }

  fn pop_live(&mut self) -> Option<(PathBuf, u64)> {
    self.live_li.pop_front()
  }
}

impl PgAbiHost {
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

  pub(crate) fn record_lib_use(&mut self, path: &Path, seq: u64) {
    let max_cnt = self.max_lib_cnt;
    let Self {
      lib_order, lib_map, ..
    } = self;
    lib_order.touch(path, seq, lib_map, max_cnt);
  }

  /// Evicts unreferenced (`strong_count <= 1`) cached handles down to `limit`.
  ///
  /// Active entries (`strong_count > 1`) are never force-evicted while live closures
  /// still hold `Rc<SharedLib>` handles, preventing premature GUC/OID deregistration.
  pub(crate) fn evict_excess_lib_li(&mut self, limit: usize) {
    if self.lib_map.len() <= limit {
      return;
    }
    self.lib_order.compact(&self.lib_map);
    while self.lib_map.len() > limit {
      let Some((path, seq)) = self.lib_order.pop_unused() else {
        break;
      };
      let (stale, unused) = {
        let Some(entry) = self.lib_map.get(&path) else {
          continue;
        };
        (entry.last_used != seq, Rc::strong_count(&entry.lib) <= 1)
      };
      if stale {
        continue;
      }
      if unused {
        self.lib_map.remove(&path);
      } else {
        self.lib_order.push_live(path, seq);
      }
    }
    let live_passes = self.lib_order.live_li.len();
    for _ in 0..live_passes {
      if self.lib_map.len() <= limit {
        break;
      }
      let Some((path, seq)) = self.lib_order.pop_live() else {
        break;
      };
      let (stale, unused) = {
        let Some(entry) = self.lib_map.get(&path) else {
          continue;
        };
        (entry.last_used != seq, Rc::strong_count(&entry.lib) <= 1)
      };
      if stale {
        continue;
      }
      if unused {
        self.lib_map.remove(&path);
      } else {
        self.lib_order.push_live(path, seq);
      }
    }
    self.lib_order.compact(&self.lib_map);
  }
}
