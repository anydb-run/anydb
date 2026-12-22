//! Thread-local per-scope GUC store and library ownership tracking.

use core::{
  cell::RefCell,
  ffi::{c_char, c_int, c_void},
  ptr::copy_nonoverlapping,
};
use std::path::{Path, PathBuf};

use anydb_base::{DatabaseId, OrgId};
use anydb_engine_spi::PluginScope;
use anydb_plugin_spi::PluginGucDef;
use ihash::{HashMap, HashMapExt};

use crate::{
  memctx::{MemErr, pfree, try_palloc, try_top_host_alloc},
  scope::AbiScope,
};

const DEFAULT_MAX_GUC_SCOPE_CNT: usize = 512;

pub(super) enum GucTarget {
  Str(*mut *mut c_char),
  Int(*mut c_int),
  Real(*mut f64),
  Bool(*mut bool),
  Enum(*mut c_int),
}

pub(super) struct GucDefEntry {
  pub(super) def: PluginGucDef,
  pub(super) target: GucTarget,
  pub(super) int_min: i64,
  pub(super) int_max: i64,
  pub(super) real_min: f64,
  pub(super) real_max: f64,
  /// Top-context string buffer installed by this host (never a `.so`-static pointer).
  pub(super) owned_str: *mut c_char,
  /// Library that registered this GUC, so it can be evicted before `dlclose`.
  pub(super) owner: Option<PathBuf>,
}

pub(super) struct ScopedGucMap {
  pub(super) val_map: HashMap<String, String>,
  pub(super) access_seq: u64,
}

pub(super) struct GucStore {
  pub(super) def_map: HashMap<String, GucDefEntry>,
  pub(super) scope_map: HashMap<PluginScope, ScopedGucMap>,
  pub(super) unscoped_map: HashMap<String, String>,
  pub(super) access_tick: u64,
  pub(super) max_scope_cnt: usize,
}

impl GucStore {
  fn new() -> Self {
    Self {
      def_map: HashMap::new(),
      scope_map: HashMap::new(),
      unscoped_map: HashMap::new(),
      access_tick: 0,
      max_scope_cnt: DEFAULT_MAX_GUC_SCOPE_CNT,
    }
  }

  fn next_seq(&mut self) -> u64 {
    self.access_tick = self.access_tick.saturating_add(1);
    self.access_tick
  }

  fn evict_excess_scope_li(&mut self, keep_scope: Option<PluginScope>) {
    if self.scope_map.len() <= self.max_scope_cnt {
      return;
    }
    let excess = self.scope_map.len().saturating_sub(self.max_scope_cnt);
    let mut cand_li: Vec<(u64, PluginScope)> = self
      .scope_map
      .iter()
      .filter(|(scope, _)| Some(**scope) != keep_scope)
      .map(|(scope, entry)| (entry.access_seq, *scope))
      .collect();
    cand_li.sort_by_key(|(seq, _)| *seq);
    for (_, scope) in cand_li.into_iter().take(excess) {
      self.scope_map.remove(&scope);
    }
  }

  pub(super) fn current_val(&self, scope: Option<PluginScope>, key: &str) -> Option<&str> {
    let def_entry = self.def_map.get(key)?;
    let scoped = match scope {
      Some(sc) => self
        .scope_map
        .get(&sc)
        .and_then(|entry| entry.val_map.get(key))
        .map(String::as_str),
      None => self.unscoped_map.get(key).map(String::as_str),
    };
    Some(scoped.unwrap_or(def_entry.def.default_val.as_ref()))
  }

  pub(super) fn set_scoped_val(&mut self, scope: Option<PluginScope>, key: &str, value: String) {
    match scope {
      Some(sc) => {
        let seq = self.next_seq();
        let entry = self.scope_map.entry(sc).or_insert_with(|| ScopedGucMap {
          val_map: HashMap::new(),
          access_seq: seq,
        });
        entry.access_seq = seq;
        entry.val_map.insert(key.to_owned(), value);
        self.evict_excess_scope_li(Some(sc));
      }
      None => {
        self.unscoped_map.insert(key.to_owned(), value);
      }
    }
  }

  pub(super) fn clear_scoped_val(&mut self, scope: Option<PluginScope>, key: &str) {
    match scope {
      Some(sc) => {
        let empty = if let Some(entry) = self.scope_map.get_mut(&sc) {
          entry.val_map.remove(key);
          entry.val_map.is_empty()
        } else {
          false
        };
        if empty {
          self.scope_map.remove(&sc);
        }
      }
      None => {
        self.unscoped_map.remove(key);
      }
    }
  }
}

thread_local! {
  pub(super) static GUC_STORE: RefCell<GucStore> = RefCell::new(GucStore::new());
  pub(super) static CURRENT_LIB: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
}

pub(super) fn active_scope() -> Option<PluginScope> {
  AbiScope::current().map(|scope| scope.plugin)
}

/// Fallible allocation of a host-owned NUL-terminated C string in `TopMemoryContext`.
///
/// Used only for `GucDefEntry::owned_str`, which backs shared `.so` C variables.
///
/// # Safety
/// Must be called from an initialized host thread.
pub(super) unsafe fn try_cstr_in_top_host(value: &str) -> Result<*mut c_char, MemErr> {
  let Some(size) = value.len().checked_add(1) else {
    return Err(MemErr::ProgramLimit("configuration string size overflow"));
  };
  let buf = try_top_host_alloc(size)?.cast::<u8>();
  // SAFETY: `buf` owns `size` writable bytes, one more than `value.len()`.
  unsafe {
    copy_nonoverlapping(value.as_ptr(), buf, value.len());
    *buf.add(value.len()) = 0;
  }
  Ok(buf.cast::<c_char>())
}

/// Fallible allocation of a call-scoped NUL-terminated C string in the active `MemoryContext`.
///
/// # Safety
/// Must be called from an initialized host thread.
pub(super) unsafe fn try_palloc_cstr(value: &str) -> Result<*mut c_char, MemErr> {
  let Some(size) = value.len().checked_add(1) else {
    return Err(MemErr::ProgramLimit("configuration string size overflow"));
  };
  let buf = try_palloc(size)?.cast::<u8>();
  // SAFETY: `buf` owns `size` writable bytes, one more than `value.len()`.
  unsafe {
    copy_nonoverlapping(value.as_ptr(), buf, value.len());
    *buf.add(value.len()) = 0;
  }
  Ok(buf.cast::<c_char>())
}

/// Records which library's `_PG_init` is currently defining GUCs.
pub fn set_current_library(path: &Path) {
  CURRENT_LIB.with(|slot| *slot.borrow_mut() = Some(path.to_path_buf()));
}

/// Clears the active library owner after `_PG_init` returns.
pub fn clear_current_library() {
  CURRENT_LIB.with(|slot| *slot.borrow_mut() = None);
}

/// Clears all cached GUC overrides owned by `scope`.
pub fn clear_scope_guc(scope: PluginScope) {
  GUC_STORE.with(|store| {
    store.borrow_mut().scope_map.remove(&scope);
  });
}

/// Clears all cached GUC overrides owned by any generation of `(org_id, db_id)`.
pub fn clear_db_guc(org_id: OrgId, db_id: DatabaseId) {
  let target = PluginScope::new(org_id, db_id);
  GUC_STORE.with(|store| {
    let mut store = store.borrow_mut();
    let drop_li: Vec<PluginScope> = store
      .scope_map
      .keys()
      .copied()
      .filter(|scope| scope.same_db(target))
      .collect();
    for scope in drop_li {
      store.scope_map.remove(&scope);
    }
  });
}

/// Number of scopes currently retaining overridden ABI GUC values on this worker thread.
#[must_use]
pub fn guc_scope_cnt() -> usize {
  GUC_STORE.with(|store| store.borrow().scope_map.len())
}

/// Configures the maximum number of per-scope GUC override maps retained in `GUC_STORE`.
pub fn set_guc_max_scope_cnt(cap: usize) {
  GUC_STORE.with(|store| {
    let mut store = store.borrow_mut();
    store.max_scope_cnt = cap.max(1);
    store.evict_excess_scope_li(active_scope());
  });
}

/// Evicts every GUC registered by `path` before its `.so` is unmapped by `dlclose`.
pub fn deregister_library(path: &Path) {
  GUC_STORE.with(|store| {
    let mut store = store.borrow_mut();
    let key_li: Vec<String> = store
      .def_map
      .iter()
      .filter(|(_, entry)| entry.owner.as_deref() == Some(path))
      .map(|(key, _)| key.clone())
      .collect();
    for key in &key_li {
      if let Some(entry) = store.def_map.remove(key) {
        // SAFETY: `owned_str` always points into host `TopMemoryContext`, not into the library.
        unsafe {
          if !entry.owned_str.is_null() {
            pfree(entry.owned_str.cast::<c_void>());
          }
        }
      }
      store.unscoped_map.remove(key);
    }
    let mut empty_scope_li = Vec::new();
    for (scope, scoped) in &mut store.scope_map {
      for key in &key_li {
        scoped.val_map.remove(key);
      }
      if scoped.val_map.is_empty() {
        empty_scope_li.push(*scope);
      }
    }
    for scope in empty_scope_li {
      store.scope_map.remove(&scope);
    }
  });
}
