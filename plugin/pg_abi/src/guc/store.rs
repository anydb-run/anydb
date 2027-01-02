//! Thread-local per-scope GUC store and library ownership tracking.

use core::{
  cell::RefCell,
  ffi::{c_char, c_int},
  mem::replace,
  ptr::{copy_nonoverlapping, null_mut},
};
use std::path::{Path, PathBuf};

use anydb_spi_plugin::{PluginGucDef, PluginScope};
use anydb_spi_type::{DatabaseId, TenantId};
use ihash::{HashMap, HashMapExt, HashSet};
use wsieve::WSieve;

use crate::{
  memctx::{MemErr, try_palloc, try_top_host_alloc},
  scope::AbiScope,
};

const DEFAULT_MAX_GUC_SCOPE_CNT: usize = 512;
/// Unit entry weight so `WSieve` bounds resident scopes strictly by entry count.
const SCOPE_ENTRY_WEIGHT: usize = 1;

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
}

pub(super) struct GucStore {
  pub(super) def_map: HashMap<String, GucDefEntry>,
  pub(super) scope_map: WSieve<PluginScope, ScopedGucMap>,
  pub(super) unscoped_map: HashMap<String, String>,
  /// Process-pinned C string buffers keyed by `(canonical_guc_name, value)`.
  /// Buffers are never freed while `.so` modules stay mapped, preventing cross-core UAF.
  pub(super) pinned_str_map: HashMap<(String, String), *mut c_char>,
}

impl GucStore {
  fn new() -> Self {
    Self {
      def_map: HashMap::new(),
      scope_map: WSieve::with_capacity_clamped(DEFAULT_MAX_GUC_SCOPE_CNT),
      unscoped_map: HashMap::new(),
      pinned_str_map: HashMap::new(),
    }
  }

  /// Inserts one scope override map with unit weight.
  ///
  /// `WSieve` reserves room by evicting older entries before admitting a new key, so the
  /// inserted scope always stays resident and the configured capacity is never exceeded.
  fn insert_scope(&mut self, scope: PluginScope, scoped: ScopedGucMap) {
    let _ = self
      .scope_map
      .insert_on_evict(scope, scoped, SCOPE_ENTRY_WEIGHT, |_, _, _| {});
  }

  /// Rebuilds the scope cache at `cap` entries while keeping `keep_scope` resident.
  fn resize_scope_cap(&mut self, cap: usize, keep_scope: Option<PluginScope>) {
    let cap = cap.max(1);
    if cap == self.scope_map.max_entry() {
      return;
    }
    let mut old_map = replace(&mut self.scope_map, WSieve::with_capacity_clamped(cap));
    // `remove_where(|_, _| true)` yields entries newest-first, so reinserting them in
    // reverse keeps the original recency order and evicts the oldest scopes first.
    let mut keep_entry = None;
    for (scope, scoped, _) in old_map.remove_where(|_, _| true).into_iter().rev() {
      if Some(scope) == keep_scope {
        keep_entry = Some((scope, scoped));
        continue;
      }
      self.insert_scope(scope, scoped);
    }
    // Insert the protected scope last so it becomes the newest resident entry.
    if let Some((scope, scoped)) = keep_entry {
      self.insert_scope(scope, scoped);
    }
  }

  pub(super) fn current_val(&self, scope: Option<PluginScope>, key: &str) -> Option<&str> {
    let def_entry = self.def_map.get(key)?;
    let scoped = match scope {
      Some(sc) => self
        .scope_map
        .peek(&sc)
        .and_then(|entry| entry.val_map.get(key))
        .map(String::as_str),
      None => self.unscoped_map.get(key).map(String::as_str),
    };
    Some(scoped.unwrap_or(def_entry.def.default_val.as_ref()))
  }

  pub(super) fn set_scoped_val(&mut self, scope: Option<PluginScope>, key: &str, value: String) {
    match scope {
      Some(sc) => {
        if let Some(entry) = self.scope_map.get_mut(&sc) {
          entry.val_map.insert(key.to_owned(), value);
        } else {
          let mut val_map = HashMap::new();
          val_map.insert(key.to_owned(), value);
          self.insert_scope(sc, ScopedGucMap { val_map });
        }
      }
      None => {
        self.unscoped_map.insert(key.to_owned(), value);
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
    let _ = store.borrow_mut().scope_map.remove(&scope);
  });
}

/// Clears all cached GUC overrides owned by any generation of `(tenant_id, db_id)`.
pub fn clear_db_guc(tenant_id: TenantId, db_id: DatabaseId) {
  let target = PluginScope::new(tenant_id, db_id);
  GUC_STORE.with(|store| {
    let _ = store
      .borrow_mut()
      .scope_map
      .remove_where(|scope, _| scope.same_db(target));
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
    store
      .borrow_mut()
      .resize_scope_cap(cap.max(1), active_scope());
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
    if key_li.is_empty() {
      return;
    }
    let key_set: HashSet<&str> = key_li.iter().map(String::as_str).collect();
    for key in &key_li {
      if let Some(entry) = store.def_map.remove(key)
        && let GucTarget::Str(ptr) = entry.target
        && !ptr.is_null()
      {
        // SAFETY: Clear the extension's C global pointer on deregistration while leaving
        // any pinned buffer alive for concurrent cores holding a prior read.
        unsafe { *ptr = null_mut() };
      }
      store.unscoped_map.remove(key);
    }
    // Trim the dropped GUC names in place, then re-insert the scopes that still hold
    // overrides; scopes left empty are dropped together with their cached values.
    let touched_li = store.scope_map.remove_where(|_, scoped| {
      scoped
        .val_map
        .keys()
        .any(|key| key_set.contains(key.as_str()))
    });
    for (scope, mut scoped, _) in touched_li {
      scoped
        .val_map
        .retain(|key, _| !key_set.contains(key.as_str()));
      if !scoped.val_map.is_empty() {
        store.insert_scope(scope, scoped);
      }
    }
  });
}
