//! Optimistic transaction state and watched-key snapshot stamps.
//!
//! A `WATCH` records the current stamp of every `(tenant, database, key)` in
//! the scope of the session. The stamp registry is bumped by foreground writes
//! (`mark_key_changed`) and by cross-node CDC events (`on_watch_event`), so
//! `EXEC` detects any change, deletion or recreation between `WATCH` and the
//! commit. The registry belongs to one worker core and stays a plain
//! `RefCell` map, with no lock or atomic on the hot path. Every watched scope
//! carries a holder count, so the last `EXEC`, `DISCARD`, `UNWATCH`, `SELECT`,
//! `RESET` or disconnect removes it instead of growing the map forever.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::KvClient;
use ihash::HashMap;

use crate::server::ValkeyServer;

/// Byte length of the tenant and database header of one scope key.
const SCOPE_HEADER: usize = 16;

/// One key observed by `WATCH`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WatchedKey {
  /// Tenant, database and key bytes that identify the scope.
  pub scope: Vec<u8>,
  /// Stamp observed when `WATCH` ran.
  pub version: u64,
}

/// Stamp and holder count of one watched scope.
#[derive(Debug, Default)]
struct WatchEntry {
  /// Monotonic change counter.
  version: u64,
  /// Number of sessions currently watching the scope.
  held: u32,
}

/// Multi/exec queue and watch set of one session.
#[derive(Debug, Default)]
pub struct TxnState {
  /// Whether a queued command failed to compile.
  pub(crate) dirty: bool,
  /// Commands accepted by `MULTI` and waiting for `EXEC`.
  pub(crate) queue_li: Vec<Vec<Vec<u8>>>,
  /// Keys observed by `WATCH`.
  pub(crate) watch_li: Vec<WatchedKey>,
  /// Stamp registry of the owning worker core.
  store: Option<Rc<RefCell<WatchStore>>>,
}

impl TxnState {
  /// Builds an empty transaction state.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Binds the per-core stamp registry.
  pub(crate) fn attach_store(&mut self, store: &Rc<RefCell<WatchStore>>) {
    self.store = Some(Rc::clone(store));
  }

  /// Whether the session holds at least one watched key.
  #[must_use]
  pub fn has_watch(&self) -> bool {
    !self.watch_li.is_empty()
  }

  /// Records one watched scope when it is not held yet.
  pub(crate) fn watch(&mut self, tenant_id: TenantId, db_id: DatabaseId, key: &[u8]) {
    let scope = scope_key(tenant_id, db_id, key);
    if self.watch_li.iter().any(|watched| watched.scope == scope) {
      return;
    }
    let Some(store) = &self.store else {
      return;
    };
    let watched = store.borrow_mut().watch(scope);
    self.watch_li.push(watched);
  }

  /// Drops every watched scope and releases its registry entry.
  pub(crate) fn release_watch(&mut self) {
    if let Some(store) = &self.store {
      store.borrow_mut().release(&self.watch_li);
    }
    self.watch_li.clear();
  }

  /// Clears the transaction queue, the dirty flag and the watch set.
  pub(crate) fn clear(&mut self) {
    self.dirty = false;
    self.queue_li.clear();
    self.release_watch();
  }
}

impl Drop for TxnState {
  fn drop(&mut self) {
    self.release_watch();
  }
}

/// Per-core registry of watched-key stamps.
#[derive(Debug, Default)]
pub(crate) struct WatchStore {
  entry: HashMap<Vec<u8>, WatchEntry>,
}

impl WatchStore {
  /// Builds an empty stamp registry.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Records one holder of a scope and returns its current stamp.
  fn watch(&mut self, scope: Vec<u8>) -> WatchedKey {
    let entry = self.entry.entry(scope.clone()).or_default();
    entry.held = entry.held.saturating_add(1);
    WatchedKey {
      scope,
      version: entry.version,
    }
  }

  /// Releases the holders of every scope in `watch_li`.
  fn release(&mut self, watch_li: &[WatchedKey]) {
    for watched in watch_li {
      let Some(entry) = self.entry.get_mut(&watched.scope) else {
        continue;
      };
      entry.held = entry.held.saturating_sub(1);
      if entry.held == 0 {
        self.entry.remove(&watched.scope);
      }
    }
  }

  /// Whether any watched scope moved since it was recorded.
  pub(crate) fn changed(&self, watch_li: &[WatchedKey]) -> bool {
    watch_li.iter().any(|watched| {
      self
        .entry
        .get(&watched.scope)
        .map_or(0, |entry| entry.version)
        != watched.version
    })
  }

  /// Bumps one watched scope and returns the new stamp.
  ///
  /// A write to a key nobody watches leaves no registry entry, so the map only
  /// holds the scopes of live `WATCH` holders.
  pub(crate) fn touch(&mut self, tenant_id: TenantId, db_id: DatabaseId, key: &[u8]) -> u64 {
    let scope = scope_key(tenant_id, db_id, key);
    let Some(entry) = self.entry.get_mut(&scope) else {
      return 0;
    };
    entry.version = entry.version.saturating_add(1);
    entry.version
  }

  /// Bumps every watched scope of one tenant whose key bytes equal `key`.
  ///
  /// The tenant header of the scope key keeps an event of one tenant from
  /// aborting a transaction watching the same key bytes in another tenant.
  pub(crate) fn touch_event(&mut self, tenant_id: TenantId, key: &[u8]) -> usize {
    let tenant_byte = tenant_id.get().to_le_bytes();
    let mut cnt = 0;
    for (scope, entry) in &mut self.entry {
      if scope.starts_with(&tenant_byte) && scope.get(SCOPE_HEADER..) == Some(key) {
        entry.version = entry.version.saturating_add(1);
        cnt += 1;
      }
    }
    cnt
  }

  /// Current stamp of one scope.
  fn version(&self, scope: &[u8]) -> u64 {
    self.entry.get(scope).map_or(0, |entry| entry.version)
  }
}

/// Builds the tenant and database scoped key of one watched entry.
fn scope_key(tenant_id: TenantId, db_id: DatabaseId, key: &[u8]) -> Vec<u8> {
  let mut scope = Vec::with_capacity(SCOPE_HEADER + key.len());
  scope.extend_from_slice(&tenant_id.get().to_le_bytes());
  scope.extend_from_slice(&db_id.get().to_le_bytes());
  scope.extend_from_slice(key);
  scope
}

impl<B: KvClient> ValkeyServer<B> {
  /// Current stamp of one tenant, database and key.
  #[must_use]
  pub fn watch_version(&self, tenant_id: u64, db_id: u64, key: &[u8]) -> u64 {
    let scope = scope_key(TenantId::new(tenant_id), DatabaseId::new(db_id), key);
    self.watch.borrow().version(&scope)
  }

  /// Records one foreground write and returns the new stamp.
  pub fn mark_key_changed(&self, tenant_id: u64, db_id: u64, key: &[u8]) -> u64 {
    self
      .watch
      .borrow_mut()
      .touch(TenantId::new(tenant_id), DatabaseId::new(db_id), key)
  }
}
