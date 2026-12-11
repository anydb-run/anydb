//! Optimistic transaction state and watched-key snapshot versions.
//!
//! A `WATCH` records the current [`ValkeyMeta::version`] of every
//! `(tenant, database, key)` in the scope of the session. `EXEC` re-reads the
//! same versions from one snapshot and aborts when any key was created,
//! replaced, deleted or recreated through expiry by another connection, another
//! core or another compute node. A per-core stamp registry additionally catches
//! same-core writes that do not rewrite the metadata row, and is bumped by
//! foreground writes (`mark_key_changed`) and CDC events (`on_watch_event`).
//! The registry stays a plain `RefCell` map with no lock or atomic on the hot
//! path; every watched scope carries a holder count, so the last `EXEC`,
//! `DISCARD`, `UNWATCH`, `SELECT`, `RESET` or disconnect removes it instead of
//! growing the map forever.
//!
//! [`ValkeyMeta::version`]: anydb_valkey_store::ValkeyMeta

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::KvClient;
use hio::RemoteWake;
use ihash::{HashMap, HashMapExt};

use crate::{error::Result, server::ValkeyServer};

/// Byte length of the tenant and database header of one scope key.
const SCOPE_HEADER: usize = 16;

/// One key observed by `WATCH`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WatchedKey {
  /// Tenant owning the watched key.
  pub tenant_id: TenantId,
  /// Database owning the watched key.
  pub db_id: DatabaseId,
  /// Tenant, database and key bytes that identify the scope.
  pub scope: Vec<u8>,
  /// Raw watched key bytes.
  pub key: Vec<u8>,
  /// Metadata container version at `WATCH` time, or `None` when absent.
  pub version: Option<u64>,
  /// Same-core change stamp at `WATCH` time.
  pub stamp: u64,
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

  /// Records one watched scope with the metadata version observed at `WATCH`.
  pub(crate) fn watch(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    key: &[u8],
    version: Option<u64>,
  ) {
    let scope = scope_key(tenant_id, db_id, key);
    if self.watch_li.iter().any(|watched| watched.scope == scope) {
      return;
    }
    let stamp = self
      .store
      .as_ref()
      .map_or(0, |store| store.borrow_mut().watch(scope.clone()));
    self.watch_li.push(WatchedKey {
      tenant_id,
      db_id,
      scope,
      key: key.to_vec(),
      version,
      stamp,
    });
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
  fn watch(&mut self, scope: Vec<u8>) -> u64 {
    let entry = self.entry.entry(scope).or_default();
    entry.held = entry.held.saturating_add(1);
    entry.version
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

  /// Whether any watched scope moved on this core since it was recorded.
  pub(crate) fn changed(&self, watch_li: &[WatchedKey]) -> bool {
    watch_li.iter().any(|watched| {
      self
        .entry
        .get(&watched.scope)
        .map_or(0, |entry| entry.version)
        != watched.stamp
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

  /// Bumps every watched scope of one logical database.
  ///
  /// `SWAPDB`, `FLUSHDB` and a map invalidation change the physical range
  /// behind every key of the database at once, so no per-key event exists to
  /// wake the watchers. Bumping the whole scope prefix aborts each concurrent
  /// `EXEC` exactly like a rewritten key would.
  pub(crate) fn touch_db(&mut self, tenant_id: TenantId, db_id: DatabaseId) -> usize {
    let mut prefix = Vec::with_capacity(SCOPE_HEADER);
    prefix.extend_from_slice(&tenant_id.get().to_le_bytes());
    prefix.extend_from_slice(&db_id.get().to_le_bytes());
    let mut cnt = 0_usize;
    for (scope, entry) in &mut self.entry {
      if scope.starts_with(&prefix) {
        entry.version = entry.version.saturating_add(1);
        cnt = cnt.saturating_add(1);
      }
    }
    cnt
  }

  /// Bumps every watched scope of one tenant after `FLUSHALL`.
  pub(crate) fn touch_tenant(&mut self, tenant_id: TenantId) -> usize {
    let prefix = tenant_id.get().to_le_bytes();
    let mut cnt = 0_usize;
    for (scope, entry) in &mut self.entry {
      if scope.starts_with(&prefix) {
        entry.version = entry.version.saturating_add(1);
        cnt = cnt.saturating_add(1);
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

impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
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

  /// Reads the metadata container version of every key from one snapshot.
  pub(crate) async fn load_key_version_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    key_li: &[Vec<u8>],
  ) -> Result<Vec<Option<u64>>> {
    // The system tenant owns no Valkey data, so an unauthenticated session
    // observes no metadata version and relies on the per-core stamp only.
    if key_li.is_empty() || tenant_id.get() == 0 {
      return Ok(vec![None; key_li.len()]);
    }
    let store = self.backend.open(tenant_id, db_id)?;
    let view = store.snapshot_view().await?;
    let (meta_li, _) = store.load_meta_view(&view, key_li).await?;
    Ok(
      meta_li
        .into_iter()
        .map(|meta| meta.map(|meta| meta.version))
        .collect(),
    )
  }

  /// Whether any watched metadata version moved since `WATCH`.
  ///
  /// The per-core stamp registry catches same-core writes that do not rewrite
  /// the metadata row; the fresh snapshot catches every change made by another
  /// connection, core or compute node.
  pub(crate) async fn watch_changed(&self, watch_li: &[WatchedKey]) -> Result<bool> {
    if watch_li.is_empty() {
      return Ok(false);
    }
    let local_changed = self.watch.borrow().changed(watch_li);
    if local_changed {
      return Ok(true);
    }
    let mut group: HashMap<(u64, u64), Vec<&WatchedKey>> = HashMap::new();
    for watched in watch_li {
      group
        .entry((watched.tenant_id.get(), watched.db_id.get()))
        .or_default()
        .push(watched);
    }
    for ((tenant_raw, db_raw), watched_li) in group {
      let key_li: Vec<Vec<u8>> = watched_li
        .iter()
        .map(|watched| watched.key.clone())
        .collect();
      let version_li = self
        .load_key_version_li(TenantId::new(tenant_raw), DatabaseId::new(db_raw), &key_li)
        .await?;
      for (watched, version) in watched_li.into_iter().zip(version_li) {
        if watched.version != version {
          return Ok(true);
        }
      }
    }
    Ok(false)
  }
}
