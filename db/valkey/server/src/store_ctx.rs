//! Command context binding one data command to its backend and session state.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::KvClient;
use anydb_valkey_queue::{Result as QueueResult, ValkeyQueue};
use anydb_valkey_store::{Result as StoreResult, ValkeyStore};

use crate::{
  acl::AclPolicy,
  backend::{JsonHandle, PhysKey, QueueHandle, SearchHandle, StoreKey, ValkeyBackend},
  search_hook::SearchHook,
  txn::WatchStore,
};

/// Store backend, tenant and logical database of one command.
///
/// Grouping the three routing facts keeps every data command signature within
/// the argument bound and makes the backend handoff uniform.
pub(crate) struct StoreCtx<'a, B: KvClient + 'static> {
  /// Storage backend of the owning worker core.
  pub(crate) backend: &'a ValkeyBackend<B>,
  /// Tenant owning the accessed keys.
  pub(crate) tenant_id: TenantId,
  /// Selected logical database.
  pub(crate) db_id: DatabaseId,
  /// ACL policy of the issuing session.
  pub(crate) policy: &'a AclPolicy,
  /// Per-core watched-key stamp registry of the issuing server.
  pub(crate) watch: &'a Rc<RefCell<WatchStore>>,
  /// Net logical payload bytes written by this command.
  logical_byte: Cell<i64>,
  /// Destination database a cross-database command reaches explicitly.
  ///
  /// `MOVE` and `COPY ... DB` resolve a second physical range. A rotation of
  /// that range must be refreshed by the same retry that refreshes the source,
  /// so the command records it here before the first map resolution.
  aux_db: Cell<Option<DatabaseId>>,
}

impl<'a, B: KvClient + 'static> StoreCtx<'a, B> {
  /// Binds one command to its backend, tenant, logical database and ACL policy.
  #[inline]
  pub(crate) const fn new(
    backend: &'a ValkeyBackend<B>,
    tenant_id: TenantId,
    db_id: DatabaseId,
    policy: &'a AclPolicy,
    watch: &'a Rc<RefCell<WatchStore>>,
  ) -> Self {
    Self {
      backend,
      tenant_id,
      db_id,
      policy,
      watch,
      logical_byte: Cell::new(0),
      aux_db: Cell::new(None),
    }
  }

  /// Records the destination database of a cross-database command.
  #[inline]
  pub(crate) fn set_aux_db(&self, db_id: DatabaseId) {
    self.aux_db.set(Some(db_id));
  }

  /// Destination database reached by this command, if any.
  #[inline]
  pub(crate) fn aux_db(&self) -> Option<DatabaseId> {
    self.aux_db.get()
  }

  /// Drops every cached binding of this command and resolves it again.
  ///
  /// A rejected write that raced a rotation is all-or-nothing, so the retry
  /// re-reads the source map row and the explicit destination one. Refreshing
  /// both is what keeps a `MOVE`/`COPY ... DB` retry from reusing a stale
  /// target entry four times in a row.
  pub(crate) async fn refresh_epoch(&self, is_write: bool) -> StoreResult<()> {
    self.backend.invalidate_db(self.tenant_id, self.db_id);
    self
      .backend
      .ensure_db(self.tenant_id, self.db_id, is_write)
      .await?;
    let aux = self.aux_db();
    if let Some(aux) = aux
      && aux != self.db_id
    {
      self.backend.invalidate_db(self.tenant_id, aux);
      self.backend.ensure_db(self.tenant_id, aux, true).await?;
    }
    Ok(())
  }

  /// Aborts every watch of one logical database after a rotation.
  pub(crate) fn touch_watch_db(&self, db_id: DatabaseId) {
    self.watch.borrow_mut().touch_db(self.tenant_id, db_id);
  }

  /// Aborts every watch of the tenant after `FLUSHALL`.
  pub(crate) fn touch_watch_tenant(&self) {
    self.watch.borrow_mut().touch_tenant(self.tenant_id);
  }

  /// Opens the long-lived store of this command.
  #[inline]
  pub(crate) fn open(&self) -> StoreResult<Rc<ValkeyStore<B>>> {
    self.backend.open(self.tenant_id, self.db_id)
  }

  /// Opens the long-lived queue engine of this command.
  #[inline]
  pub(crate) fn open_queue(&self) -> QueueResult<Rc<ValkeyQueue<B>>> {
    self.backend.open_queue(self.tenant_id, self.db_id)
  }

  /// Accumulates one signed logical payload byte change.
  #[inline]
  pub(crate) fn add_logical(&self, delta: i64) {
    self
      .logical_byte
      .set(self.logical_byte.get().saturating_add(delta));
  }

  /// Opens the long-lived JSON engine of this command.
  #[inline]
  pub(crate) fn open_json(&self) -> StoreResult<JsonHandle<B>> {
    self.backend.open_json(self.tenant_id, self.db_id)
  }

  /// Opens the long-lived search engine of this command.
  #[inline]
  pub(crate) fn open_search(&self) -> SearchHandle<B> {
    self.backend.open_search(self.tenant_id, self.db_id)
  }

  /// Opens the secondary-index hook of the selected database.
  #[inline]
  pub(crate) fn search_hook(&self) -> StoreResult<SearchHook<B>> {
    self.search_hook_db(self.db_id)
  }

  /// Opens the secondary-index hook of one explicit database.
  pub(crate) fn search_hook_db(&self, db_id: DatabaseId) -> StoreResult<SearchHook<B>> {
    Ok(SearchHook::new(
      self.backend.open(self.tenant_id, db_id)?,
      self.backend.open_search(self.tenant_id, db_id),
    ))
  }

  /// Accumulates one payload write.
  #[inline]
  pub(crate) fn add_written(&self, byte: usize) {
    self.add_logical(i64::try_from(byte).unwrap_or(i64::MAX));
  }

  /// Accumulates one payload removal.
  #[inline]
  pub(crate) fn add_removed(&self, byte: usize) {
    self.add_logical(i64::try_from(byte).unwrap_or(i64::MAX).saturating_neg());
  }

  /// Takes the accumulated logical byte change of this command.
  #[inline]
  pub(crate) fn take_logical(&self) -> i64 {
    self.logical_byte.replace(0)
  }

  /// Registers one blocked client and pins its queue until the guard drops.
  ///
  /// Pinning keeps the queue in the backend even if the bounded LRU needs its
  /// slot, so a parked waiter is never orphaned by an unrelated insert.
  #[inline]
  pub(crate) fn block_guard_queue(&self, queue: &QueueHandle<B>) -> BlockedGuard<'_, B> {
    self.backend.block_guard_queue(queue)
  }
}

/// Keeps the blocked-client counter and queue pin of one backend balanced.
///
/// The guard remembers both the logical scope a front-end command looked the
/// queue up by and the physical scope the engine is bound to, so a rotation
/// that moves the logical database never leaves a stale pin behind.
pub(crate) struct BlockedGuard<'a, B: KvClient + 'static> {
  pub(crate) backend: &'a ValkeyBackend<B>,
  pub(crate) logical_key: StoreKey,
  pub(crate) phys_key: PhysKey,
}

impl<B: KvClient + 'static> Drop for BlockedGuard<'_, B> {
  fn drop(&mut self) {
    self
      .backend
      .blocked_client
      .set(self.backend.blocked_client.get().saturating_sub(1));
    self
      .backend
      .unpin_blocked_queue(self.logical_key, self.phys_key);
  }
}
