//! Core storage cache, database map resolution and active read watermark
//! shared across commands without PD GC parameter proliferation.

use core::{
  cell::{Cell, RefCell},
  hash::Hash,
};
use std::{rc::Rc, time::Instant};

use anydb_base::{BoundedLru, DatabaseId, TenantId, TimeoutBudget};
use anydb_kv::{GetReq, KvClient, ReadMode};
use anydb_valkey_json::JsonEngine;
use anydb_valkey_queue::{
  KeyWakeHandle, KeyWakeInbox, QueueCfg, Result as QueueResult, ValkeyQueue,
};
use anydb_valkey_search::{SEARCH_META_VERSION, SearchEngine};
use anydb_valkey_store::{
  ActiveReadTracker, DbMapCache, DbMapEntry, PhysDb, ReadTsGuard, Result as StoreResult,
  STRING_CHUNK_BYTES, ValkeyKeyspace, ValkeyStore, db_map_decode, db_map_key,
};
use ihash::{HashMap, HashMapExt};

use crate::{
  command_key_meta::KeyAccess, json_store::JsonStore, store_ctx::BlockedGuard,
  wake::pump_queue_wake,
};

/// Key of one cached store: tenant and logical database.
pub(crate) type StoreKey = (TenantId, DatabaseId);

/// Physical scope of one blocked queue: tenant and resolved physical database.
pub(crate) type PhysKey = (TenantId, PhysDb);

/// Shared handle of one cached store.
type StoreHandle<B> = Rc<ValkeyStore<B>>;

/// Cached stores one worker core keeps before the least recently used is dropped.
const STORE_CACHE_CAP: usize = 256;

/// Cached queue engines one worker core keeps before the least recently used is dropped.
const QUEUE_CACHE_CAP: usize = 256;

/// Cached JSON engines one worker core keeps before the least recently used is dropped.
const JSON_CACHE_CAP: usize = 256;

/// Cached search engines one worker core keeps before the least recently used is dropped.
const SEARCH_CACHE_CAP: usize = 256;

/// Shared handle of one cached queue engine.
pub(crate) type QueueHandle<B> = Rc<ValkeyQueue<B>>;

/// One pinned queue and its explicit blocked-client pin count.
pub(crate) type BlockedQueueSlot<B> = (QueueHandle<B>, usize);

/// Per-core map of queues pinned by at least one blocked consumer, keyed by
/// the logical database a front-end command selected.
type BlockedQueueMap<B> = HashMap<StoreKey, BlockedQueueSlot<B>>;

/// Reverse index of the pinned queues keyed by their physical scope.
///
/// A CDC metadata row only names the tenant and physical database, never the
/// logical one, so the reverse index is what lets a cross-node wake reach the
/// queue serving a rotated database.
type PhysQueueMap<B> = HashMap<PhysKey, BlockedQueueSlot<B>>;

/// Shared handle of one cached JSON engine.
pub(crate) type JsonHandle<B> = Rc<JsonEngine<JsonStore<B>>>;

/// Shared handle of one cached search engine.
pub(crate) type SearchHandle<B> = Rc<SearchEngine<B>>;

/// Adds one pin of `queue` under `key`, preserving an existing count.
fn increment_slot<K, B>(map: &mut HashMap<K, BlockedQueueSlot<B>>, key: K, queue: &QueueHandle<B>)
where
  K: Hash + Eq,
  B: KvClient + 'static,
{
  match map.get_mut(&key) {
    Some((_, cnt)) => {
      *cnt = cnt.saturating_add(1);
    }
    None => {
      map.insert(key, (Rc::clone(queue), 1));
    }
  }
}

/// Releases one pin under `key`, removing the slot once no holder remains.
///
/// The pin belongs to the exact engine that took it: a rotation replaces the
/// slot with a fresh engine under the same logical key, so a retired waiter
/// must not decrement the new engine's pin.
fn decrement_slot<K, B>(map: &mut HashMap<K, BlockedQueueSlot<B>>, key: K, queue: &QueueHandle<B>)
where
  K: Hash + Eq,
  B: KvClient + 'static,
{
  let Some((held, cnt)) = map.get_mut(&key) else {
    return;
  };
  if !Rc::ptr_eq(held, queue) {
    return;
  }
  *cnt = cnt.saturating_sub(1);
  if *cnt == 0 {
    map.remove(&key);
  }
}

/// Key-value caches and session coordination state independent of PD GC handle.
#[doc(hidden)]
pub struct ValkeyCoreBackend<B: KvClient + 'static> {
  pub(crate) client: B,
  pub(crate) keyspace: ValkeyKeyspace,
  /// Shared local active-read watermark tracker across stores and outbound cursors.
  pub(crate) active_read: Rc<ActiveReadTracker>,
  pub(crate) db_map: DbMapCache,
  pub(crate) max_databases: u64,
  pub(crate) store_map: BoundedLru<StoreKey, StoreHandle<B>>,
  pub(crate) queue_map: BoundedLru<StoreKey, QueueHandle<B>>,
  pub(crate) blocked_queue_map: RefCell<BlockedQueueMap<B>>,
  pub(crate) blocked_phys_map: RefCell<PhysQueueMap<B>>,
  pub(crate) json_map: BoundedLru<StoreKey, JsonHandle<B>>,
  pub(crate) search_map: BoundedLru<StoreKey, SearchHandle<B>>,
  pub(crate) inline_max_byte: usize,
  pub(crate) wake_inbox: Option<Rc<KeyWakeInbox>>,
  pub(crate) wake_fanout: Vec<KeyWakeHandle>,
  pub(crate) blocked_client: Cell<usize>,
  pub(crate) key_access: RefCell<KeyAccess>,
}

impl<B: KvClient + 'static> ValkeyCoreBackend<B> {
  /// Builds one unparameterised core backend container.
  #[must_use]
  pub(crate) fn new(client: B, keyspace: ValkeyKeyspace, inline_max_byte: usize) -> Self {
    Self {
      client,
      keyspace,
      active_read: Rc::new(ActiveReadTracker::new()),
      db_map: DbMapCache::new(),
      max_databases: 0,
      store_map: BoundedLru::with_const_cap::<STORE_CACHE_CAP>(),
      queue_map: BoundedLru::with_const_cap::<QUEUE_CACHE_CAP>(),
      blocked_queue_map: RefCell::new(HashMap::new()),
      blocked_phys_map: RefCell::new(HashMap::new()),
      json_map: BoundedLru::with_const_cap::<JSON_CACHE_CAP>(),
      search_map: BoundedLru::with_const_cap::<SEARCH_CACHE_CAP>(),
      inline_max_byte,
      wake_inbox: None,
      wake_fanout: Vec::new(),
      blocked_client: Cell::new(0),
      key_access: RefCell::new(KeyAccess::new()),
    }
  }

  /// Keyspace codec shared by every engine of this backend.
  #[inline]
  #[must_use]
  pub(crate) const fn keyspace(&self) -> &ValkeyKeyspace {
    &self.keyspace
  }

  /// Minimum timestamp pinned by an active local reader on this core, if any.
  #[inline]
  #[must_use]
  pub fn active_read_floor(&self) -> Option<u64> {
    self.active_read.floor()
  }

  /// Pins a local active read timestamp until the returned guard drops.
  #[inline]
  #[must_use]
  pub fn pin_active_read(&self, start_ts: u64) -> Option<ReadTsGuard> {
    self.active_read.pin(start_ts)
  }

  /// Dispatches every queued cross-core notification to every pinned queue.
  pub fn pump_queue_wake(&self) -> usize {
    pump_queue_wake(self)
  }

  /// Borrows the underlying key-value client.
  #[inline]
  pub(crate) fn client(&self) -> &B {
    &self.client
  }

  /// Builds an engine bound directly to one physical database.
  pub(crate) fn physical_store(
    &self,
    tenant_id: TenantId,
    phys_db: PhysDb,
  ) -> StoreResult<StoreHandle<B>> {
    Ok(Rc::new(
      ValkeyStore::new(
        self.client.clone(),
        self.keyspace.clone(),
        tenant_id,
        phys_db.database(),
      )?
      .with_db_map(DbMapEntry {
        phys: phys_db,
        db_epoch: 0,
      })
      .with_inline_max_byte(self.inline_max_byte)
      .with_active_read(Rc::clone(&self.active_read)),
    ))
  }

  /// Configured upper bound of the logical database space, or zero.
  #[inline]
  #[must_use]
  pub fn max_databases(&self) -> u64 {
    self.max_databases
  }

  /// Whether one logical database identifier is inside the configured bound.
  #[inline]
  #[must_use]
  pub fn db_in_range(&self, db_id: u64) -> bool {
    self.max_databases == 0 || db_id < self.max_databases
  }

  /// Resolves the physical database of one logical database and refreshes the cache.
  pub(crate) async fn ensure_db(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    record: bool,
  ) -> StoreResult<DbMapEntry> {
    let entry = self
      .db_map
      .resolve(&self.client, &self.keyspace, tenant_id, db_id.get(), record)
      .await?;
    let phys = entry.phys;
    let key = (tenant_id, db_id);
    let stale = self
      .store_map
      .peek(&key)
      .is_some_and(|store| store.phys_db() != phys || store.db_epoch() != entry.db_epoch)
      || self
        .queue_map
        .peek(&key)
        .is_some_and(|queue| queue.phys_db() != phys || queue.db_epoch() != entry.db_epoch)
      || self
        .search_map
        .peek(&key)
        .is_some_and(|engine| engine.phys_db() != phys || engine.db_epoch() != entry.db_epoch);
    if stale {
      self.release_blocked_key(key);
      self.evict_db(tenant_id, db_id);
    }
    Ok(entry)
  }

  /// Reads the latest `SYS_VALKEY_DB_MAP` row of one logical database directly
  /// from TiKV, bypassing the per-core cache.
  pub(crate) async fn load_db_entry(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> StoreResult<DbMapEntry> {
    let key = db_map_key(tenant_id, db_id.get());
    self.keyspace.guard_db_map_key(tenant_id, &key)?;
    let ts = self.client.tso().await?;
    let raw = self
      .client
      .get(GetReq {
        key_li: vec![key],
        ts,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?
      .pop()
      .flatten();
    db_map_decode(db_id.get(), raw.as_deref())
  }

  /// Drops every cached engine and the map entry of one logical database.
  pub(crate) fn invalidate_db(&self, tenant_id: TenantId, db_id: DatabaseId) {
    self.db_map.remove(tenant_id, db_id.get());
    self.release_blocked_key((tenant_id, db_id));
    self.evict_db(tenant_id, db_id);
  }

  /// Drops every cached engine and map entry of one tenant after `FLUSHALL`.
  pub(crate) fn invalidate_tenant(&self, tenant_id: TenantId) {
    self.db_map.remove_tenant(tenant_id);
    let key_li: Vec<StoreKey> = self
      .blocked_queue_map
      .borrow()
      .keys()
      .filter(|(tenant, _)| *tenant == tenant_id)
      .copied()
      .collect();
    for key in key_li {
      self.release_blocked_key(key);
    }
    self.evict_tenant(tenant_id);
  }

  /// Drops every cached map entry and engine after a CDC feed reconnect.
  pub(crate) fn clear_all_cached(&self) {
    let wake_li: Vec<QueueHandle<B>> = self
      .blocked_queue_map
      .borrow()
      .values()
      .map(|(queue, _)| Rc::clone(queue))
      .collect();
    for queue in wake_li {
      queue.mark_binding_stale();
      let _ = queue.wake_all_blocked();
    }
    self.db_map.clear();
    self.store_map.clear();
    self.queue_map.clear();
    self.json_map.clear();
    self.search_map.clear();
    self.blocked_queue_map.borrow_mut().clear();
    self.blocked_phys_map.borrow_mut().clear();
  }

  /// Wakes and unpins one logical blocked queue, if any.
  fn release_blocked_key(&self, key: StoreKey) {
    let slot = self.blocked_queue_map.borrow_mut().remove(&key);
    let Some((queue, _)) = slot else {
      return;
    };
    self
      .blocked_phys_map
      .borrow_mut()
      .remove(&(queue.tenant_id(), queue.phys_db()));
    queue.mark_binding_stale();
    let _ = queue.wake_all_blocked();
  }

  /// Returns the long-lived [`ValkeyStore`] of `(tenant_id, db_id)`.
  pub(crate) fn open(&self, tenant_id: TenantId, db_id: DatabaseId) -> StoreResult<StoreHandle<B>> {
    if let Some(store) = self.store_map.get(&(tenant_id, db_id)) {
      return Ok(store);
    }
    let entry = self
      .db_map
      .get(tenant_id, db_id.get())
      .unwrap_or_else(|| DbMapEntry::identity(db_id.get()));
    let store = Rc::new(
      ValkeyStore::new(self.client.clone(), self.keyspace.clone(), tenant_id, db_id)?
        .with_db_map(entry)
        .with_inline_max_byte(self.inline_max_byte)
        .with_active_read(Rc::clone(&self.active_read)),
    );
    drop(self.store_map.insert((tenant_id, db_id), Rc::clone(&store)));
    Ok(store)
  }

  /// Returns the long-lived [`ValkeyQueue`] of `(tenant_id, db_id)`.
  pub(crate) fn open_queue(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> QueueResult<Rc<ValkeyQueue<B>>> {
    let key = (tenant_id, db_id);
    if let Some((queue, _)) = self.blocked_queue_map.borrow().get(&key) {
      return Ok(Rc::clone(queue));
    }
    if let Some(queue) = self.queue_map.get(&key) {
      return Ok(queue);
    }
    let cfg = QueueCfg {
      inline_max_bytes: self.inline_max_byte.clamp(1, STRING_CHUNK_BYTES),
      ..QueueCfg::default()
    };
    let entry = self
      .db_map
      .get(tenant_id, db_id.get())
      .unwrap_or_else(|| DbMapEntry::identity(db_id.get()));
    let mut queue = ValkeyQueue::new(
      self.client.clone(),
      self.keyspace.clone(),
      tenant_id,
      db_id,
      cfg,
    )?
    .with_db_map(entry);
    if let Some(inbox) = &self.wake_inbox {
      queue = queue.with_wake_inbox(Rc::clone(inbox));
    }
    if !self.wake_fanout.is_empty() {
      queue = queue.with_wake_fanout(self.wake_fanout.clone());
    }
    let queue = Rc::new(queue);
    drop(self.queue_map.insert(key, Rc::clone(&queue)));
    Ok(queue)
  }

  /// Returns the cached queue of `(tenant_id, db_id)` without creating or evicting anything.
  #[must_use]
  pub fn get_cached_queue(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Option<Rc<ValkeyQueue<B>>> {
    let key = (tenant_id, db_id);
    if let Some((queue, _)) = self.blocked_queue_map.borrow().get(&key) {
      return Some(Rc::clone(queue));
    }
    self.queue_map.peek(&key)
  }

  /// Returns the cached queue pinned for one physical scope.
  #[must_use]
  pub fn get_cached_queue_phys(
    &self,
    tenant_id: TenantId,
    phys_db: PhysDb,
  ) -> Option<Rc<ValkeyQueue<B>>> {
    self
      .blocked_phys_map
      .borrow()
      .get(&(tenant_id, phys_db))
      .map(|(queue, _)| Rc::clone(queue))
  }

  /// Pins one queue while a consumer blocks on it.
  pub(crate) fn pin_blocked_queue(&self, key: StoreKey, queue: &QueueHandle<B>) {
    let phys_key = (queue.tenant_id(), queue.phys_db());
    increment_slot(&mut self.blocked_queue_map.borrow_mut(), key, queue);
    increment_slot(&mut self.blocked_phys_map.borrow_mut(), phys_key, queue);
  }

  /// Releases one pin of a blocked queue, dropping it once the count is zero.
  pub(crate) fn unpin_blocked_queue(
    &self,
    key: StoreKey,
    phys_key: PhysKey,
    queue: &QueueHandle<B>,
  ) {
    decrement_slot(&mut self.blocked_queue_map.borrow_mut(), key, queue);
    decrement_slot(&mut self.blocked_phys_map.borrow_mut(), phys_key, queue);
  }

  /// Returns the long-lived [`JsonEngine`] of `(tenant_id, db_id)`.
  pub(crate) fn open_json(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> StoreResult<JsonHandle<B>> {
    if let Some(engine) = self.json_map.get(&(tenant_id, db_id)) {
      return Ok(engine);
    }
    let search = self.open_search(tenant_id, db_id);
    let engine = Rc::new(JsonEngine::new(JsonStore::new(
      self.open(tenant_id, db_id)?,
      search,
    )));
    drop(self.json_map.insert((tenant_id, db_id), Rc::clone(&engine)));
    Ok(engine)
  }

  /// Returns the long-lived [`SearchEngine`] of `(tenant_id, db_id)`.
  pub(crate) fn open_search(&self, tenant_id: TenantId, db_id: DatabaseId) -> SearchHandle<B> {
    if let Some(engine) = self.search_map.get(&(tenant_id, db_id)) {
      return engine;
    }
    let entry = self
      .db_map
      .get(tenant_id, db_id.get())
      .unwrap_or_else(|| DbMapEntry::identity(db_id.get()));
    let engine = Rc::new(SearchEngine::with_scope(
      self.client.clone(),
      self.keyspace.clone(),
      tenant_id,
      db_id.get(),
      entry,
      SEARCH_META_VERSION,
    ));
    drop(
      self
        .search_map
        .insert((tenant_id, db_id), Rc::clone(&engine)),
    );
    engine
  }

  /// Marks one client as blocked and pins its queue until the guard drops.
  pub(crate) fn block_guard_queue(&self, queue: &QueueHandle<B>) -> BlockedGuard<'_, B> {
    let logical_key = (queue.tenant_id(), queue.db_id());
    let phys_key = (queue.tenant_id(), queue.phys_db());
    self.pin_blocked_queue(logical_key, queue);
    self
      .blocked_client
      .set(self.blocked_client.get().saturating_add(1));
    BlockedGuard {
      backend: self,
      logical_key,
      phys_key,
      queue: Rc::clone(queue),
    }
  }

  /// Number of clients currently blocked in this backend.
  #[inline]
  pub(crate) fn blocked_cnt(&self) -> usize {
    self.blocked_client.get()
  }

  /// Physical scopes holding at least one blocked consumer.
  #[must_use]
  pub fn blocked_scope_li(&self) -> Vec<(TenantId, PhysDb)> {
    self
      .blocked_phys_map
      .borrow()
      .keys()
      .map(|(tenant, phys)| (*tenant, *phys))
      .collect()
  }

  /// Drops every cached engine of one `(tenant_id, db_id)` after `FLUSHDB`.
  pub(crate) fn evict_db(&self, tenant_id: TenantId, db_id: DatabaseId) {
    let key = (tenant_id, db_id);
    drop(self.store_map.remove(&key));
    drop(self.queue_map.remove(&key));
    drop(self.json_map.remove(&key));
    drop(self.search_map.remove(&key));
  }

  /// Drops every cached store and queue of `tenant_id` after `FLUSHALL`.
  pub(crate) fn evict_tenant(&self, tenant_id: TenantId) {
    let evicted = self
      .store_map
      .remove_where(|(tenant, _), _| *tenant == tenant_id);
    drop(evicted);
    let queue_li = self
      .queue_map
      .remove_where(|(tenant, _), _| *tenant == tenant_id);
    drop(queue_li);
    let json_li = self
      .json_map
      .remove_where(|(tenant, _), _| *tenant == tenant_id);
    drop(json_li);
    let search_li = self
      .search_map
      .remove_where(|(tenant, _), _| *tenant == tenant_id);
    drop(search_li);
  }
}
