//! Storage backend bridge, active session kill tracking and per-tenant Lua state.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  hash::Hash,
  result::Result as CoreResult,
};
use std::{rc::Rc, time::Instant};

use anydb_base::{BoundedLru, DatabaseId, JsonbDoc, KeyspaceId, TenantId, TimeoutBudget};
pub use anydb_kv::TiKvClient;
use anydb_kv::{GetReq, KvClient, ReadMode};
use anydb_valkey_json::JsonEngine;
use anydb_valkey_lua::{FunctionRegistry, ScriptStore};
use anydb_valkey_queue::{
  KeyWakeHandle, KeyWakeInbox, QueueCfg, Result as QueueResult, ValkeyQueue,
};
use anydb_valkey_repl::LocalBarrierPd;
use anydb_valkey_search::{SEARCH_META_VERSION, SearchEngine};
use anydb_valkey_store::{
  DbMapCache, DbMapEntry, Error as StoreError, JsonBlobStore, JsonEdit, PhysDb,
  Result as StoreResult, STRING_CHUNK_BYTES, ValkeyKeyspace, ValkeyStore, db_map_decode,
  db_map_key,
};
use ihash::{HashMap, HashMapExt};

use crate::{
  command_key_meta::KeyAccess, search_hook::SearchHook, store_ctx::BlockedGuard,
  wake::pump_queue_wake,
};

/// Per-tenant Lua function registry and `EVAL` script cache.
#[derive(Default)]
pub(crate) struct TenantLuaState {
  pub(crate) registry: Rc<FunctionRegistry>,
  pub(crate) script_store: Rc<ScriptStore>,
  pub(crate) func_epoch: u64,
  pub(crate) last_sync_ms: u64,
}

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

/// [`JsonBlobStore`] over the shared cached store of one worker core.
///
/// The engine borrows the store through an `Rc`, so the document engine and
/// the data command family share one deferred expiry queue and one sampling
/// seed instead of opening a second store per database.
pub(crate) struct JsonStore<B: KvClient + 'static> {
  store: Rc<ValkeyStore<B>>,
  engine: SearchHandle<B>,
}

impl<B: KvClient + 'static> JsonStore<B> {
  /// Binds the document engine to one cached store and search engine.
  #[inline]
  pub(crate) fn new(store: Rc<ValkeyStore<B>>, engine: SearchHandle<B>) -> Self {
    Self { store, engine }
  }

  /// Builds the secondary-index hook of one document edit.
  fn hook(&self) -> SearchHook<B> {
    SearchHook::new(Rc::clone(&self.store), Rc::clone(&self.engine))
  }
}

impl<B: KvClient + 'static> Clone for JsonStore<B> {
  fn clone(&self) -> Self {
    Self {
      store: Rc::clone(&self.store),
      engine: Rc::clone(&self.engine),
    }
  }
}

impl<B: KvClient + 'static> JsonBlobStore for JsonStore<B> {
  fn json_edit<T, E, F>(
    &self,
    key: &[u8],
    edit: F,
  ) -> impl Future<Output = CoreResult<JsonEdit<T>, E>>
  where
    F: FnOnce(Option<&JsonbDoc>) -> CoreResult<JsonEdit<T>, E>,
    E: From<StoreError>,
  {
    let store = Rc::clone(&self.store);
    let hook = self.hook();
    async move { store.json_edit_with_hook(key, &hook, edit).await }
  }

  fn json_edit_many<T, E, F>(
    &self,
    key_li: &[Vec<u8>],
    edit: F,
  ) -> impl Future<Output = CoreResult<T, E>>
  where
    F: FnOnce(&[Option<JsonbDoc>]) -> CoreResult<(Vec<Option<JsonbDoc>>, T), E>,
    E: From<StoreError>,
  {
    let store = Rc::clone(&self.store);
    let hook = self.hook();
    async move { store.json_edit_many_with_hook(key_li, &hook, edit).await }
  }

  fn json_load(&self, key: &[u8]) -> impl Future<Output = StoreResult<Option<JsonbDoc>>> {
    self.store.json_load(key)
  }

  fn json_load_many(
    &self,
    key_li: &[Vec<u8>],
  ) -> impl Future<Output = StoreResult<Vec<Option<JsonbDoc>>>> {
    self.store.json_load_many(key_li)
  }
}

/// Shared handle of one cached JSON engine.
pub(crate) type JsonHandle<B> = Rc<JsonEngine<JsonStore<B>>>;

/// Shared handle of one cached search engine.
pub(crate) type SearchHandle<B> = Rc<SearchEngine<B>>;

/// Per-core store configuration shared by wire commands and Lua `redis.call`.
///
/// The client is a static generic, so the wire and Lua paths call the concrete
/// backend directly and never dispatch through a storage enum. The store cache
/// is a bounded LRU, so a long-lived core cannot accumulate one engine per
/// tenant and database forever; a `FLUSHALL` evicts the tenant's own entries.
pub struct ValkeyBackend<B: KvClient + 'static> {
  client: B,
  keyspace: ValkeyKeyspace,
  /// Snapshot GC barriers shared by every listener and the background GC.
  gc_pd: LocalBarrierPd,
  /// Per-core cache of the single-track `SYS_VALKEY_DB_MAP` relation.
  ///
  /// The cache mutates through interior mutability, so the backend never swaps
  /// it out across an await. A feed reconnect clears it in place, so a
  /// concurrent resolution cannot write a stale snapshot back and an entry that
  /// skipped a rotation row is never trusted again.
  db_map: DbMapCache,
  /// Upper bound of logical databases; zero keeps the whole sparse `u64` space.
  max_databases: u64,
  store_map: BoundedLru<StoreKey, StoreHandle<B>>,
  queue_map: BoundedLru<StoreKey, QueueHandle<B>>,
  /// Queues pinned while at least one consumer blocks on them.
  ///
  /// The bounded LRU may evict an idle engine at any insert, so a queue with a
  /// parked waiter is held here until its pin count returns to zero; evicting
  /// it would orphan the waiter and hang the client forever. The count is
  /// explicit because several clients of one key may block and wake in any
  /// order, so a single waiter leaving must not unpin the others.
  pub(crate) blocked_queue_map: RefCell<BlockedQueueMap<B>>,
  /// Physical reverse index of the same pinned queues, used by CDC wakes.
  blocked_phys_map: RefCell<PhysQueueMap<B>>,
  json_map: BoundedLru<StoreKey, JsonHandle<B>>,
  search_map: BoundedLru<StoreKey, SearchHandle<B>>,
  inline_max_byte: usize,
  /// Key-wake inbox shared with the pump task of this worker core.
  ///
  /// Every queue engine of the core binds it, so a producer on another core
  /// reaches the blocked consumers through one explicit fan-out instead of the
  /// CDC metadata feed. The backend and the pump task share ownership, so the
  /// channel is released when the last of them goes away instead of being
  /// anchored for the process lifetime.
  pub(crate) wake_inbox: Option<Rc<KeyWakeInbox>>,
  /// Owned producer handles of the other worker cores.
  wake_fanout: Vec<KeyWakeHandle>,
  pub(crate) blocked_client: Cell<usize>,
  /// Bounded last-access clock of the keys read by this core.
  pub(crate) key_access: RefCell<KeyAccess>,
}

impl<B: KvClient + 'static> ValkeyBackend<B> {
  /// Keyspace codec shared by every engine of this backend.
  #[inline]
  #[must_use]
  pub(crate) const fn keyspace(&self) -> &ValkeyKeyspace {
    &self.keyspace
  }

  /// Snapshot GC barrier registry shared by every server over this backend.
  #[inline]
  #[must_use]
  pub(crate) const fn gc_pd(&self) -> &LocalBarrierPd {
    &self.gc_pd
  }

  /// Wraps one key-value client, keyspace codec and inline value bound.
  #[must_use]
  pub fn new(client: B, keyspace: ValkeyKeyspace, inline_max_byte: usize) -> Self {
    Self {
      client,
      keyspace,
      gc_pd: LocalBarrierPd::new(),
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

  /// Binds the key-wake inbox shared with this core's pump task.
  #[must_use]
  pub fn with_wake_inbox(mut self, inbox: Rc<KeyWakeInbox>) -> Self {
    self.wake_inbox = Some(inbox);
    self
  }

  /// Dispatches every queued cross-core notification to every pinned queue.
  pub fn pump_queue_wake(&self) -> usize {
    pump_queue_wake(self)
  }

  /// Installs the producer handles of the other worker cores.
  ///
  /// A push from a queue of this core broadcasts one key notification to every
  /// sibling core, so a waiter parked there is reached without the CDC feed's
  /// resolved-timestamp cadence.
  #[must_use]
  pub fn with_wake_fanout(mut self, fanout: Vec<KeyWakeHandle>) -> Self {
    self.wake_fanout = fanout;
    self
  }

  /// Wraps one key-value client, keyspace id, prefix and inline value bound.
  ///
  /// This keeps the store keyspace type inside the server crate, so the daemon
  /// assembles a backend without depending on the storage package directly.
  #[must_use]
  pub fn from_parts(
    client: B,
    keyspace_id: KeyspaceId,
    prefix: &str,
    inline_max_byte: usize,
  ) -> Self {
    Self::new(
      client,
      ValkeyKeyspace::new(keyspace_id, prefix),
      inline_max_byte,
    )
  }

  /// Borrows the underlying key-value client.
  #[inline]
  pub(crate) fn client(&self) -> &B {
    &self.client
  }

  /// Builds an engine bound directly to one physical database.
  ///
  /// The background GC pass discovers physical scopes from the queue itself,
  /// so it must not resolve a logical database through the map again.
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
      // The drain only scans and deletes queue rows, so it never opens a
      // fenced user write transaction and the rotation epoch is irrelevant.
      .with_db_map(DbMapEntry {
        phys: phys_db,
        db_epoch: 0,
      })
      .with_inline_max_byte(self.inline_max_byte),
    ))
  }

  /// Bounds the logical database space to `0..max_databases - 1`.
  ///
  /// Zero keeps the default sparse `u64` space. Any other value makes
  /// `SELECT`, `MOVE`, `COPY DB` and `SWAPDB` reject an identifier at or above
  /// the bound with `DB index is out of range`.
  #[must_use]
  pub fn with_max_databases(mut self, max_databases: u64) -> Self {
    self.max_databases = max_databases;
    self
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
  ///
  /// `record` is set by a write command of a non-zero database, so the identity
  /// map row exists before any data row does and `FLUSHALL` can discover the
  /// database without scanning the user keyspace. A cached engine built from a
  /// previous map generation is evicted before it can serve a stale physical
  /// range.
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
  ///
  /// `WATCH` uses this to observe a rotation committed by another core or node
  /// even when the watched key does not exist and the local cache is stale.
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
  ///
  /// A blocked consumer parked on the old physical range is woken and its pin
  /// released, so the next check opens a queue bound to the new range instead
  /// of waiting forever on a retired one.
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
  ///
  /// A reconnect may have skipped rotation rows, so no cached binding or engine
  /// built from one is trusted again; the next command reloads it from TiKV.
  pub(crate) fn clear_all_cached(&self) {
    let wake_li: Vec<QueueHandle<B>> = self
      .blocked_queue_map
      .borrow()
      .values()
      .map(|(queue, _)| Rc::clone(queue))
      .collect();
    for queue in wake_li {
      // A reconnect may have retired the physical range behind the binding,
      // so the waiter must reopen a fresh queue instead of re-parking on the
      // engine this core is about to drop.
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
    // The waiter must reopen a fresh queue bound to the latest physical range
    // instead of re-parking on the retired engine the wake pump can no longer
    // reach, so mark the binding stale before resolving its wake.
    queue.mark_binding_stale();
    let _ = queue.wake_all_blocked();
  }

  /// Returns the long-lived [`ValkeyStore`] of `(tenant_id, db_id)`.
  ///
  /// The cache keeps deferred expiry entries and the sampling seed alive across
  /// commands instead of dropping them with a fresh store on every request.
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
        .with_inline_max_byte(self.inline_max_byte),
    );
    drop(self.store_map.insert((tenant_id, db_id), Rc::clone(&store)));
    Ok(store)
  }

  /// Returns the long-lived [`ValkeyQueue`] of `(tenant_id, db_id)`.
  ///
  /// The queue engine shares the keyspace and client of the store cache, so a
  /// list, stream or sorted-set written through either engine is immediately
  /// visible to the other and blocked consumers keep one waiter registry per
  /// logical database.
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
    // The queue engine keys every list, stream and sorted-set row by the
    // physical database, so a rotation moves its rows with the data plane.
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

  /// Returns the cached queue of `(tenant_id, db_id)` without creating or
  /// evicting anything.
  ///
  /// A front-end command looks a queue up by the logical database it selected.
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
  ///
  /// A CDC metadata row names only the tenant and physical database, so this
  /// physical reverse lookup is what reaches a waiter of a rotated database
  /// instead of guessing that the physical id is a logical one.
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
  ///
  /// The engine stays reachable through [`Self::get_cached_queue`] even if the
  /// bounded LRU evicts its normal cache slot, so the waiter is never orphaned.
  /// The physical reverse entry lets a CDC wake reach the same engine without
  /// knowing the logical database.
  pub(crate) fn pin_blocked_queue(&self, key: StoreKey, queue: &QueueHandle<B>) {
    let phys_key = (queue.tenant_id(), queue.phys_db());
    increment_slot(&mut self.blocked_queue_map.borrow_mut(), key, queue);
    increment_slot(&mut self.blocked_phys_map.borrow_mut(), phys_key, queue);
  }

  /// Releases one pin of a blocked queue, dropping it once the count is zero.
  ///
  /// Every blocked client holds its own pin, so one waiter leaving never
  /// removes the engine another waiter still depends on.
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
  ///
  /// The engine wraps the same cached [`ValkeyStore`] as the data commands, so
  /// a document written through `JSON.*` is immediately visible to every other
  /// command of the database and the deferred expiry state stays shared.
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
  ///
  /// Every search row is persisted under a fixed scope version, so any worker
  /// core resolves the same index definitions and documents from the shared
  /// cluster. The instance itself only caches the index list of one schema
  /// generation.
  pub(crate) fn open_search(&self, tenant_id: TenantId, db_id: DatabaseId) -> SearchHandle<B> {
    if let Some(engine) = self.search_map.get(&(tenant_id, db_id)) {
      return engine;
    }
    // Index rows share the physical database namespace, so a flush rotation
    // reclaims the search rows together with the data rows. The engine carries
    // the resolved map binding so every write transaction can fence it.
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
  ///
  /// A CDC consumer opens one precise metadata feed per returned physical
  /// scope instead of subscribing to the whole user keyspace. The scope keeps
  /// the [`PhysDb`] namespace (identity or rotation), so a rotated database is
  /// subscribed at the range its rows actually live in.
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
