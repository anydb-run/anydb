//! Storage backend bridge, active session kill tracking and per-tenant Lua state.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  result::Result as CoreResult,
};
use std::rc::Rc;

use anydb_base::{BoundedLru, DatabaseId, JsonbDoc, KeyspaceId, TenantId};
use anydb_kv::KvClient;
pub use anydb_kv::TiKvClient;
use anydb_valkey_json::JsonEngine;
use anydb_valkey_lua::{FunctionRegistry, ScriptStore};
use anydb_valkey_queue::{QueueCfg, Result as QueueResult, ValkeyQueue};
use anydb_valkey_search::{SEARCH_META_VERSION, SearchEngine};
use anydb_valkey_store::{
  DbMapCache, DbMapEntry, Error as StoreError, JsonBlobStore, JsonEdit, PhysDb,
  Result as StoreResult, STRING_CHUNK_BYTES, ValkeyKeyspace, ValkeyStore,
};
use hio::{
  select,
  sync::{AbortSource, AbortToken},
};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{acl::AclPolicy, search_hook::SearchHook, session::ValkeySession, txn::WatchStore};

/// Live connection identity and kill handle tracked per worker core.
pub(crate) struct ActiveSession {
  pub(crate) tenant_id: TenantId,
  pub(crate) tenant_name: LocalHipStr<'static>,
  pub(crate) user: LocalHipStr<'static>,
  pub(crate) abort: AbortSource,
}

/// Per-core active session registry used by `CLIENT KILL`.
///
/// The table also owns the connection sequence of its reactor. Every listener
/// sharing one table (plaintext and TLS of the same core) allocates from the
/// same sequence, so their wire `client_id` values never collide.
#[derive(Default)]
pub struct ActiveSessionTable {
  session: RefCell<HashMap<u64, ActiveSession>>,
  seq: Cell<u64>,
}

impl ActiveSessionTable {
  /// Creates an empty session registry.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Allocates the next strictly increasing connection sequence of this core.
  ///
  /// The counter starts at one, so zero stays reserved as the invalid wire id.
  #[inline]
  pub fn next_seq(&self) -> u64 {
    let seq = self.seq.get().wrapping_add(1).max(1);
    self.seq.set(seq);
    seq
  }

  /// Registers one active connection's kill handle.
  pub(crate) fn register(&self, session: &ValkeySession, abort: AbortSource) {
    let (tenant_name, user) = active_identity(session);
    self.session.borrow_mut().insert(
      session.client_id,
      ActiveSession {
        tenant_id: session.tenant_id(),
        tenant_name,
        user,
        abort,
      },
    );
  }

  /// Refreshes tracked tenant/user metadata after `AUTH` or `HELLO AUTH`.
  pub(crate) fn sync(&self, session: &ValkeySession) {
    if let Some(entry) = self.session.borrow_mut().get_mut(&session.client_id) {
      let (tenant_name, user) = active_identity(session);
      entry.tenant_id = session.tenant_id();
      entry.tenant_name = tenant_name;
      entry.user = user;
    }
  }

  /// Removes one closed or parked connection from active tracking.
  pub(crate) fn remove(&self, client_id: u64) {
    self.session.borrow_mut().remove(&client_id);
  }

  /// Kills one active connection by wire `client_id` inside `tenant_id`.
  ///
  /// The tenant must match the registered session, so a forged or colliding
  /// identifier from another tenant can never abort this connection even if it
  /// reaches the owning core.
  pub(crate) fn kill_by_id(&self, tenant_id: TenantId, client_id: u64) -> u64 {
    let mut map = self.session.borrow_mut();
    let matches = map
      .get(&client_id)
      .is_some_and(|entry| entry.tenant_id == tenant_id);
    if !matches {
      return 0;
    }
    if let Some(entry) = map.remove(&client_id) {
      entry.abort.abort();
      1
    } else {
      0
    }
  }

  /// Kills every active connection in `tenant_name` authenticated as `user`.
  pub(crate) fn kill_by_user(
    &self,
    tenant_name: &str,
    user: &str,
    skip_client_id: Option<u64>,
  ) -> u64 {
    let mut map = self.session.borrow_mut();
    let mut killed = 0_u64;
    map.retain(|&id, entry| {
      if Some(id) != skip_client_id
        && entry.tenant_name.as_str() == tenant_name
        && entry.user.as_str() == user
      {
        entry.abort.abort();
        killed = killed.saturating_add(1);
        false
      } else {
        true
      }
    });
    killed
  }

  /// Number of live connections tracked on this core.
  #[must_use]
  pub fn len(&self) -> usize {
    self.session.borrow().len()
  }

  /// Whether no connection is tracked on this core.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.session.borrow().is_empty()
  }
}

/// Resolves whenever either listener shutdown or session kill triggers.
pub(crate) async fn await_either_abort(abort: &AbortToken, kill: &AbortToken) {
  let _ = select(abort.aborted(), kill.aborted()).await;
}

fn active_identity(session: &ValkeySession) -> (LocalHipStr<'static>, LocalHipStr<'static>) {
  match &session.identity {
    Some(id) => (id.tenant_name.clone(), id.role_name.clone()),
    None => (LocalHipStr::from(""), LocalHipStr::from("")),
  }
}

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
    }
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
pub(crate) struct BlockedGuard<'a, B: KvClient + 'static> {
  backend: &'a ValkeyBackend<B>,
  key: StoreKey,
}

impl<B: KvClient + 'static> Drop for BlockedGuard<'_, B> {
  fn drop(&mut self) {
    self
      .backend
      .blocked_client
      .set(self.backend.blocked_client.get().saturating_sub(1));
    self.backend.unpin_blocked_queue(self.key);
  }
}

/// Per-tenant Lua function registry and `EVAL` script cache.
#[derive(Default)]
pub(crate) struct TenantLuaState {
  pub(crate) registry: Rc<FunctionRegistry>,
  pub(crate) script_store: Rc<ScriptStore>,
  pub(crate) func_epoch: u64,
  pub(crate) last_sync_ms: u64,
}

/// Key of one cached store: tenant and logical database.
type StoreKey = (TenantId, DatabaseId);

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
type QueueHandle<B> = Rc<ValkeyQueue<B>>;

/// One pinned queue and its explicit blocked-client pin count.
type BlockedQueueSlot<B> = (QueueHandle<B>, usize);

/// Per-core map of queues pinned by at least one blocked consumer.
type BlockedQueueMap<B> = HashMap<StoreKey, BlockedQueueSlot<B>>;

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
  /// Per-core cache of the single-track `SYS_VALKEY_DB_MAP` relation.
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
  blocked_queue_map: RefCell<BlockedQueueMap<B>>,
  json_map: BoundedLru<StoreKey, JsonHandle<B>>,
  search_map: BoundedLru<StoreKey, SearchHandle<B>>,
  inline_max_byte: usize,
  blocked_client: Cell<usize>,
}

impl<B: KvClient + 'static> ValkeyBackend<B> {
  /// Wraps one key-value client, keyspace codec and inline value bound.
  #[must_use]
  pub fn new(client: B, keyspace: ValkeyKeyspace, inline_max_byte: usize) -> Self {
    Self {
      client,
      keyspace,
      db_map: DbMapCache::new(),
      max_databases: 0,
      store_map: BoundedLru::with_const_cap::<STORE_CACHE_CAP>(),
      queue_map: BoundedLru::with_const_cap::<QUEUE_CACHE_CAP>(),
      blocked_queue_map: RefCell::new(HashMap::new()),
      json_map: BoundedLru::with_const_cap::<JSON_CACHE_CAP>(),
      search_map: BoundedLru::with_const_cap::<SEARCH_CACHE_CAP>(),
      inline_max_byte,
      blocked_client: Cell::new(0),
    }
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
        .is_some_and(|queue| queue.phys_db() != phys)
      || self.search_map.peek(&key).is_some();
    if stale {
      self.evict_db(tenant_id, db_id);
    }
    Ok(entry)
  }

  /// Physical database currently backing one logical database.
  #[inline]
  fn phys_db(&self, tenant_id: TenantId, db_id: DatabaseId) -> PhysDb {
    self
      .db_map
      .get(tenant_id, db_id.get())
      .map_or_else(|| PhysDb::identity(db_id.get()), |entry| entry.phys)
  }

  /// Drops every cached engine and the map entry of one logical database.
  pub(crate) fn invalidate_db(&self, tenant_id: TenantId, db_id: DatabaseId) {
    self.db_map.remove(tenant_id, db_id.get());
    self.evict_db(tenant_id, db_id);
  }

  /// Drops every cached engine and map entry of one tenant after `FLUSHALL`.
  pub(crate) fn invalidate_tenant(&self, tenant_id: TenantId) {
    self.db_map.remove_tenant(tenant_id);
    self.evict_tenant(tenant_id);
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
    let queue = Rc::new(
      ValkeyQueue::new(
        self.client.clone(),
        self.keyspace.clone(),
        tenant_id,
        db_id,
        cfg,
      )?
      .with_db_map(entry),
    );
    drop(self.queue_map.insert(key, Rc::clone(&queue)));
    Ok(queue)
  }

  /// Returns the cached queue of `(tenant_id, db_id)` without creating or
  /// evicting anything.
  ///
  /// A CDC consumer uses this to reach a waiter registry it must wake; opening
  /// a fresh engine would allocate state and could evict an unrelated cached
  /// queue on the hot path.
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

  /// Pins one queue while a consumer blocks on it.
  ///
  /// The engine stays reachable through [`Self::get_cached_queue`] even if the
  /// bounded LRU evicts its normal cache slot, so the waiter is never orphaned.
  pub(crate) fn pin_blocked_queue(&self, key: StoreKey, queue: &QueueHandle<B>) {
    let mut map = self.blocked_queue_map.borrow_mut();
    match map.get_mut(&key) {
      Some((_, cnt)) => {
        *cnt = cnt.saturating_add(1);
      }
      None => {
        map.insert(key, (Rc::clone(queue), 1));
      }
    }
  }

  /// Releases one pin of a blocked queue, dropping it once the count is zero.
  ///
  /// Every blocked client holds its own pin, so one waiter leaving never
  /// removes the engine another waiter still depends on.
  pub(crate) fn unpin_blocked_queue(&self, key: StoreKey) {
    let mut map = self.blocked_queue_map.borrow_mut();
    let Some((_, cnt)) = map.get_mut(&key) else {
      return;
    };
    *cnt = cnt.saturating_sub(1);
    if *cnt == 0 {
      map.remove(&key);
    }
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
    // reclaims the search rows together with the data rows.
    let engine = Rc::new(SearchEngine::with_scope(
      self.client.clone(),
      self.keyspace.clone(),
      tenant_id,
      self.phys_db(tenant_id, db_id),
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
    let key = (queue.tenant_id(), queue.db_id());
    self.pin_blocked_queue(key, queue);
    self
      .blocked_client
      .set(self.blocked_client.get().saturating_add(1));
    BlockedGuard { backend: self, key }
  }

  /// Number of clients currently blocked in this backend.
  #[inline]
  pub(crate) fn blocked_cnt(&self) -> usize {
    self.blocked_client.get()
  }

  /// Scopes holding at least one blocked consumer.
  ///
  /// A CDC consumer opens one precise metadata feed per returned scope instead
  /// of subscribing to the whole user keyspace.
  #[must_use]
  pub fn blocked_scope_li(&self) -> Vec<(TenantId, DatabaseId)> {
    self.blocked_queue_map.borrow().keys().copied().collect()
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
