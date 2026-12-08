//! Per-core queue engine: versioned metadata, chunk row access and lazy GC.
//!
//! The queue owns the same physical conventions as `anydb_valkey_store`: one
//! metadata row per user key and one contiguous `[V{ver}, V{ver + 1})` interval
//! for its data, index and counter rows. Every mutation is one optimistic
//! transaction that also reads the metadata row, so a concurrent writer of the
//! same container forces a prewrite conflict instead of a lost update.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_autoid::{BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::{DatabaseId, TenantId, TimeoutBudget, tso_physical_ms};
use anydb_cdc::{WatchEvent, WatchKind};
use anydb_kv::{KvClient, MutationEntry, TiKvTxn, TxnCfg};
use anydb_valkey_store::{
  Error as StoreError, GcTask, SYS_VALKEY_GC, SubTag, ValkeyKeyspace, ValkeyMeta, ValkeyStore,
  counter_slot_key, decode_meta, encode_meta, hash_data_end, meta_key, sub_key,
};
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

use crate::{
  block::{BlockGuard, BlockState},
  cfg::QueueCfg,
  error::Result,
  wake::{KeyWakeHandle, KeyWakeInbox, WakeSlot},
};

/// One logical key/value pair returned by a range scan.
pub(crate) type Pair = (Vec<u8>, Vec<u8>);

/// Transaction view shared by metadata and row reads.
pub(crate) struct View<'a, B: KvClient + 'static>(pub &'a TiKvTxn<B>);

impl<B: KvClient + 'static> View<'_, B> {
  /// Snapshot timestamp of this view.
  #[inline]
  pub(crate) fn start_ts(&self) -> u64 {
    self.0.start_ts()
  }

  /// PD TSO physical milliseconds observed by this view.
  #[inline]
  pub(crate) fn now_ms(&self) -> u64 {
    tso_physical_ms(self.start_ts())
  }
}

/// One open transaction together with its pending mutation batch.
pub(crate) struct TxnCtx<'a, 'b, B: KvClient + 'static> {
  /// Snapshot visible to every read of this command.
  pub view: &'a View<'b, B>,
  /// Mutations committed when the command finishes.
  pub mutation_li: &'a mut Vec<MutationEntry>,
}

impl<'a, 'b, B: KvClient + 'static> TxnCtx<'a, 'b, B> {
  /// Builds one context.
  #[inline]
  pub(crate) fn new(view: &'a View<'b, B>, mutation_li: &'a mut Vec<MutationEntry>) -> Self {
    Self { view, mutation_li }
  }
}

/// One queue engine bound to a tenant and database of a Valkey keyspace.
pub struct ValkeyQueue<B: KvClient + 'static> {
  pub(crate) backend: B,
  pub(crate) keyspace: ValkeyKeyspace,
  pub(crate) tenant_id: TenantId,
  pub(crate) db_id: DatabaseId,
  pub(crate) cfg: QueueCfg,
  /// Test-only wall-clock override; production reads time from the TSO.
  clock: Option<fn() -> u64>,
  /// Latest PD TSO observed by this engine, used to stamp GC enqueue times.
  last_ts: Cell<u64>,
  pub(crate) block: Rc<RefCell<BlockState>>,
  pub(crate) key_wake: WakeSlot,
  pub(crate) fanout: Vec<KeyWakeHandle<'static>>,
  pub(crate) store: ValkeyStore<B>,
  pub(crate) autoid: BoundedAutoIdCache<TiKvAutoIdStore<B>>,
  pub(crate) append_cnt: RefCell<HashMap<[u8; 8], u64>>,
}

impl<B: KvClient + 'static> ValkeyQueue<B> {
  /// Binds one engine to a keyspace, tenant, database and configuration.
  pub fn new(
    backend: B,
    keyspace: ValkeyKeyspace,
    tenant_id: TenantId,
    db_id: DatabaseId,
    cfg: QueueCfg,
  ) -> Result<Self> {
    keyspace.validate_tenant(tenant_id)?;
    if backend.keyspace().id() != keyspace.codec().id() {
      return Err(StoreError::Namespace.into());
    }
    cfg.validate()?;
    let store = ValkeyStore::new(backend.clone(), keyspace.clone(), tenant_id, db_id)?;
    let autoid =
      BoundedAutoIdCache::new(TiKvAutoIdStore::new(Rc::new(backend.clone())), cfg.autoid)?;
    Ok(Self {
      backend,
      keyspace,
      tenant_id,
      db_id,
      cfg,
      clock: None,
      last_ts: Cell::new(0),
      block: Rc::new(RefCell::new(BlockState::new())),
      key_wake: WakeSlot::Owned(Box::default()),
      fanout: Vec::new(),
      store,
      autoid,
      append_cnt: RefCell::new(HashMap::with_capacity(16)),
    })
  }

  /// Overrides the wall clock, used by deterministic tests.
  #[must_use]
  pub fn with_clock(mut self, clock: fn() -> u64) -> Self {
    self.clock = Some(clock);
    self.store = self.store.with_clock(clock);
    self
  }

  /// Tenant bound to this engine.
  #[inline]
  #[must_use]
  pub const fn tenant_id(&self) -> TenantId {
    self.tenant_id
  }

  /// Database bound to this engine.
  #[inline]
  #[must_use]
  pub const fn db_id(&self) -> DatabaseId {
    self.db_id
  }

  /// Keyspace bound to this engine.
  #[inline]
  #[must_use]
  pub fn keyspace(&self) -> &ValkeyKeyspace {
    &self.keyspace
  }

  /// Runtime tunables of this engine.
  #[inline]
  #[must_use]
  pub const fn cfg(&self) -> &QueueCfg {
    &self.cfg
  }

  /// Current time in Unix milliseconds of one read view.
  #[inline]
  pub(crate) fn now_ms(&self, view: &View<'_, B>) -> u64 {
    self.clock.map_or_else(|| view.now_ms(), |clock| clock())
  }

  /// Chunk width used by list chunk arithmetic.
  #[inline]
  pub(crate) fn chunk(&self) -> i64 {
    i64::try_from(self.cfg.chunk_item_max).unwrap_or(1)
  }

  /// Logical metadata key of one user key.
  pub(crate) fn meta_key_of(&self, key: &[u8]) -> Vec<u8> {
    meta_key(self.tenant_id, self.db_id, key)
  }

  /// Starts one optimistic transaction.
  pub(crate) async fn begin_txn(&self) -> Result<TiKvTxn<B>> {
    let txn = TiKvTxn::begin(
      self.backend.clone(),
      TxnCfg::optimistic(),
      TimeoutBudget::empty(),
    )
    .await?;
    self.last_ts.set(txn.start_ts());
    Ok(txn)
  }

  /// PD TSO physical milliseconds at the latest observed snapshot.
  #[inline]
  pub(crate) fn gc_enqueued_ms(&self) -> u64 {
    tso_physical_ms(self.last_ts.get())
  }

  /// Reads one batch of logical user rows through `view`.
  pub(crate) async fn view_get_li(
    &self,
    view: &View<'_, B>,
    key_li: Vec<Vec<u8>>,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    for key in &key_li {
      self
        .keyspace
        .guard_user_key(self.tenant_id, self.db_id, key)?;
    }
    Ok(view.0.batch_get(&key_li).await?)
  }

  /// Scans one logical user range through `view`.
  ///
  /// The scan reads the transaction snapshot only; buffered writes are not
  /// layered into it, so a command never scans a version after writing rows of
  /// that same version.
  pub(crate) async fn view_scan(
    &self,
    view: &View<'_, B>,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<Pair>> {
    Ok(view.0.scan(begin, end, limit).await?)
  }

  /// Scans one logical user range in descending key order through `view`.
  pub(crate) async fn view_scan_reverse(
    &self,
    view: &View<'_, B>,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<Pair>> {
    Ok(view.0.scan_reverse(begin, end, limit).await?)
  }

  /// Loads metadata rows through `view`, splitting out expired containers.
  pub(crate) async fn load_meta_view(
    &self,
    view: &View<'_, B>,
    key_li: &[Vec<u8>],
  ) -> Result<(Vec<Option<ValkeyMeta>>, Vec<(Vec<u8>, ValkeyMeta)>)> {
    let meta_key_li: Vec<Vec<u8>> = key_li.iter().map(|key| self.meta_key_of(key)).collect();
    let value_li = self.view_get_li(view, meta_key_li).await?;
    let now = self.now_ms(view);
    let mut meta_li = Vec::with_capacity(value_li.len());
    let mut expired_li = Vec::new();
    for (key, value) in key_li.iter().zip(value_li) {
      let meta = match value {
        Some(raw) => Some(decode_meta(&raw)?),
        None => None,
      };
      if meta.as_ref().is_some_and(|meta| is_expired(meta, now)) {
        if let Some(meta) = meta {
          expired_li.push((key.clone(), meta));
        }
        meta_li.push(None);
      } else {
        meta_li.push(meta);
      }
    }
    Ok((meta_li, expired_li))
  }

  /// Drops every expired container found while loading.
  pub(crate) fn drop_expired(
    &self,
    expired_li: &[(Vec<u8>, ValkeyMeta)],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    for (key, meta) in expired_li {
      self.push_drop(key, meta, mutation_li)?;
    }
    Ok(())
  }

  /// Appends a meta delete plus its GC task to one mutation batch.
  pub(crate) fn push_drop(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    self.forget_append(key);
    let meta_key = self.meta_key_of(key);
    mutation_li.push(MutationEntry::delete(&meta_key));
    self.push_gc(meta, mutation_li)
  }

  /// Appends the GC task of one discarded external version.
  pub(crate) fn push_gc(
    &self,
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    if !meta.owns_external_rows() {
      return Ok(());
    }
    let task = GcTask::new(
      self.tenant_id,
      self.db_id,
      meta.version,
      self.gc_enqueued_ms(),
    );
    let key = task.key();
    self
      .keyspace
      .guard_gc_key(self.tenant_id, self.db_id, &key)?;
    mutation_li.push(MutationEntry::put(&key, &task.encode()));
    Ok(())
  }

  /// Pins the metadata row of one container with a shared lock.
  pub(crate) fn share_meta(&self, key: &[u8], mutation_li: &mut Vec<MutationEntry>) {
    let meta_key = self.meta_key_of(key);
    if !mutation_li.iter().any(|entry| entry.key == meta_key) {
      mutation_li.push(MutationEntry::shared_lock(&meta_key));
    }
  }

  /// Writes one metadata row.
  pub(crate) fn push_meta(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let meta_key = self.meta_key_of(key);
    mutation_li.push(MutationEntry::put(&meta_key, &encode_meta(meta)?));
    Ok(())
  }

  /// Allocates one container version newer than the replaced metadata.
  pub(crate) async fn next_version(&self, old: Option<&ValkeyMeta>) -> Result<u64> {
    let version = self.backend.tso().await?;
    self.last_ts.set(version);
    if version == 0 || old.is_some_and(|meta| version <= meta.version) {
      return Err(StoreError::VersionReuse.into());
    }
    Ok(version)
  }

  /// Logical start of the data rows of one version.
  pub(crate) fn data_start(&self, version: u64) -> Vec<u8> {
    sub_key(self.tenant_id, self.db_id, version, SubTag::Data, b"")
  }

  /// Logical end of every data row of one version.
  pub(crate) fn data_end(&self, version: u64) -> Vec<u8> {
    hash_data_end(self.tenant_id, self.db_id, version)
  }

  /// Logical key of one counter shard.
  pub(crate) fn counter_key(&self, version: u64, slot: u8) -> Vec<u8> {
    counter_slot_key(self.tenant_id, self.db_id, version, slot)
  }

  /// Replaces the per-core wake inbox with one owned by the server arena.
  ///
  /// An arena-owned inbox gives every other core a `'static` producer handle
  /// before this engine moves onto its own worker. When it is not supplied the
  /// engine keeps its own inbox and returns handles borrowed from itself.
  #[must_use]
  pub fn with_wake_inbox(mut self, inbox: &'static KeyWakeInbox) -> Self {
    self.key_wake = WakeSlot::Borrowed(inbox);
    self
  }

  /// Thread-safe handle that any core can use to wake this core.
  #[inline]
  #[must_use]
  pub fn wake_handle(&self) -> KeyWakeHandle<'_> {
    self.key_wake.get().handle()
  }

  /// Installs the producer handles of the other worker cores.
  ///
  /// A push then broadcasts one key notification to every remote inbox, so a
  /// waiter parked on another core is reached without a shared key registry.
  /// The handles must not include this core's own inbox, which is always
  /// notified locally.
  #[must_use]
  pub fn with_wake_fanout(mut self, fanout: Vec<KeyWakeHandle<'static>>) -> Self {
    self.fanout = fanout;
    self
  }

  /// Whether any cross-core notification is still queued.
  #[inline]
  #[must_use]
  pub fn wake_pending(&self) -> bool {
    self.key_wake.get().has_pending()
  }

  /// Drains cross-core notifications and resolves the matching local waiters.
  pub fn pump_wake(&self) -> usize {
    self.pump_wake_abort_opt(None)
  }

  /// Drains cross-core notifications until `abort` fires.
  pub fn pump_wake_abort(&self, abort: &AbortToken) -> usize {
    self.pump_wake_abort_opt(Some(abort))
  }

  fn pump_wake_abort_opt(&self, abort: Option<&AbortToken>) -> usize {
    let mut cnt = 0;
    loop {
      if abort.is_some_and(|abort| abort.check().is_err()) {
        break;
      }
      let Some((hash, wake_cnt)) = self.key_wake.get().try_pop() else {
        break;
      };
      let wake_cnt = usize::try_from(wake_cnt).unwrap_or(usize::MAX);
      self.block.borrow_mut().dispatch(hash, wake_cnt);
      cnt += 1;
    }
    cnt
  }

  /// Wakes up to `cnt` waiters registered on one key.
  pub(crate) fn dispatch_key(&self, key: &[u8], cnt: usize) {
    if cnt == 0 {
      return;
    }
    self.wake_handle().wake(key, cnt);
    for handle in &self.fanout {
      handle.wake(key, cnt);
    }
    self.pump_wake();
  }

  /// Wakes every waiter registered on one key.
  ///
  /// Stream entries are retained after a read, so one append must let every
  /// blocked reader recheck the key instead of serving only the oldest one.
  pub(crate) fn dispatch_key_all(&self, key: &[u8]) {
    self.dispatch_key(key, usize::MAX);
  }

  /// Translates one CDC key event into local waiter wakeups.
  ///
  /// Only blocking list and stream readers are routed; a metadata
  /// invalidation or an unrelated consumer class is ignored. Returns the
  /// number of events handled.
  pub fn on_watch_event(&self, event: &WatchEvent) -> usize {
    let Some(key) = event.key() else {
      return 0;
    };
    match event.kind {
      WatchKind::BlockingList => self.dispatch_key(key, 1),
      WatchKind::StreamRead => self.dispatch_key_all(key),
      WatchKind::SysMeta | WatchKind::Generic => return 0,
    }
    1
  }

  /// Registers one waiter and returns its RAII guard.
  pub(crate) fn register_guard(&self, key_li: &[Vec<u8>]) -> BlockGuard {
    BlockGuard::register(Rc::clone(&self.block), key_li)
  }

  /// Number of blocked waiters currently registered.
  #[must_use]
  pub fn blocked_cnt(&self) -> usize {
    self.block.borrow().len()
  }

  /// Commits one mutation batch read through `txn` and closes it.
  pub(crate) async fn finish_txn(
    &self,
    mut txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
  ) -> Result<()> {
    if mutation_li.is_empty() {
      return Ok(());
    }
    self.validate_mutation_li(&mutation_li)?;
    let Some(primary) = mutation_li.first().map(|entry| entry.key.clone()) else {
      return Ok(());
    };
    txn.record_mutation_li(mutation_li, &primary)?;
    txn.commit().await?;
    Ok(())
  }

  fn validate_mutation_li(&self, mutation_li: &[MutationEntry]) -> Result<()> {
    for entry in mutation_li {
      if entry.key.starts_with(SYS_VALKEY_GC) {
        self
          .keyspace
          .guard_gc_key(self.tenant_id, self.db_id, &entry.key)?;
      } else {
        self
          .keyspace
          .guard_user_key(self.tenant_id, self.db_id, &entry.key)?;
      }
    }
    Ok(())
  }

  /// `DEL`: removes containers and queues their external versions for GC.
  pub async fn del(&self, key_li: &[Vec<u8>]) -> Result<u64> {
    let mut unique_key_li: Vec<Vec<u8>> = Vec::with_capacity(key_li.len());
    for key in key_li {
      if !unique_key_li.iter().any(|item| item == key) {
        unique_key_li.push(key.clone());
      }
    }
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let (meta_li, expired_li) = self.load_meta_view(&view, &unique_key_li).await?;
    let mut mutation_li = Vec::new();
    self.drop_expired(&expired_li, &mut mutation_li)?;
    let mut cnt = 0_u64;
    for (key, meta) in unique_key_li.iter().zip(meta_li) {
      if let Some(meta) = meta {
        self.push_drop(key, &meta, &mut mutation_li)?;
        cnt += 1;
      }
    }
    self.finish_txn(txn, mutation_li).await?;
    Ok(cnt)
  }
}

/// Whether one container TTL already elapsed.
pub(crate) fn is_expired(meta: &ValkeyMeta, now_ms: u64) -> bool {
  meta.expire_at_ms != 0 && meta.expire_at_ms <= now_ms
}
