//! Shared engine state and low-level physical row access.
//!
//! A mutation reads and writes through one optimistic transaction: the
//! metadata row is part of the transaction read set, so a concurrent writer of
//! the same container forces a prewrite conflict instead of a lost update.
//! Read-only commands use one snapshot timestamp for both the metadata row and
//! its chunk rows, so a value is never assembled from two snapshots.

use core::cell::{Cell, RefCell};
use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, TenantId, TimeoutBudget, cas_backoff_wait, tso_physical_ms};
use anydb_kv::{KvClient, MutationEntry, ReadMode, ScanReq, TiKvTxn, TxnCfg};
use ihash::{HashMap, HashMapExt};

use crate::{
  DbFence, Error, Result, ValkeyKeyspace, ValkeyMeta,
  container_rotate::RotationCommit,
  db_map_decode, db_map_encode, decode_meta,
  gc_permit::ActiveReadTracker,
  hash_meta::{hash_all_expired, hash_has_deadline},
  key::{
    CONTAINER_INLINE_MAX_BYTES, KEY_HASH_LEN, KeyValue, STRING_CHUNK_BYTES, meta_key,
    meta_key_hashed, parse_meta_key,
  },
  meta::{STRING_ENC_CHUNKED, STRING_ENC_INLINE, STRING_ENC_INT64},
  number::int64_text,
  phys_db::PhysDb,
  store_ctx::{DeferredExpire, ExpiredEntry, ExpiredLi, MetaLoad, VersionSeq},
  system_key::{DbMapEntry, db_map_key},
};

/// Odd additive step of the local sampling seed (golden ratio).
const SAMPLE_SEED_STEP: u64 = 0x9e37_79b9_7f4a_7c15;
/// Attempts of one database-map CAS swap before reporting a conflict.
const DB_MAP_CAS_RETRY: u32 = 8;
/// Engine bound to one tenant and database of a Valkey keyspace.
pub struct ValkeyStore<B> {
  pub(crate) backend: B,
  pub(crate) keyspace: ValkeyKeyspace,
  pub(crate) tenant_id: TenantId,
  /// Logical database selected by the client.
  pub(crate) db_id: DatabaseId,
  /// Physical database that currently backs the logical one.
  ///
  /// `FLUSHDB`, `FLUSHALL` and `SWAPDB` rotate this value in the
  /// `SYS_VALKEY_DB_MAP` row instead of rewriting user rows, so the whole
  /// database switches in one metadata write. The cell lets an engine that
  /// performed the rotation observe the new backend before the cache of its
  /// core is evicted.
  pub(crate) phys_db: Cell<PhysDb>,
  /// Flush epoch observed together with [`Self::phys_db`].
  pub(crate) db_epoch: Cell<u64>,
  /// Test-only wall-clock override; production derives time from the snapshot
  /// or transaction TSO so every core agrees on expiry without a local clock.
  clock: Option<fn() -> u64>,
  /// Latest PD TSO observed by this engine, used to stamp GC enqueue times
  /// and as the cached snapshot of a checked point read.
  pub(crate) last_ts: Cell<u64>,
  /// Latest write commit timestamp observed by this engine.
  pub(crate) last_write_ts: Cell<u64>,
  /// Monotonic local seed of the sampling commands.
  ///
  /// A per-engine counter keeps `RANDOMKEY` varied without spending a TSO round
  /// trip; it is atomic-free because the engine is not shared across threads.
  sample_seed: Cell<u64>,
  /// Largest string stored inline in its metadata row.
  ///
  /// This is the only inline bound of the engine: write paths never apply a
  /// second implicit ceiling such as one physical chunk.
  inline_max_byte: usize,
  /// Transaction-source marker carried by every write of this engine.
  ///
  /// Zero keeps the ordinary SQL source; a replica applier sets it to the
  /// inbound `ReplicaTag` so downstream change streams can drop the loop.
  txn_source: u64,
  /// Expired containers discovered by a foreground read.
  ///
  /// Read commands return immediately and leave their cleanup here; the next
  /// GC drain revalidates and removes them in the background. Entries are
  /// deduplicated by key and the queue is bounded, so a hot read path cannot
  /// accumulate an unbounded backlog of repeated GC mutations.
  deferred_expire: RefCell<DeferredExpire>,
  pub(crate) active_read: Rc<ActiveReadTracker>,
  pub(crate) skip_gc_finalise_for_test: bool,
}

/// Version and TTL of one string write.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WriteOpt {
  /// Container version allocated by the transaction.
  pub version: u64,
  /// Absolute expiry deadline, or zero when persistent.
  pub expire_at_ms: u64,
}

/// Read view shared by metadata and chunk row reads.
pub enum View<'a, B: KvClient + 'static> {
  /// Standalone snapshot timestamp and the routing mode of its reads.
  Snapshot {
    /// Snapshot timestamp shared by every row of the read.
    ts: u64,
    /// Routing mode applied to each point read of the snapshot.
    mode: ReadMode,
  },
  /// Transaction snapshot used by read-modify-write commands.
  Txn(&'a TiKvTxn<B>),
}

impl<B: KvClient + 'static> View<'_, B> {
  /// Snapshot timestamp of this view.
  #[inline]
  pub(crate) fn start_ts(&self) -> u64 {
    match self {
      Self::Snapshot { ts, .. } => *ts,
      Self::Txn(txn) => txn.start_ts(),
    }
  }

  /// PD TSO physical milliseconds observed by this view.
  ///
  /// This replaces the former local wall clock: a TTL written on one core and
  /// evaluated on another now uses the same PD-issued time base.
  #[inline]
  pub(crate) fn now_ms(&self) -> u64 {
    tso_physical_ms(self.start_ts())
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Binds one engine to a keyspace, tenant and database.
  pub fn new(
    backend: B,
    keyspace: ValkeyKeyspace,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Result<Self> {
    keyspace.validate_tenant(tenant_id)?;
    if backend.keyspace().id() != keyspace.codec().id() {
      return Err(Error::Namespace);
    }
    Ok(Self {
      backend,
      keyspace,
      tenant_id,
      db_id,
      phys_db: Cell::new(PhysDb::identity(db_id.get())),
      db_epoch: Cell::new(0),
      clock: None,
      last_ts: Cell::new(0),
      last_write_ts: Cell::new(0),
      sample_seed: Cell::new(SAMPLE_SEED_STEP),
      inline_max_byte: STRING_CHUNK_BYTES,
      txn_source: 0,
      deferred_expire: RefCell::new(DeferredExpire::default()),
      active_read: Rc::new(ActiveReadTracker::new()),
      skip_gc_finalise_for_test: false,
    })
  }

  /// Sets the largest value stored inline in its metadata row.
  ///
  /// The configured value bounds string inlining. Container kinds additionally
  /// clamp it to [`CONTAINER_INLINE_MAX_BYTES`], so one hash, set, sorted-set or
  /// list rewrite never becomes a 64 KiB metadata row write. Configuration
  /// parsing rejects a zero bound before an engine is built.
  #[must_use]
  pub fn with_inline_max_byte(mut self, inline_max_byte: usize) -> Self {
    self.inline_max_byte = inline_max_byte;
    self
  }

  /// Whether one string value of `byte_len` bytes goes into the metadata row.
  ///
  /// `SET`, `APPEND`, `SETRANGE`, `SETBIT` and `BITFIELD` share this single
  /// decision, so the same length always selects the same encoding on every
  /// write path.
  #[inline]
  #[must_use]
  pub(crate) fn inline_fit(&self, byte_len: usize) -> bool {
    byte_len <= self.inline_max_byte
  }

  /// Stamps one transaction-source marker onto every write of this engine.
  ///
  /// A replica applier passes its inbound `ReplicaTag`, so a downstream change
  /// stream can recognise and drop the write it originated. Zero keeps the
  /// ordinary SQL source and writes no marker.
  #[must_use]
  pub fn with_txn_source(mut self, tag: u64) -> Self {
    self.txn_source = tag;
    self
  }

  /// Binds the tenant generation without changing the physical database space or id.
  #[must_use]
  pub fn with_tenant_gen(self, tenant_gen: u64) -> Self {
    self.phys_db.set(self.phys_db.get().with_gen(tenant_gen));
    self
  }

  /// Binds the resolved `SYS_VALKEY_DB_MAP` entry of the logical database.
  ///
  /// An engine created by [`Self::new`] maps a logical database onto the same
  /// physical identifier, which is the identity relation used when the map has
  /// no row. A caller that resolved a rotated row passes its physical id and
  /// epoch here before the first row is built.
  #[must_use]
  pub fn with_db_map(self, entry: DbMapEntry) -> Self {
    let tenant_gen = self.phys_db.get().tenant_gen();
    self.phys_db.set(entry.phys.with_gen(tenant_gen));
    self.db_epoch.set(entry.db_epoch);
    self
  }

  /// Largest value stored inline in its metadata row.
  #[inline]
  #[must_use]
  pub fn inline_max_byte(&self) -> usize {
    self.inline_max_byte
  }

  /// Largest hash, set, sorted-set or list payload kept inline.
  ///
  /// Strings keep the full configured bound because a single string rewrite is
  /// one row; a container rewrite rewrites every field, so it is capped far
  /// lower to avoid turning one member update into a 64 KiB row write.
  #[inline]
  #[must_use]
  pub(crate) fn container_inline_max_byte(&self) -> usize {
    self.inline_max_byte.min(CONTAINER_INLINE_MAX_BYTES)
  }

  /// Physical database that currently backs the logical database.
  #[inline]
  #[must_use]
  pub fn phys_db(&self) -> PhysDb {
    self.phys_db.get()
  }

  /// Resolved map entry currently bound by this engine.
  #[inline]
  #[must_use]
  pub(crate) fn db_map_entry(&self) -> DbMapEntry {
    DbMapEntry {
      phys: self.phys_db.get(),
      db_epoch: self.db_epoch.get(),
    }
  }

  /// Map fence expected by every write transaction of this engine.
  #[inline]
  #[must_use]
  pub(crate) fn bound_fence(&self) -> DbFence {
    DbFence {
      logical_db_id: self.db_id.get(),
      entry: self.db_map_entry(),
    }
  }

  /// Flush epoch observed at the last resolution.
  #[inline]
  #[must_use]
  pub fn db_epoch(&self) -> u64 {
    self.db_epoch.get()
  }

  /// Overrides the wall clock, used by deterministic tests.
  #[must_use]
  pub fn with_clock(mut self, clock: fn() -> u64) -> Self {
    self.clock = Some(clock);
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
  pub const fn keyspace(&self) -> &ValkeyKeyspace {
    &self.keyspace
  }

  /// Current time in Unix milliseconds of one read view.
  #[inline]
  pub fn now_ms(&self, view: &View<'_, B>) -> u64 {
    self.clock.map_or_else(|| view.now_ms(), |clock| clock())
  }

  /// Whether deterministic tests replaced the wall clock.
  #[inline]
  pub(crate) fn clock_overridden(&self) -> bool {
    self.clock.is_some()
  }

  /// Enqueue stamp of one GC task: the latest observed complete TSO.
  ///
  /// Every observation point of [`Self::last_ts`] is either a transaction
  /// start, a commit timestamp or a fresh PD read, so the stamp is always a
  /// current full TSO. Millisecond truncation or a stale value would shift the
  /// lease window the drain later honours.
  #[inline]
  pub(crate) fn gc_enqueue_ts(&self) -> u64 {
    self.last_ts.get()
  }

  /// Latest PD TSO observed by this engine.
  #[inline]
  pub(crate) fn last_ts(&self) -> u64 {
    self.last_ts.get()
  }

  /// Latest write commit timestamp observed by this engine.
  #[inline]
  #[must_use]
  pub fn last_write_ts(&self) -> u64 {
    self.last_write_ts.get()
  }

  /// Records the commit timestamp of a write that just succeeded.
  ///
  /// A later point read can start from this timestamp instead of allocating a
  /// new one: the commit is already visible at its own commit timestamp, so
  /// `RcCheckTs` accepts the read unless a still newer commit raced it.
  #[inline]
  pub(crate) fn observe_commit_ts(&self, commit_ts: u64) {
    self.last_ts.set(commit_ts);
    self.last_write_ts.set(commit_ts);
  }

  /// Refreshes the observed TSO without allocating a container version.
  pub(crate) async fn observe_tso(&self) -> Result<()> {
    let ts = self.backend.tso().await?;
    self.last_ts.set(ts);
    Ok(())
  }

  /// Advances the atomic-free local seed of the sampling commands.
  #[inline]
  pub(crate) fn next_sample_seed(&self) -> u64 {
    let next = self.sample_seed.get().wrapping_add(SAMPLE_SEED_STEP);
    self.sample_seed.set(next);
    next
  }

  /// Logical metadata key of one user key.
  pub(crate) fn meta_key_of(&self, key: &[u8]) -> Vec<u8> {
    meta_key(self.tenant_id, self.phys_db.get(), key)
  }

  /// Pins the metadata row of one container with an exclusive lock.
  ///
  /// External-row writers (`HSET`/`HDEL`/`SADD`/`SREM`/`SPOP`/`ZADD`/`ZREM`/
  /// `LSET`/AutoID) do not rewrite the metadata row of a sharded container, so
  /// without this lock a concurrent `DEL` or lazy expiry could delete the row
  /// and strand the rows they commit. The lock mutation makes the prewrite
  /// reject the write on a newer metadata version or a competing lock, so the
  /// conflict surfaces as a transaction conflict instead of a dropped version.
  ///
  /// The client uses an exclusive lock because shared-lock mutations
  /// require transaction protocol v2 and would force external writes into
  /// two-phase commit. The contention domain stays one container, never the
  /// database map: writers of different keys take distinct metadata rows.
  pub fn share_meta(&self, key: &[u8], mutation_li: &mut Vec<MutationEntry>) {
    let meta_key = self.meta_key_of(key);
    if !mutation_li.iter().any(|entry| entry.key == meta_key) {
      mutation_li.push(MutationEntry::lock(&meta_key));
    }
  }

  /// Builds a meta key from an opaque scan cursor.
  pub(crate) fn meta_key_of_cursor(&self, hash8: &[u8; KEY_HASH_LEN], key: &[u8]) -> Vec<u8> {
    meta_key_hashed(self.tenant_id, self.phys_db.get(), hash8, key)
  }

  /// Starts one optimistic transaction for a read-modify-write command.
  pub async fn begin_txn(&self) -> Result<TiKvTxn<B>> {
    let mut cfg = TxnCfg::optimistic();
    if self.txn_source != 0 {
      cfg.txn_source = self.txn_source;
    }
    let txn = TiKvTxn::begin(self.backend.clone(), cfg, TimeoutBudget::empty()).await?;
    self.last_ts.set(txn.start_ts());
    Ok(txn)
  }

  /// Version of one container write inside an already started transaction.
  ///
  /// The first allocation reuses `alloc`'s transaction start timestamp, cutting
  /// one PD TSO round trip. A transaction that writes two containers (`SMOVE`,
  /// for example) needs a distinct globally unique version for the second one,
  /// so only the first allocation is free.
  pub(crate) async fn next_version_from_txn(
    &self,
    alloc: &mut VersionSeq<'_, B>,
    old: Option<&ValkeyMeta>,
  ) -> Result<u64> {
    let version = if alloc.seq == 0 && alloc.txn.start_ts() != 0 {
      alloc.seq = 1;
      alloc.txn.start_ts()
    } else {
      let version = self.backend.tso().await?;
      alloc.seq = alloc.seq.saturating_add(1);
      version
    };
    if version == 0 || old.is_some_and(|meta| version <= meta.version) {
      return Err(Error::VersionReuse);
    }
    Ok(version)
  }

  /// Version of a single container write inside one transaction.
  pub async fn next_version(&self, txn: &TiKvTxn<B>, old: Option<&ValkeyMeta>) -> Result<u64> {
    let mut alloc = VersionSeq::new(txn);
    self.next_version_from_txn(&mut alloc, old).await
  }

  /// Defers expired cleanup discovered by a foreground read.
  pub(crate) fn defer_expired(&self, expired_li: ExpiredLi) {
    if expired_li.is_empty() {
      return;
    }
    self.deferred_expire.borrow_mut().push(expired_li);
  }

  /// Commits every deferred lazy expiry in one conflict-checked transaction.
  pub(crate) async fn flush_deferred_expire(&self) -> Result<()> {
    let expired_li = {
      let mut pending = self.deferred_expire.borrow_mut();
      if pending.entry_by_key.is_empty() {
        return Ok(());
      }
      pending.take()
    };
    self.purge_expired(&expired_li).await
  }

  /// Reads one reserved system row through `view`.
  pub(crate) async fn view_get_system(
    &self,
    view: &View<'_, B>,
    key: Vec<u8>,
  ) -> Result<Option<Vec<u8>>> {
    self.keyspace.guard_system_key(self.tenant_id, &key)?;
    Ok(self.view_get_raw(view, vec![key]).await?.pop().flatten())
  }

  /// Resolves the physical database of one logical database.
  ///
  /// A missing map row falls back to the identity mapping with epoch zero, so a
  /// tenant that never moved a database keeps working without a bootstrap row.
  pub async fn resolve_db_map(&self, logical_db_id: u64) -> Result<DbMapEntry> {
    let view = self.snapshot_view().await?;
    let key = db_map_key(self.tenant_id, logical_db_id);
    self.keyspace.guard_db_map_key(self.tenant_id, &key)?;
    let raw = self.view_get_system(&view, key).await?;
    db_map_decode(logical_db_id, raw.as_deref())
  }

  /// `SWAPDB`: exchanges the physical databases of two logical databases.
  ///
  /// Both map rows are read and rewritten in one optimistic transaction, so a
  /// swap of two databases with billions of keys costs two metadata writes.
  /// Each swapped entry bumps its epoch, which invalidates every `WATCH`
  /// snapshot and every cached engine of the two databases on every peer.
  pub async fn swap_db(&self, db1: DatabaseId, db2: DatabaseId) -> Result<()> {
    if db1 == db2 {
      return Ok(());
    }
    let key1 = db_map_key(self.tenant_id, db1.get());
    let key2 = db_map_key(self.tenant_id, db2.get());
    self.keyspace.guard_db_map_key(self.tenant_id, &key1)?;
    self.keyspace.guard_db_map_key(self.tenant_id, &key2)?;
    for attempt in 0..DB_MAP_CAS_RETRY {
      let txn = self.begin_txn().await?;
      let view = View::Txn(&txn);
      let raw_li = self
        .view_get_raw(&view, vec![key1.clone(), key2.clone()])
        .await?;
      let entry1 = db_map_decode(db1.get(), raw_li.first().and_then(Option::as_deref))?;
      let entry2 = db_map_decode(db2.get(), raw_li.get(1).and_then(Option::as_deref))?;
      let next1 = DbMapEntry {
        phys: entry2.phys,
        db_epoch: entry1.db_epoch.saturating_add(1),
      };
      let next2 = DbMapEntry {
        phys: entry1.phys,
        db_epoch: entry2.db_epoch.saturating_add(1),
      };
      let mutation_li = vec![
        MutationEntry::put(&key1, &db_map_encode(next1)),
        MutationEntry::put(&key2, &db_map_encode(next2)),
      ];
      match self.commit_rotation(txn, mutation_li, &[db1, db2]).await {
        RotationCommit::Done(_) => {
          let tenant_gen = self.phys_db.get().tenant_gen();
          if self.db_id == db1 {
            self.phys_db.set(next1.phys.with_gen(tenant_gen));
            self.db_epoch.set(next1.db_epoch);
          } else if self.db_id == db2 {
            self.phys_db.set(next2.phys.with_gen(tenant_gen));
            self.db_epoch.set(next2.db_epoch);
          }
          return Ok(());
        }
        RotationCommit::Retry if attempt + 1 < DB_MAP_CAS_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty()).await?;
        }
        RotationCommit::Retry => return Err(Error::DbEpochMismatch),
        RotationCommit::Fatal(err) => return Err(err),
      }
    }
    Err(Error::DbEpochMismatch)
  }

  /// Scans one logical user range through `view`.
  pub async fn view_scan(
    &self,
    view: &View<'_, B>,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<KeyValue>> {
    self
      .view_scan_phys(view, self.phys_db.get(), begin, end, limit)
      .await
  }

  /// Scans one logical user range of an explicit physical database.
  pub async fn view_scan_phys(
    &self,
    view: &View<'_, B>,
    phys: PhysDb,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<KeyValue>> {
    self
      .keyspace
      .guard_user_range(self.tenant_id, phys, begin, end)?;
    match view {
      View::Snapshot { ts, mode } => Ok(
        self
          .backend
          .scan(ScanReq {
            begin: begin.to_vec(),
            end: end.to_vec(),
            limit,
            ts: *ts,
            mode: *mode,
            busy_threshold_ms: 0,
            not_fill_cache: false,
            request_source: "valkey".into(),
            budget: TimeoutBudget::empty(),
            now: Instant::now(),
          })
          .await?,
      ),
      View::Txn(txn) => Ok(txn.scan(begin, end, limit).await?),
    }
  }

  /// Scans one logical user range in descending key order through `view`.
  pub async fn view_scan_reverse(
    &self,
    view: &View<'_, B>,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<KeyValue>> {
    self
      .keyspace
      .guard_user_range(self.tenant_id, self.phys_db.get(), begin, end)?;
    match view {
      View::Snapshot { ts, mode } => Ok(
        self
          .backend
          .scan_reverse(ScanReq {
            begin: begin.to_vec(),
            end: end.to_vec(),
            limit,
            ts: *ts,
            mode: *mode,
            busy_threshold_ms: 0,
            not_fill_cache: false,
            request_source: "valkey".into(),
            budget: TimeoutBudget::empty(),
            now: Instant::now(),
          })
          .await?,
      ),
      View::Txn(txn) => Ok(txn.scan_reverse(begin, end, limit).await?),
    }
  }

  /// Loads metadata rows through `view` without applying lazy expiry.
  pub async fn fetch_meta_view(
    &self,
    view: &View<'_, B>,
    key_li: &[Vec<u8>],
  ) -> Result<Vec<Option<ValkeyMeta>>> {
    let meta_key_li: Vec<Vec<u8>> = key_li.iter().map(|key| self.meta_key_of(key)).collect();
    let value_li = self.view_get_li(view, meta_key_li).await?;
    let mut meta_li = Vec::with_capacity(value_li.len());
    for value in value_li {
      match value {
        Some(raw) => meta_li.push(Some(decode_meta(&raw)?)),
        None => meta_li.push(None),
      }
    }
    Ok(meta_li)
  }

  /// Loads metadata rows through `view`, splitting out expired containers.
  ///
  /// Expired slots become `None` and their metadata is returned so the caller
  /// can either discard it inside the same transaction or clean it up in a
  /// separate conflict-checked transaction.
  pub async fn load_meta_view(&self, view: &View<'_, B>, key_li: &[Vec<u8>]) -> Result<MetaLoad> {
    let mut meta_li = self.fetch_meta_view(view, key_li).await?;
    let mut ttl_relevant = false;
    for meta in meta_li.iter().flatten() {
      if meta.expire_at_ms != 0 || hash_has_deadline(meta)? {
        ttl_relevant = true;
        break;
      }
    }
    let now = self.expiry_now_ms(view, ttl_relevant).await?;
    let mut expired_li = Vec::new();
    for (key, slot) in key_li.iter().zip(meta_li.iter_mut()) {
      let expired = match slot.as_ref() {
        Some(meta) => is_expired(meta, now) || hash_all_expired(meta, now)?,
        None => false,
      };
      if !expired {
        continue;
      }
      if let Some(meta) = slot.take() {
        expired_li.push((key.clone(), meta));
      }
    }
    Ok((meta_li, expired_li))
  }

  /// Expiry clock of one read view.
  ///
  /// A checked point read reuses its cached snapshot timestamp, so its
  /// `now_ms` stops advancing whenever the engine sees no newer TSO. That is
  /// harmless for data consistency but would keep an already expired key
  /// readable, so a read that actually loads a TTL asks PD for a fresh
  /// timestamp first. A transaction view and a leader snapshot already carry
  /// a current timestamp and never pay the extra round trip.
  pub(crate) async fn expiry_now_ms(&self, view: &View<'_, B>, ttl_relevant: bool) -> Result<u64> {
    if let Some(clock) = self.clock {
      return Ok(clock());
    }
    if !ttl_relevant {
      return Ok(view.now_ms());
    }
    match view {
      View::Snapshot { mode, .. } if *mode == ReadMode::RcCheckTs => {
        let ts = self.backend.tso().await?;
        self.last_ts.set(ts);
        Ok(tso_physical_ms(ts))
      }
      _ => Ok(view.now_ms()),
    }
  }

  /// Deletes containers that were already expired in one fresh transaction.
  ///
  /// The re-read makes the cleanup conflict checked: a container replaced by a
  /// concurrent writer is no longer expired and is left untouched.
  pub(crate) async fn purge_expired(&self, expired_li: &[ExpiredEntry]) -> Result<()> {
    if expired_li.is_empty() {
      return Ok(());
    }
    let key_li: Vec<Vec<u8>> = expired_li.iter().map(|(key, _)| key.clone()).collect();
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (_, still_expired) = self.load_meta_view(&view, &key_li).await?;
    let mut mutation_li = Vec::new();
    for (key, meta) in &still_expired {
      self.push_drop(key, meta, &mut mutation_li).await?;
    }
    self.finish_txn(txn, mutation_li).await
  }

  /// Reads the full value of one string container through `view`.
  pub(crate) async fn read_value_view(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
  ) -> Result<Vec<u8>> {
    match meta.encoding_tag() {
      STRING_ENC_INLINE => {
        let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
        if len != meta.ext_header.len() {
          return Err(Error::CorruptMeta);
        }
        Ok(meta.ext_header.clone())
      }
      STRING_ENC_INT64 => Ok(int64_text(meta)?.into_bytes()),
      STRING_ENC_CHUNKED => self.read_chunked_view(view, meta).await,
      _ => Err(Error::CorruptMeta),
    }
  }

  /// Reads the inclusive byte range of one string container through `view`.
  pub(crate) async fn read_slice_view(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    begin: usize,
    last: usize,
  ) -> Result<Vec<u8>> {
    if begin > last {
      return Ok(Vec::new());
    }
    match meta.encoding_tag() {
      STRING_ENC_INLINE => {
        let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
        if len != meta.ext_header.len() {
          return Err(Error::CorruptMeta);
        }
        Ok(
          meta
            .ext_header
            .get(begin..=last)
            .ok_or(Error::CorruptMeta)?
            .to_vec(),
        )
      }
      STRING_ENC_INT64 => {
        let text = int64_text(meta)?;
        Ok(
          text
            .as_bytes()
            .get(begin..=last)
            .ok_or(Error::CorruptMeta)?
            .to_vec(),
        )
      }
      STRING_ENC_CHUNKED => self.read_chunk_slice_view(view, meta, begin, last).await,
      _ => Err(Error::CorruptMeta),
    }
  }

  /// Splits one logical meta key into its hash and user key bytes.
  pub(crate) fn split_meta_key<'a>(&self, key: &'a [u8]) -> Result<MetaSplit<'a>> {
    let parsed = parse_meta_key(key).ok_or(Error::Namespace)?;
    if parsed.tenant_id != self.tenant_id || parsed.phys_db != self.phys_db.get() {
      return Err(Error::Namespace);
    }
    Ok((parsed.hash, parsed.key))
  }
}

/// Hash prefix and user bytes of one logical meta key.
pub(crate) type MetaSplit<'a> = ([u8; KEY_HASH_LEN], &'a [u8]);

/// Last occurrence index of every distinct key in one multi-key write.
///
/// Valkey applies duplicate keys in argument order and keeps the last value,
/// so callers only materialise the final occurrence of each key.
pub(crate) fn pair_last_index_li(pair_li: &[KeyValue]) -> Vec<usize> {
  let mut last_idx: HashMap<&[u8], usize> = HashMap::with_capacity(pair_li.len());
  for (idx, (key, _)) in pair_li.iter().enumerate() {
    last_idx.insert(key.as_slice(), idx);
  }
  let mut idx_li: Vec<usize> = last_idx.into_values().collect();
  idx_li.sort_unstable();
  idx_li
}

/// Whether one container TTL already elapsed.
pub(crate) fn is_expired(meta: &ValkeyMeta, now_ms: u64) -> bool {
  meta.expire_at_ms != 0 && meta.expire_at_ms <= now_ms
}

pub use crate::number::int64_value;
