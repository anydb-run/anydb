//! Shared engine state and low-level physical row access.
//!
//! A mutation reads and writes through one optimistic transaction: the
//! metadata row is part of the transaction read set, so a concurrent writer of
//! the same container forces a prewrite conflict instead of a lost update.
//! Read-only commands use one snapshot timestamp for both the metadata row and
//! its chunk rows, so a value is never assembled from two snapshots.

use core::cell::{Cell, RefCell};
use std::time::Instant;

use anydb_base::{DatabaseId, TenantId, TimeoutBudget, tso_physical_ms};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq, TiKvTxn, TxnCfg};
use ihash::{HashMap, HashMapExt};

use crate::{
  Error, Result, ValkeyKeyspace, ValkeyMeta, ValkeyType, db_map_decode, decode_meta, encode_meta,
  gc::GcTask,
  hash_meta::hash_all_expired,
  key::{
    KEY_HASH_LEN, KeyValue, META_TAG, STRING_CHUNK_BYTES, STRING_MAX_BYTES, SYS_VALKEY_GC,
    SYS_VALKEY_PREFIX_LI, chunk_key, db_prefix, meta_key, meta_key_hashed,
  },
  meta::{STRING_ENC_CHUNKED, STRING_ENC_INLINE, STRING_ENC_INT64, STRING_INT64_BYTES},
  number::parse_i64,
  store_ctx::{DeferredExpire, ExpiredEntry, ExpiredList, MetaLoad, VersionSeq},
  system_key::{DbMapEntry, db_map_key},
};

/// Odd additive step of the local sampling seed (golden ratio).
const SAMPLE_SEED_STEP: u64 = 0x9e37_79b9_7f4a_7c15;

/// Engine bound to one tenant and database of a Valkey keyspace.
pub struct ValkeyStore<B> {
  pub(crate) backend: B,
  pub(crate) keyspace: ValkeyKeyspace,
  pub(crate) tenant_id: TenantId,
  pub(crate) db_id: DatabaseId,
  /// Test-only wall-clock override; production derives time from the snapshot
  /// or transaction TSO so every core agrees on expiry without a local clock.
  clock: Option<fn() -> u64>,
  /// Latest PD TSO observed by this engine, used to stamp GC enqueue times.
  last_ts: Cell<u64>,
  /// Monotonic local seed of the sampling commands.
  ///
  /// A per-engine counter keeps `RANDOMKEY` varied without spending a TSO round
  /// trip; it is atomic-free because the engine is not shared across threads.
  sample_seed: Cell<u64>,
  /// Largest string or JSON document stored inline in its metadata row.
  inline_max_byte: usize,
  /// Expired containers discovered by a foreground read.
  ///
  /// Read commands return immediately and leave their cleanup here; the next
  /// GC drain revalidates and removes them in the background. Entries are
  /// deduplicated by key and the queue is bounded, so a hot read path cannot
  /// accumulate an unbounded backlog of repeated GC mutations.
  deferred_expire: RefCell<DeferredExpire>,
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
  /// Standalone snapshot timestamp.
  Snapshot(u64),
  /// Transaction snapshot used by read-modify-write commands.
  Txn(&'a TiKvTxn<B>),
}

impl<B: KvClient + 'static> View<'_, B> {
  /// Snapshot timestamp of this view.
  #[inline]
  pub(crate) fn start_ts(&self) -> u64 {
    match self {
      Self::Snapshot(ts) => *ts,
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
      clock: None,
      last_ts: Cell::new(0),
      sample_seed: Cell::new(SAMPLE_SEED_STEP),
      inline_max_byte: STRING_CHUNK_BYTES,
      deferred_expire: RefCell::new(DeferredExpire::default()),
    })
  }

  /// Sets the largest value stored inline in its metadata row.
  ///
  /// The physical chunk width is the hard upper bound, so a larger configured
  /// value is clamped instead of producing an oversized metadata row.
  #[must_use]
  pub fn with_inline_max_byte(mut self, inline_max_byte: usize) -> Self {
    self.inline_max_byte = inline_max_byte.clamp(1, STRING_CHUNK_BYTES);
    self
  }

  /// Largest value stored inline in its metadata row.
  #[inline]
  #[must_use]
  pub fn inline_max_byte(&self) -> usize {
    self.inline_max_byte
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

  /// PD TSO physical milliseconds at the latest observed snapshot.
  #[inline]
  pub(crate) fn gc_enqueued_ms(&self) -> u64 {
    tso_physical_ms(self.last_ts.get())
  }

  /// Latest PD TSO observed by this engine.
  #[inline]
  pub(crate) fn last_ts(&self) -> u64 {
    self.last_ts.get()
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
    meta_key(self.tenant_id, self.db_id, key)
  }

  /// Pins the metadata row of one container with a shared lock.
  ///
  /// External-row writers (`HSET`/`HDEL`/`SADD`/`SREM`/`SPOP`/`ZADD`/`ZREM`/
  /// `LSET`/AutoID) do not rewrite the metadata row, so without this lock a
  /// concurrent `DEL` or lazy expiry could delete the row and strand the rows
  /// they commit. A shared lock lets independent writers coexist while an
  /// exclusive metadata delete still conflicts.
  pub fn share_meta(&self, key: &[u8], mutation_li: &mut Vec<MutationEntry>) {
    let meta_key = self.meta_key_of(key);
    if !mutation_li.iter().any(|entry| entry.key == meta_key) {
      mutation_li.push(MutationEntry::shared_lock(&meta_key));
    }
  }

  /// Builds a meta key from an opaque scan cursor.
  pub(crate) fn meta_key_of_cursor(&self, hash8: &[u8; KEY_HASH_LEN], key: &[u8]) -> Vec<u8> {
    meta_key_hashed(self.tenant_id, self.db_id, hash8, key)
  }

  /// Starts one optimistic transaction for a read-modify-write command.
  pub async fn begin_txn(&self) -> Result<TiKvTxn<B>> {
    let txn = TiKvTxn::begin(
      self.backend.clone(),
      TxnCfg::optimistic(),
      TimeoutBudget::empty(),
    )
    .await?;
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
  pub(crate) fn defer_expired(&self, expired_li: ExpiredList) {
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

  /// Captures one standalone read snapshot.
  pub async fn snapshot_view(&self) -> Result<View<'static, B>> {
    let ts = self.backend.tso().await?;
    self.last_ts.set(ts);
    Ok(View::Snapshot(ts))
  }

  /// Reads one batch of logical user rows through `view`.
  pub async fn view_get_li(
    &self,
    view: &View<'_, B>,
    key_li: Vec<Vec<u8>>,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    for key in &key_li {
      self
        .keyspace
        .guard_user_key(self.tenant_id, self.db_id, key)?;
    }
    self.view_get_raw(view, key_li).await
  }

  /// Reads one batch of already validated rows through `view`.
  pub(crate) async fn view_get_raw(
    &self,
    view: &View<'_, B>,
    key_li: Vec<Vec<u8>>,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    match view {
      View::Snapshot(ts) => Ok(
        self
          .backend
          .get(GetReq {
            key_li,
            ts: *ts,
            mode: ReadMode::Leader,
            budget: TimeoutBudget::empty(),
            now: Instant::now(),
            request_source: None,
          })
          .await?,
      ),
      View::Txn(txn) => Ok(txn.batch_get(&key_li).await?),
    }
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
      .keyspace
      .guard_user_range(self.tenant_id, self.db_id, begin, end)?;
    match view {
      View::Snapshot(ts) => Ok(
        self
          .backend
          .scan(ScanReq {
            begin: begin.to_vec(),
            end: end.to_vec(),
            limit,
            ts: *ts,
            mode: ReadMode::Leader,
            busy_threshold_ms: 0,
            not_fill_cache: false,
            request_source: "internal_valkey".into(),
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
      .guard_user_range(self.tenant_id, self.db_id, begin, end)?;
    match view {
      View::Snapshot(ts) => Ok(
        self
          .backend
          .scan_reverse(ScanReq {
            begin: begin.to_vec(),
            end: end.to_vec(),
            limit,
            ts: *ts,
            mode: ReadMode::Leader,
            busy_threshold_ms: 0,
            not_fill_cache: false,
            request_source: "internal_valkey".into(),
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
    let now = self.now_ms(view);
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
      self.push_drop(key, meta, &mut mutation_li)?;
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

  /// Appends a meta delete plus its GC task to one mutation batch.
  pub fn push_drop(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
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
    self.push_gc_task(meta.version, self.gc_enqueued_ms(), mutation_li)
  }

  /// Queues one abandoned container version for background cleanup.
  pub(crate) async fn enqueue_gc_version(&self, version: u64) -> Result<()> {
    let mut mutation_li = Vec::new();
    self.push_gc_task(version, self.gc_enqueued_ms(), &mut mutation_li)?;
    self.commit(mutation_li).await
  }

  /// Appends the GC task of one explicit container version.
  pub fn push_gc_task(
    &self,
    version: u64,
    enqueued_ts: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let task = GcTask::new(self.tenant_id, self.db_id, version, enqueued_ts);
    let key = task.key();
    self
      .keyspace
      .guard_gc_key(self.tenant_id, self.db_id, &key)?;
    mutation_li.push(MutationEntry::put(&key, &task.encode()));
    Ok(())
  }

  /// Builds the metadata and chunk mutations of one string write.
  ///
  /// The version is the start timestamp of the transaction that read the old
  /// metadata; it is unique across the keyspace, which keeps one
  /// `[V{ver}, V{ver + 1})` interval from touching another container's rows.
  /// A canonical `i64` result takes the `STRING_ENC_INT64` fast path so an
  /// increment costs one 8-byte metadata mutation.
  pub(crate) fn push_write(
    &self,
    key: &[u8],
    old: Option<&ValkeyMeta>,
    value: &[u8],
    opt: WriteOpt,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    if value.len() > STRING_MAX_BYTES {
      return Err(Error::TooLarge);
    }
    if opt.version == 0 || old.is_some_and(|meta| opt.version <= meta.version) {
      return Err(Error::VersionReuse);
    }
    let exact_len = i64::try_from(value.len()).map_err(|_| Error::TooLarge)?;
    let meta = if let Ok(number) = parse_i64(value) {
      ValkeyMeta {
        kind: ValkeyType::String,
        version: opt.version,
        expire_at_ms: opt.expire_at_ms,
        encoding: STRING_ENC_INT64,
        len_mode: 0,
        exact_len,
        ext_header: number.to_be_bytes().to_vec(),
      }
    } else {
      let inline = value.len() <= self.inline_max_byte;
      ValkeyMeta {
        kind: ValkeyType::String,
        version: opt.version,
        expire_at_ms: opt.expire_at_ms,
        encoding: if inline {
          STRING_ENC_INLINE
        } else {
          STRING_ENC_CHUNKED
        },
        len_mode: 0,
        exact_len,
        ext_header: if inline { value.to_vec() } else { Vec::new() },
      }
    };
    let meta_key = self.meta_key_of(key);
    mutation_li.push(MutationEntry::put(&meta_key, &encode_meta(&meta)?));
    if meta.encoding_tag() == STRING_ENC_CHUNKED {
      for (idx, chunk) in value.chunks(STRING_CHUNK_BYTES).enumerate() {
        let idx = u32::try_from(idx).map_err(|_| Error::TooLarge)?;
        let chunk_key = chunk_key(self.tenant_id, self.db_id, opt.version, idx);
        mutation_li.push(MutationEntry::put(&chunk_key, chunk));
      }
    }
    if let Some(meta) = old {
      self.push_gc(meta, mutation_li)?;
    }
    Ok(())
  }

  /// Commits one mutation batch read through `txn` and closes it.
  pub async fn finish_txn(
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

  /// Commits one mutation batch without a preceding transaction read.
  pub(crate) async fn commit(&self, mutation_li: Vec<MutationEntry>) -> Result<()> {
    if mutation_li.is_empty() {
      return Ok(());
    }
    let txn = self.begin_txn().await?;
    self.finish_txn(txn, mutation_li).await
  }

  /// Rejects mutations outside the user and per-database GC namespaces.
  fn validate_mutation_li(&self, mutation_li: &[MutationEntry]) -> Result<()> {
    for entry in mutation_li {
      if entry.key.starts_with(SYS_VALKEY_GC) {
        self
          .keyspace
          .guard_gc_key(self.tenant_id, self.db_id, &entry.key)?;
      } else if SYS_VALKEY_PREFIX_LI
        .iter()
        .any(|prefix| entry.key.starts_with(prefix))
      {
        self.keyspace.guard_system_key(self.tenant_id, &entry.key)?;
      } else {
        self
          .keyspace
          .guard_user_key(self.tenant_id, self.db_id, &entry.key)?;
      }
    }
    Ok(())
  }

  /// Splits one logical meta key into its hash and user key bytes.
  pub(crate) fn split_meta_key<'a>(&self, key: &'a [u8]) -> Result<MetaSplit<'a>> {
    let prefix = db_prefix(self.tenant_id, self.db_id);
    let raw = key
      .strip_prefix(prefix.as_slice())
      .ok_or(Error::Namespace)?;
    if raw.first() != Some(&META_TAG) {
      return Err(Error::Namespace);
    }
    let body = raw.get(1..).ok_or(Error::CorruptMeta)?;
    let hash8: [u8; KEY_HASH_LEN] = body
      .get(..KEY_HASH_LEN)
      .ok_or(Error::CorruptMeta)?
      .try_into()
      .map_err(|_| Error::CorruptMeta)?;
    let user = body.get(KEY_HASH_LEN..).ok_or(Error::CorruptMeta)?;
    Ok((hash8, user))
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

/// Decimal text of one inline `STRING_ENC_INT64` value.
pub(crate) fn int64_text(meta: &ValkeyMeta) -> Result<String> {
  Ok(int64_value(meta)?.to_string())
}

/// Decoded value of one inline `STRING_ENC_INT64` metadata row.
///
/// The eight big-endian header bytes are decoded in place, so an integer read
/// does not allocate an intermediate `String` or parse it back.
pub fn int64_value(meta: &ValkeyMeta) -> Result<i64> {
  let raw: [u8; STRING_INT64_BYTES] = meta
    .ext_header
    .as_slice()
    .try_into()
    .map_err(|_| Error::CorruptMeta)?;
  Ok(i64::from_be_bytes(raw))
}
