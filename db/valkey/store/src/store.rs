//! Shared engine state and low-level physical row access.
//!
//! A mutation reads and writes through one optimistic transaction: the
//! metadata row is part of the transaction read set, so a concurrent writer of
//! the same container forces a prewrite conflict instead of a lost update.
//! Read-only commands use one snapshot timestamp for both the metadata row and
//! its chunk rows, so a value is never assembled from two snapshots.

use core::cell::Cell;
use std::time::Instant;

use anydb_base::{DatabaseId, TenantId, TimeoutBudget, tso_physical_ms};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq, TiKvTxn, TxnCfg};
use ihash::{HashMap, HashMapExt};

use crate::{
  Error, Result, ValkeyKeyspace, ValkeyMeta, ValkeyType, decode_meta, encode_meta,
  gc::GcTask,
  key::{
    INLINE_MAX_BYTES, KEY_HASH_LEN, KeyValue, META_TAG, STRING_CHUNK_BYTES, STRING_MAX_BYTES,
    SYS_VALKEY_GC, chunk_end, chunk_key, chunk_start, db_prefix, meta_key, meta_key_hashed,
  },
  meta::{STRING_ENC_CHUNKED, STRING_ENC_INLINE},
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
}

/// Read view shared by metadata and chunk row reads.
pub(crate) enum View<'a, B: KvClient + 'static> {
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
    })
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
  pub(crate) fn now_ms(&self, view: &View<'_, B>) -> u64 {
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
  pub(crate) fn share_meta(&self, key: &[u8], mutation_li: &mut Vec<MutationEntry>) {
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

  /// Allocates one container version newer than the replaced metadata.
  pub(crate) async fn next_version(&self, old: Option<&ValkeyMeta>) -> Result<u64> {
    let version = self.backend.tso().await?;
    self.last_ts.set(version);
    if version == 0 || old.is_some_and(|meta| version <= meta.version) {
      return Err(Error::VersionReuse);
    }
    Ok(version)
  }

  /// Captures one standalone read snapshot.
  pub(crate) async fn snapshot_view(&self) -> Result<View<'static, B>> {
    let ts = self.backend.tso().await?;
    self.last_ts.set(ts);
    Ok(View::Snapshot(ts))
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
  pub(crate) async fn view_scan(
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

  /// Loads metadata rows through `view` without applying lazy expiry.
  pub(crate) async fn fetch_meta_view(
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
  pub(crate) async fn load_meta_view(
    &self,
    view: &View<'_, B>,
    key_li: &[Vec<u8>],
  ) -> Result<(Vec<Option<ValkeyMeta>>, Vec<(Vec<u8>, ValkeyMeta)>)> {
    let mut meta_li = self.fetch_meta_view(view, key_li).await?;
    let now = self.now_ms(view);
    let mut expired_li = Vec::new();
    for (key, slot) in key_li.iter().zip(meta_li.iter_mut()) {
      let expired = slot.as_ref().is_some_and(|meta| is_expired(meta, now));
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
  pub(crate) async fn purge_expired(&self, expired_li: &[(Vec<u8>, ValkeyMeta)]) -> Result<()> {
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
      STRING_ENC_CHUNKED => self.read_chunked_view(view, meta).await,
      _ => Err(Error::CorruptMeta),
    }
  }

  /// Reads and validates every chunk of one external string version.
  async fn read_chunked_view(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> Result<Vec<u8>> {
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    if len <= INLINE_MAX_BYTES {
      return Err(Error::CorruptMeta);
    }
    let total_chunk = len.div_ceil(STRING_CHUNK_BYTES);
    let begin = chunk_start(self.tenant_id, self.db_id, meta.version);
    let end = chunk_end(self.tenant_id, self.db_id, meta.version);
    let pair_li = self
      .view_scan(
        view,
        &begin,
        &end,
        u32::try_from(total_chunk).map_err(|_| Error::TooLarge)?,
      )
      .await?;
    self.collect_chunk_li(meta, pair_li, 0, total_chunk)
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
      STRING_ENC_CHUNKED => self.read_chunk_slice_view(view, meta, begin, last).await,
      _ => Err(Error::CorruptMeta),
    }
  }

  /// Reads the overlapping chunks of one external string range.
  async fn read_chunk_slice_view(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    begin: usize,
    last: usize,
  ) -> Result<Vec<u8>> {
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    if last >= len {
      return Err(Error::CorruptMeta);
    }
    let first_idx = begin / STRING_CHUNK_BYTES;
    let last_idx = last / STRING_CHUNK_BYTES;
    let chunk_cnt = last_idx - first_idx + 1;
    let first_key = chunk_key(
      self.tenant_id,
      self.db_id,
      meta.version,
      u32::try_from(first_idx).map_err(|_| Error::TooLarge)?,
    );
    let end = chunk_end(self.tenant_id, self.db_id, meta.version);
    let pair_li = self
      .view_scan(
        view,
        &first_key,
        &end,
        u32::try_from(chunk_cnt).map_err(|_| Error::TooLarge)?,
      )
      .await?;
    let out = self.collect_chunk_li(meta, pair_li, first_idx, chunk_cnt)?;
    let off = begin - first_idx * STRING_CHUNK_BYTES;
    let end_off = last - first_idx * STRING_CHUNK_BYTES;
    out
      .get(off..=end_off)
      .map(<[u8]>::to_vec)
      .ok_or(Error::CorruptChunk)
  }

  /// Validates and concatenates a contiguous chunk sequence.
  fn collect_chunk_li(
    &self,
    meta: &ValkeyMeta,
    pair_li: Vec<KeyValue>,
    first_idx: usize,
    chunk_cnt: usize,
  ) -> Result<Vec<u8>> {
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    let total_chunk = len.div_ceil(STRING_CHUNK_BYTES);
    if chunk_cnt == 0
      || first_idx
        .checked_add(chunk_cnt)
        .is_none_or(|end| end > total_chunk)
      || pair_li.len() != chunk_cnt
    {
      return Err(Error::CorruptChunk);
    }
    let first_key = chunk_key(
      self.tenant_id,
      self.db_id,
      meta.version,
      u32::try_from(first_idx).map_err(|_| Error::TooLarge)?,
    );
    let base_len = first_key.len() - 4;
    let mut out = Vec::with_capacity(chunk_cnt.saturating_mul(STRING_CHUNK_BYTES));
    for (position, (key, value)) in pair_li.into_iter().enumerate() {
      let idx = first_idx + position;
      if key.len() != first_key.len() || key.get(..base_len) != first_key.get(..base_len) {
        return Err(Error::CorruptChunk);
      }
      let idx_raw: [u8; 4] = key
        .get(base_len..)
        .and_then(|raw| raw.try_into().ok())
        .ok_or(Error::CorruptChunk)?;
      let key_idx =
        usize::try_from(u32::from_be_bytes(idx_raw)).map_err(|_| Error::CorruptChunk)?;
      if key_idx != idx {
        return Err(Error::CorruptChunk);
      }
      let expected = if idx + 1 == total_chunk {
        len - idx * STRING_CHUNK_BYTES
      } else {
        STRING_CHUNK_BYTES
      };
      if value.len() != expected {
        return Err(Error::CorruptChunk);
      }
      out.extend_from_slice(&value);
    }
    Ok(out)
  }

  /// Appends a meta delete plus its GC task to one mutation batch.
  pub(crate) fn push_drop(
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

  /// Builds the metadata and chunk mutations of one string write.
  ///
  /// The new version comes from the cluster TSO. Versions must be unique across
  /// every container of the keyspace; that uniqueness is what keeps one
  /// `[V{ver}, V{ver + 1})` interval from touching another container's rows.
  pub(crate) async fn push_write(
    &self,
    key: &[u8],
    old: Option<&ValkeyMeta>,
    value: &[u8],
    expire_at_ms: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    if value.len() > STRING_MAX_BYTES {
      return Err(Error::TooLarge);
    }
    let version = self.backend.tso().await?;
    self.last_ts.set(version);
    if version == 0 || old.is_some_and(|meta| version <= meta.version) {
      return Err(Error::VersionReuse);
    }
    let exact_len = i64::try_from(value.len()).map_err(|_| Error::TooLarge)?;
    let inline = value.len() <= INLINE_MAX_BYTES;
    let encoding = if inline {
      STRING_ENC_INLINE
    } else {
      STRING_ENC_CHUNKED
    };
    let ext_header = if inline { value.to_vec() } else { Vec::new() };
    let meta = ValkeyMeta {
      kind: ValkeyType::String,
      version,
      expire_at_ms,
      encoding,
      len_mode: 0,
      exact_len,
      ext_header,
    };
    let meta_key = self.meta_key_of(key);
    mutation_li.push(MutationEntry::put(&meta_key, &encode_meta(&meta)?));
    if !inline {
      for (idx, chunk) in value.chunks(STRING_CHUNK_BYTES).enumerate() {
        let idx = u32::try_from(idx).map_err(|_| Error::TooLarge)?;
        let chunk_key = chunk_key(self.tenant_id, self.db_id, version, idx);
        mutation_li.push(MutationEntry::put(&chunk_key, chunk));
      }
    }
    if let Some(meta) = old {
      self.push_gc(meta, mutation_li)?;
    }
    Ok(version)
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
