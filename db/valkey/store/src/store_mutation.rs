//! Mutation batching shared by every container command.
//!
//! A command reads through one optimistic transaction, appends its metadata,
//! data and GC mutations to one batch and commits that batch through the same
//! transaction. [`crate::TxnHook`] runs after the batch is staged and appends
//! the secondary-index rows through that same transaction, so a container write
//! and its index commit at one timestamp.

use core::{result::Result as CoreResult, slice};

use anydb_base::{DatabaseId, cpu};
use anydb_kv::{KvClient, MutOp, MutationEntry, ReadMode, TiKvTxn};

use crate::{
  DbFence, DbMapLease, Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType,
  counter::is_sharded_counter_container,
  encode_meta,
  gc::GcTask,
  key::{
    COUNTER_SHARD_CNT, STRING_CHUNK_BYTES, STRING_MAX_BYTES, SYS_VALKEY_GC, SYS_VALKEY_PREFIX_LI,
    chunk_key, counter_slot_key, meta_key, parse_gc_key, parse_user_key_scope,
  },
  meta::{STRING_ENC_CHUNKED, STRING_ENC_INLINE, STRING_ENC_INT64},
  number::parse_i64,
  phys_db::PhysDb,
  store::{View, WriteOpt},
  system_key::{
    db_dir_decode, db_dir_encode, db_dir_key, db_map_decode, db_map_encode, db_map_key,
  },
  write_commit::record_write_commit,
};

/// Fence rows and write-attribution databases of one fenced transaction commit.
pub(crate) struct CommitScope<'a> {
  pub(crate) fence_li: &'a [DbFence],
  pub(crate) write_db_li: &'a [DatabaseId],
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Acquires the [`DbMapLease`] of the bound logical database.
  ///
  /// The lease re-reads the `SYS_VALKEY_DB_MAP` row at a fresh leader
  /// timestamp, so a caller that stages a cross-database write holds the same
  /// validation and lease window a fenced foreground write gets. A rotation
  /// that committed before this read is observed through the returned entry;
  /// one that commits afterwards invalidates the lease through
  /// [`DbMapLease::covers`].
  pub async fn acquire_db_map_lease(&self) -> Result<DbMapLease> {
    let ts = self.backend.tso().await?;
    let logical_db_id = self.db_id.get();
    let key = db_map_key(self.tenant_id, logical_db_id);
    self.keyspace.guard_db_map_key(self.tenant_id, &key)?;
    let raw = self
      .view_get_raw(
        &View::Snapshot {
          ts,
          mode: ReadMode::Leader,
        },
        vec![key],
      )
      .await?
      .pop()
      .flatten();
    let entry = db_map_decode(logical_db_id, raw.as_deref())?;
    Ok(DbMapLease {
      logical_db_id,
      entry,
      acquired_ts: ts,
    })
  }

  /// Appends a meta delete plus its GC tasks to one mutation batch.
  ///
  /// A stream owns independent group and consumer versions that are not part
  /// of its [version, version + 1) interval, so the drop additionally scans the
  /// group family and queues every pending-list version. Other encodings queue
  /// their single external interval directly.
  pub async fn push_drop(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    self
      .push_drop_db(self.phys_db.get(), key, meta, mutation_li)
      .await
  }

  /// Appends a meta delete plus its GC tasks in one explicit database.
  ///
  /// Cross-database commands address the destination metadata and GC queue of
  /// `db_id` while still reading the source through the bound database.
  pub async fn push_drop_db(
    &self,
    phys: PhysDb,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let meta_key = meta_key(self.tenant_id, phys, key);
    match mutation_li
      .iter_mut()
      .rev()
      .find(|entry| entry.key == meta_key)
    {
      Some(entry) => {
        entry.op = MutOp::Delete;
        entry.value.clear();
      }
      None => mutation_li.push(MutationEntry::delete(&meta_key)),
    }
    self.push_gc_db(phys, meta, mutation_li).await
  }

  /// Appends the GC tasks of one discarded external version.
  pub(crate) async fn push_gc(
    &self,
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    self.push_gc_db(self.phys_db.get(), meta, mutation_li).await
  }

  /// Appends the GC tasks of one discarded external version in `db_id`.
  ///
  /// A stream's consumer groups, consumers and pending lists live in their own
  /// version intervals, so the group family is scanned at a fresh snapshot and
  /// every owned version is queued alongside the stream interval itself.
  pub(crate) async fn push_gc_db(
    &self,
    phys: PhysDb,
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    if !meta.owns_external_rows() {
      return Ok(());
    }
    self.push_counter_retire(phys, meta, mutation_li);
    if meta.kind == ValkeyType::Stream {
      let view = self.snapshot_view().await?;
      self
        .push_stream_gc_of(&view, phys, meta, mutation_li)
        .await?;
    }
    self.push_gc_task_db(phys, meta.version, self.gc_enqueue_ts(), mutation_li)
  }

  /// Deletes every counter shard of a retiring sharded container so concurrent
  /// slot writers cannot strand rows under a deleted or replaced version.
  fn push_counter_retire(
    &self,
    phys: PhysDb,
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    if !is_sharded_counter_container(meta) {
      return;
    }
    for slot in 0..COUNTER_SHARD_CNT {
      let slot_key = counter_slot_key(self.tenant_id, phys, meta.version, slot);
      match mutation_li.iter_mut().find(|entry| entry.key == slot_key) {
        Some(entry) => {
          entry.op = MutOp::Delete;
          entry.value.clear();
        }
        None => mutation_li.push(MutationEntry::delete(&slot_key)),
      }
    }
  }

  /// Appends the GC task of one explicit container version.
  pub fn push_gc_task(
    &self,
    version: u64,
    enqueued_ts: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    self.push_gc_task_db(self.phys_db.get(), version, enqueued_ts, mutation_li)
  }

  /// Appends the GC task of one explicit container version in `db_id`.
  ///
  /// `enqueued_ts` is the complete 64-bit start TSO the task is ordered by,
  /// observed when the staging transaction began. The stamp must be current
  /// and untruncated: a stale or millisecond-truncated value would let the
  /// drain release the version before the lease window of an in-flight writer
  /// closed. That the writer commits inside the window is a premise, not
  /// something this call enforces; `r4f2a` binds it through
  /// [`DbMapLease::covers`].
  pub fn push_gc_task_db(
    &self,
    phys: PhysDb,
    version: u64,
    enqueued_ts: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let task = GcTask::new(self.tenant_id, phys, version, enqueued_ts);
    let key = task.key()?;
    self.guard_gc_task_row(phys, &key)?;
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
  pub(crate) async fn push_write(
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
      let inline = self.inline_fit(value.len());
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
        let chunk_key = chunk_key(self.tenant_id, self.phys_db.get(), opt.version, idx);
        mutation_li.push(MutationEntry::put(&chunk_key, chunk));
      }
    }
    if let Some(meta) = old {
      self.push_gc(meta, mutation_li).await?;
    }
    Ok(())
  }

  /// Commits one mutation batch read through `txn` and closes it.
  ///
  /// The batch is fenced against the `SYS_VALKEY_DB_MAP` row of the bound
  /// logical database, so a concurrent rotation aborts this write instead of
  /// letting it reach a physical range that is already slated for GC.
  pub async fn finish_txn(&self, txn: TiKvTxn<B>, mutation_li: Vec<MutationEntry>) -> Result<()> {
    self
      .finish_txn_fenced(&[self.bound_fence()], txn, mutation_li)
      .await
  }

  /// Commits one fenced mutation batch whose keys belong to `fence_li`.
  pub(crate) async fn finish_txn_fenced(
    &self,
    fence_li: &[DbFence],
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
  ) -> Result<()> {
    self
      .finish_txn_fenced_with_hook(fence_li, txn, mutation_li, &[], &NoHook)
      .await
  }

  /// Commits one mutation batch after a secondary-index hook ran in `txn`.
  ///
  /// The data mutations are staged first, so the hook reads the post-write
  /// state through the same transaction and appends its index rows. Data and
  /// index therefore commit at one timestamp, and the vector indexes reported
  /// by the hook are flushed only after the commit succeeded.
  pub async fn finish_txn_with_hook<H>(
    &self,
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
    key_li: &[&[u8]],
    hook: &H,
  ) -> CoreResult<(), H::Error>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
  {
    self
      .finish_txn_fenced_with_hook(&[self.bound_fence()], txn, mutation_li, key_li, hook)
      .await
  }

  /// Commits one fenced pre-commit page without publishing a session write timestamp.
  pub(crate) async fn finish_txn_fenced_precommit(
    &self,
    fence_li: &[DbFence],
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
  ) -> Result<()> {
    if mutation_li.is_empty() {
      return Ok(());
    }
    let _ = self
      .commit_txn_fenced_inner(
        CommitScope {
          fence_li,
          write_db_li: &[],
        },
        txn,
        mutation_li,
        &[],
        &NoHook,
      )
      .await?;
    Ok(())
  }

  /// Commits one fenced mutation batch after running `hook` in `txn`.
  pub(crate) async fn finish_txn_fenced_with_hook<H>(
    &self,
    fence_li: &[DbFence],
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
    key_li: &[&[u8]],
    hook: &H,
  ) -> CoreResult<(), H::Error>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
  {
    // An empty batch stages no data and never reaches the hook, so a hook
    // failure must not be reported for a command that changed nothing.
    if mutation_li.is_empty() {
      return Ok(());
    }
    let flush_li = self
      .commit_txn_fenced_with_hook(fence_li, txn, mutation_li, key_li, hook)
      .await?;
    hook.after_commit(&flush_li).await
  }

  /// Commits one fenced mutation batch after running `hook` in the same
  /// transaction, returning the indexes to flush once the commit succeeded.
  ///
  /// The post-commit flush is deliberately a separate step: a caller that must
  /// reclaim pre-committed rows on failure has to know whether the batch
  /// reached the store before it queues that reclaimed version for GC.
  pub(crate) async fn commit_txn_fenced_with_hook<H>(
    &self,
    fence_li: &[DbFence],
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
    key_li: &[&[u8]],
    hook: &H,
  ) -> CoreResult<Vec<Box<str>>, H::Error>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
  {
    let db_li: Vec<DatabaseId> = if fence_li.is_empty() {
      vec![self.db_id]
    } else {
      fence_li
        .iter()
        .map(|fence| DatabaseId::new(fence.logical_db_id))
        .collect()
    };
    self
      .commit_txn_fenced_inner(
        CommitScope {
          fence_li,
          write_db_li: &db_li,
        },
        txn,
        mutation_li,
        key_li,
        hook,
      )
      .await
  }

  /// Commits one fenced mutation batch and attributes its timestamp to `scope.write_db_li`.
  pub(crate) async fn commit_txn_fenced_for_db<H>(
    &self,
    scope: CommitScope<'_>,
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
    key_li: &[&[u8]],
    hook: &H,
  ) -> CoreResult<Vec<Box<str>>, H::Error>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
  {
    self
      .commit_txn_fenced_inner(scope, txn, mutation_li, key_li, hook)
      .await
  }

  /// Shared fenced commit path with explicit write-attribution databases.
  async fn commit_txn_fenced_inner<H>(
    &self,
    scope: CommitScope<'_>,
    mut txn: TiKvTxn<B>,
    mut mutation_li: Vec<MutationEntry>,
    key_li: &[&[u8]],
    hook: &H,
  ) -> CoreResult<Vec<Box<str>>, H::Error>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
  {
    if mutation_li.is_empty() {
      return Ok(Vec::new());
    }
    self.validate_mutation_li(&mutation_li)?;
    self
      .fence_db_map(&txn, scope.fence_li, &mut mutation_li)
      .await?;
    let staged_li = self.prepare_gc_stamps(txn.start_ts(), &mut mutation_li)?;
    let Some(primary) = mutation_li.first().map(|entry| entry.key.clone()) else {
      return Ok(Vec::new());
    };
    txn
      .record_mutation_li(mutation_li, &primary)
      .map_err(Error::from)?;
    let flush_li = hook.attach(&mut txn, key_li).await?;
    cpu::checkpoint().map_err(Error::from)?;
    let outcome = txn.commit().await.map_err(Error::from)?;
    self.observe_commit_ts(outcome.commit_ts);
    for &db_id in scope.write_db_li {
      record_write_commit(self.tenant_id, db_id, outcome.commit_ts);
    }
    let _ = self
      .finalise_gc_commit_li(&staged_li, outcome.commit_ts)
      .await;
    Ok(flush_li)
  }

  /// Commits one internal batch that writes the map or GC rows itself.
  ///
  /// Rotation and GC tasks are the only writers allowed to skip the user-data
  /// fence: they read and rewrite the map row with their own CAS loop.
  pub(crate) async fn commit_raw(
    &self,
    mut txn: TiKvTxn<B>,
    mut mutation_li: Vec<MutationEntry>,
  ) -> Result<()> {
    if mutation_li.is_empty() {
      return Ok(());
    }
    self.validate_mutation_li(&mutation_li)?;
    let staged_li = self.prepare_gc_stamps(txn.start_ts(), &mut mutation_li)?;
    let primary = mutation_li
      .first()
      .map(|entry| entry.key.clone())
      .ok_or(Error::CorruptMeta)?;
    txn
      .record_mutation_li(mutation_li, &primary)
      .map_err(Error::from)?;
    let outcome = txn.commit().await.map_err(Error::from)?;
    self.observe_commit_ts(outcome.commit_ts);
    let _ = self
      .finalise_gc_commit_li(&staged_li, outcome.commit_ts)
      .await;
    Ok(())
  }

  /// Commits one mutation batch without a preceding transaction read.
  pub(crate) async fn commit(&self, mutation_li: Vec<MutationEntry>) -> Result<()> {
    if mutation_li.is_empty() {
      return Ok(());
    }
    let txn = self.begin_txn().await?;
    self.commit_raw(txn, mutation_li).await
  }

  /// Verifies every expected map row against its current durable binding and
  /// takes the [`crate::DbMapLease`] of this write.
  ///
  /// The write transaction already read the row at its own snapshot, which
  /// detects a stale engine binding. That snapshot cannot observe a rotation
  /// committed after it, so the row is re-read at a fresh timestamp and its
  /// `db_epoch` is asserted to equal the binding this write was built from.
  /// A moved row aborts the write instead of letting it reach a physical range
  /// that `FLUSHDB`/`SWAPDB` already retired.
  ///
  /// The fresh leader read is also the lease acquisition: between this check
  /// and the commit the write holds [`crate::DbMapLease`] over the mapped
  /// physical range for one [`crate::gc::DB_MAP_LEASE_TSO`] window. A rotation
  /// that retires the range enqueues its whole-database task with the start
  /// TSO of its own transaction, and the drain releases the range only one
  /// full window after that stamp, so every writer that validated the old
  /// entry and commits inside the lease window lands before the destroy runs,
  /// while a writer that reads the new entry aborts here. Keeping the writer
  /// inside the window is a premise of this fence rather than something it
  /// enforces; `r4f2a` binds it through [`DbMapLease::covers`].
  ///
  /// No shared lock is staged: concurrent writers of different user keys must
  /// not serialize on the map row. The client does not implement shared locks.
  /// A missing row is accepted only for the identity mapping,
  /// and a first write to a non-zero database stages the identity row in the
  /// same transaction so `FLUSHALL` can discover it.
  async fn fence_db_map(
    &self,
    txn: &TiKvTxn<B>,
    fence_li: &[DbFence],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    if fence_li.is_empty() {
      return Ok(());
    }
    // Every fence in one command batch shares a single fresh leader read.
    // The transaction-snapshot read is redundant: the leader read happens at a
    // later timestamp and a map epoch only moves forward, so a snapshot match
    // is implied by a match here. Dropping it removes one round trip per fence
    // from hot write paths such as `MSET`.
    let key_li: Vec<Vec<u8>> = fence_li
      .iter()
      .map(|fence| {
        let key = db_map_key(self.tenant_id, fence.logical_db_id);
        self.keyspace.guard_db_map_key(self.tenant_id, &key)?;
        Ok(key)
      })
      .collect::<Result<_>>()?;
    let ts = self.backend.tso().await?;
    let raw_li = self
      .view_get_raw(
        &View::Snapshot {
          ts,
          mode: ReadMode::Leader,
        },
        key_li.clone(),
      )
      .await?;
    for (fence, (key, raw)) in fence_li.iter().zip(key_li.into_iter().zip(raw_li)) {
      let latest = db_map_decode(fence.logical_db_id, raw.as_deref())?;
      if latest.phys.space() != fence.entry.phys.space()
        || latest.phys.id() != fence.entry.phys.id()
        || latest.db_epoch != fence.entry.db_epoch
      {
        return Err(Error::DbEpochMismatch);
      }
      if raw.is_none() && fence.logical_db_id != 0 {
        mutation_li.push(MutationEntry::put(&key, &db_map_encode(fence.entry)));
        // Registering a new non-zero database advances the tenant directory
        // epoch, so a concurrent `FLUSHALL` that scans the directory conflicts
        // instead of skipping the database that just became visible.
        self.bump_dir_epoch(txn, mutation_li).await?;
      }
    }
    Ok(())
  }

  /// Increments the tenant directory epoch inside one write transaction.
  async fn bump_dir_epoch(
    &self,
    txn: &TiKvTxn<B>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let dir_key = db_dir_key(self.tenant_id);
    self.keyspace.guard_system_key(self.tenant_id, &dir_key)?;
    if mutation_li.iter().any(|entry| entry.key == dir_key) {
      return Ok(());
    }
    let raw = txn
      .batch_get(slice::from_ref(&dir_key))
      .await?
      .pop()
      .flatten();
    let next = db_dir_decode(raw.as_deref())?.saturating_add(1);
    mutation_li.push(MutationEntry::put(&dir_key, &db_dir_encode(next)));
    Ok(())
  }

  /// Rejects mutations outside the user and per-database GC namespaces.
  pub(crate) fn validate_mutation_li(&self, mutation_li: &[MutationEntry]) -> Result<()> {
    for entry in mutation_li {
      if entry.key.starts_with(SYS_VALKEY_GC) {
        let (tenant_id, phys, _) = parse_gc_key(&entry.key).ok_or(Error::Namespace)?;
        if tenant_id != self.tenant_id {
          return Err(Error::Namespace);
        }
        self.guard_gc_task_row(phys, &entry.key)?;
      } else if SYS_VALKEY_PREFIX_LI
        .iter()
        .any(|prefix| entry.key.starts_with(prefix))
      {
        self.keyspace.guard_system_key(self.tenant_id, &entry.key)?;
      } else {
        let (tenant_id, phys) = parse_user_key_scope(&entry.key).ok_or(Error::Namespace)?;
        if tenant_id != self.tenant_id {
          return Err(Error::Namespace);
        }
        self
          .keyspace
          .guard_user_key(self.tenant_id, phys, &entry.key)?;
      }
    }
    Ok(())
  }
}
