//! Mutation batching shared by every container command.
//!
//! A command reads through one optimistic transaction, appends its metadata,
//! data and GC mutations to one batch and commits that batch through the same
//! transaction. [`crate::TxnHook`] runs after the batch is staged and appends
//! the secondary-index rows through that same transaction, so a container write
//! and its index commit at one timestamp.

use core::result::Result as CoreResult;

use anydb_base::DatabaseId;
use anydb_kv::{KvClient, MutationEntry, TiKvTxn};

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType, encode_meta,
  gc::GcTask,
  key::{
    STRING_CHUNK_BYTES, STRING_MAX_BYTES, SYS_VALKEY_GC, SYS_VALKEY_PREFIX_LI, chunk_key, meta_key,
  },
  meta::{STRING_ENC_CHUNKED, STRING_ENC_INLINE, STRING_ENC_INT64},
  number::parse_i64,
  store::WriteOpt,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Appends a meta delete plus its GC task to one mutation batch.
  pub fn push_drop(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    self.push_drop_db(self.phys_db_id.get(), key, meta, mutation_li)
  }

  /// Appends a meta delete plus its GC task in one explicit database.
  ///
  /// Cross-database commands address the destination metadata and GC queue of
  /// `db_id` while still reading the source through the bound database.
  pub fn push_drop_db(
    &self,
    db_id: DatabaseId,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let meta_key = meta_key(self.tenant_id, db_id, key);
    mutation_li.push(MutationEntry::delete(&meta_key));
    self.push_gc_db(db_id, meta, mutation_li)
  }

  /// Appends the GC task of one discarded external version.
  pub(crate) fn push_gc(
    &self,
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    self.push_gc_db(self.phys_db_id.get(), meta, mutation_li)
  }

  /// Appends the GC task of one discarded external version in `db_id`.
  pub(crate) fn push_gc_db(
    &self,
    db_id: DatabaseId,
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    if !meta.owns_external_rows() {
      return Ok(());
    }
    self.push_gc_task_db(db_id, meta.version, self.gc_enqueued_ms(), mutation_li)
  }

  /// Queues one abandoned container version for background cleanup.
  pub(crate) async fn enqueue_gc_version(&self, version: u64) -> Result<()> {
    let mut mutation_li = Vec::new();
    self.push_gc_task(version, self.gc_enqueued_ms(), &mut mutation_li)?;
    self.commit(mutation_li).await
  }

  /// Queues one abandoned container version of `db_id` for background cleanup.
  pub(crate) async fn enqueue_gc_version_db(&self, db_id: DatabaseId, version: u64) -> Result<()> {
    let mut mutation_li = Vec::new();
    self.push_gc_task_db(db_id, version, self.gc_enqueued_ms(), &mut mutation_li)?;
    let txn = self.begin_txn().await?;
    self.finish_txn_in_db(db_id, txn, mutation_li).await
  }

  /// Appends the GC task of one explicit container version.
  pub fn push_gc_task(
    &self,
    version: u64,
    enqueued_ts: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    self.push_gc_task_db(self.phys_db_id.get(), version, enqueued_ts, mutation_li)
  }

  /// Appends the GC task of one explicit container version in `db_id`.
  pub fn push_gc_task_db(
    &self,
    db_id: DatabaseId,
    version: u64,
    enqueued_ts: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let task = GcTask::new(self.tenant_id, db_id, version, enqueued_ts);
    let key = task.key();
    self.keyspace.guard_gc_key(self.tenant_id, db_id, &key)?;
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
      let inline = value.len() <= self.inline_max_byte();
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
        let chunk_key = chunk_key(self.tenant_id, self.phys_db_id.get(), opt.version, idx);
        mutation_li.push(MutationEntry::put(&chunk_key, chunk));
      }
    }
    if let Some(meta) = old {
      self.push_gc(meta, mutation_li)?;
    }
    Ok(())
  }

  /// Commits one mutation batch read through `txn` and closes it.
  pub async fn finish_txn(&self, txn: TiKvTxn<B>, mutation_li: Vec<MutationEntry>) -> Result<()> {
    self
      .finish_txn_in_db(self.phys_db_id.get(), txn, mutation_li)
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
      .finish_txn_in_db_with_hook(self.phys_db_id.get(), txn, mutation_li, key_li, hook)
      .await
  }

  /// Commits one mutation batch whose keys belong to `db_id`.
  pub(crate) async fn finish_txn_in_db(
    &self,
    db_id: DatabaseId,
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
  ) -> Result<()> {
    self
      .finish_txn_in_db_with_hook(db_id, txn, mutation_li, &[], &NoHook)
      .await
  }

  /// Commits one mutation batch of `db_id` after running `hook` in the same
  /// transaction and flushes the reported indexes.
  pub(crate) async fn finish_txn_in_db_with_hook<H>(
    &self,
    db_id: DatabaseId,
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
      .commit_txn_in_db_with_hook(db_id, txn, mutation_li, key_li, hook)
      .await?;
    hook.after_commit(&flush_li).await
  }

  /// Commits one mutation batch of `db_id` after running `hook` in the same
  /// transaction, returning the indexes to flush once the commit succeeded.
  ///
  /// The post-commit flush is deliberately a separate step: a caller that must
  /// reclaim pre-committed rows on failure has to know whether the batch
  /// reached the store before it queues that reclaimed version for GC.
  pub(crate) async fn commit_txn_in_db_with_hook<H>(
    &self,
    db_id: DatabaseId,
    mut txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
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
    self.validate_mutation_li(db_id, &mutation_li)?;
    let Some(primary) = mutation_li.first().map(|entry| entry.key.clone()) else {
      return Ok(Vec::new());
    };
    txn
      .record_mutation_li(mutation_li, &primary)
      .map_err(Error::from)?;
    let flush_li = hook.attach(&mut txn, key_li).await?;
    txn.commit().await.map_err(Error::from)?;
    Ok(flush_li)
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
  fn validate_mutation_li(&self, db_id: DatabaseId, mutation_li: &[MutationEntry]) -> Result<()> {
    for entry in mutation_li {
      if entry.key.starts_with(SYS_VALKEY_GC) {
        self
          .keyspace
          .guard_gc_key(self.tenant_id, db_id, &entry.key)?;
      } else if SYS_VALKEY_PREFIX_LI
        .iter()
        .any(|prefix| entry.key.starts_with(prefix))
      {
        self.keyspace.guard_system_key(self.tenant_id, &entry.key)?;
      } else {
        self
          .keyspace
          .guard_user_key(self.tenant_id, db_id, &entry.key)?;
      }
    }
    Ok(())
  }
}
