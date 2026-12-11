//! Cross-key and cross-database container copies.
//!
//! Both forms read the source metadata and its version rows through one
//! transaction. The copied rows are pre-committed page by page into the target
//! version interval, so a large container never builds one unbounded write
//! set; only the target metadata and the deletion of a replaced target are
//! committed atomically at the end. A commit failure or a conflicting metadata
//! commit queues the copied interval for the target database's GC drain, while
//! a post-commit hook failure leaves the committed interval live.

use core::result::Result as CoreResult;

use anydb_base::{DatabaseId, Error as BaseError};
use anydb_kv::{KvClient, MutationEntry};

use crate::{
  DbMapEntry, Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore,
  container::FLUSH_BATCH,
  db_map_decode, db_map_key, decode_meta, encode_meta,
  hash_meta::hash_all_expired,
  key::{
    SYS_VALKEY_GC, SYS_VALKEY_PREFIX_LI, meta_key, parse_user_key_scope, version_end, version_start,
  },
  store::{View, is_expired},
};

/// Hooks and replacement policy of one cross-database move.
pub struct MoveCfg<'a, Hs, Hd> {
  /// Whether a live destination container may be replaced.
  pub replace: bool,
  /// Hook bound to the source database.
  pub src_hook: &'a Hs,
  /// Hook bound to the destination database.
  pub dst_hook: &'a Hd,
}

/// Metadata deletes of expired containers plus the keys actually dropped.
type ExpiredDrop<'a> = (Vec<MutationEntry>, Vec<&'a [u8]>);

/// Live and expired forms of one destination metadata row.
type DstMetaPair = (Option<ValkeyMeta>, Option<ValkeyMeta>);

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `COPY`: duplicates one container, optionally replacing the target.
  pub async fn copy(&self, src: &[u8], dst: &[u8], replace: bool) -> Result<bool> {
    self.copy_with_hook(src, dst, replace, &NoHook).await
  }

  /// `COPY` with a secondary-index hook running in the same transaction.
  pub async fn copy_with_hook<H, E>(
    &self,
    src: &[u8],
    dst: &[u8],
    replace: bool,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if src == dst {
      return Err(Error::BadOption.into());
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let key_li = vec![src.to_vec(), dst.to_vec()];
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &key_li).await?;
    let dst_meta = meta_li.pop().flatten();
    let Some(src_meta) = meta_li.pop().flatten() else {
      // Only the containers actually dropped may reach the hook: reporting an
      // untouched destination would reindex a key this command never changed.
      let (mutation_li, expired_key_li) = self.drop_expired_li(&expired_li)?;
      self
        .finish_txn_with_hook(txn, mutation_li, &expired_key_li, hook)
        .await?;
      return Err(Error::NoSuchKey.into());
    };
    if dst_meta.is_some() && !replace {
      let (mutation_li, expired_key_li) = self.drop_expired_li(&expired_li)?;
      self
        .finish_txn_with_hook(txn, mutation_li, &expired_key_li, hook)
        .await?;
      return Ok(false);
    }
    let version = self.next_version(&txn, Some(&src_meta)).await?;
    if dst_meta
      .as_ref()
      .is_some_and(|meta| version <= meta.version)
    {
      return Err(Error::VersionReuse.into());
    }
    let mut copied = src_meta.clone();
    copied.version = version;
    // Inline containers own no version rows, so the copy scan would always be
    // empty and only cost one `SCAN` round trip. An external container is
    // copied page by page in bounded transactions; the target metadata row is
    // written last, so no reader ever observes a half-copied container.
    if src_meta.owns_external_rows() {
      if let Err(err) = self
        .copy_version_row_li(&view, src_meta.version, self.phys_db_id.get(), version)
        .await
      {
        // Rows already pre-committed by earlier pages must not leak.
        self.enqueue_gc_version(version).await?;
        return Err(err.into());
      }
      // Every copied page committed after the source snapshot started, so the
      // original transaction cannot see them. A fresh transaction starts after
      // those commits and makes each copied row visible to the hook.
      let commit_txn = self.begin_txn().await?;
      let commit_view = View::Txn(&commit_txn);
      let (mut check_li, check_expired) = self.load_meta_view(&commit_view, &key_li).await?;
      let mut mutation_li = Vec::new();
      let mut hook_key_li = Vec::with_capacity(check_expired.len() + 1);
      for (expired_key, meta) in &check_expired {
        self.push_drop(expired_key, meta, &mut mutation_li)?;
        hook_key_li.push(expired_key.as_slice());
      }
      let check_dst = check_li.pop().flatten();
      let check_src = check_li.pop().flatten();
      // The copied rows belong to the source version read above; a concurrent
      // rewrite would make the destination point at a stale snapshot.
      let source_changed = check_src
        .as_ref()
        .is_none_or(|meta| meta.version != src_meta.version);
      if check_dst.is_some() && !replace {
        self.enqueue_gc_version(version).await?;
        self
          .finish_txn_with_hook(commit_txn, mutation_li, &hook_key_li, hook)
          .await?;
        return Ok(false);
      }
      if source_changed
        || check_dst
          .as_ref()
          .is_some_and(|meta| version <= meta.version)
      {
        self.enqueue_gc_version(version).await?;
        self
          .finish_txn_with_hook(commit_txn, mutation_li, &hook_key_li, hook)
          .await?;
        return Err(Error::VersionReuse.into());
      }
      if let Some(meta) = &check_dst {
        self.push_drop(dst, meta, &mut mutation_li)?;
      }
      self.push_meta(dst, &copied, &mut mutation_li)?;
      // An expired destination is already in the list from `check_expired`.
      if !hook_key_li.contains(&dst) {
        hook_key_li.push(dst);
      }
      // Only a commit failure leaves the pre-committed rows unreachable. A
      // successful commit makes the new version live, so a later post-commit
      // hook failure must never send it to GC.
      let flush_li = match self
        .commit_txn_in_db_with_hook(
          self.phys_db_id.get(),
          commit_txn,
          mutation_li,
          &hook_key_li,
          hook,
        )
        .await
      {
        Ok(flush_li) => flush_li,
        Err(err) => {
          self.enqueue_gc_version(version).await?;
          return Err(err.into());
        }
      };
      hook.after_commit(&flush_li).await?;
      return Ok(true);
    }
    let mut mutation_li = Vec::new();
    // The destination is expired rather than live, so no metadata delete is
    // staged for it; its external version still owns rows that only a GC task
    // can reclaim.
    for (_, meta) in &expired_li {
      self.push_gc(meta, &mut mutation_li)?;
    }
    if let Some(meta) = &dst_meta {
      self.push_drop(dst, meta, &mut mutation_li)?;
    }
    self.push_meta(dst, &copied, &mut mutation_li)?;
    // An inline copy owns no external rows, so a failed commit leaves nothing
    // to reclaim.
    let flush_li = self
      .commit_txn_in_db_with_hook(self.phys_db_id.get(), txn, mutation_li, &[dst], hook)
      .await?;
    hook.after_commit(&flush_li).await?;
    Ok(true)
  }

  /// `COPY ... DB`: duplicates one container into another database atomically.
  ///
  /// The source metadata and the target metadata are read through one
  /// transaction, while the copied rows are pre-committed into the target
  /// database's new version interval page by page. Only the target metadata
  /// write and the deletion of the replaced target commit at the end, so a
  /// large container never materialises its whole payload in one write set.
  pub async fn copy_to_db(
    &self,
    src: &[u8],
    dst_db: DatabaseId,
    dst: &[u8],
    replace: bool,
  ) -> Result<bool> {
    self
      .copy_to_db_with_hook(src, dst_db, dst, replace, &NoHook)
      .await
  }

  /// `COPY ... DB` with a secondary-index hook bound to the target database.
  pub async fn copy_to_db_with_hook<H, E>(
    &self,
    src: &[u8],
    dst_db: DatabaseId,
    dst: &[u8],
    replace: bool,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if dst_db == self.db_id && src == dst {
      return Err(Error::BadOption.into());
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let dst_entry = self.db_entry_in_view(&view, dst_db.get()).await?;
    let dst_phys = DatabaseId::new(dst_entry.phys_db_id);
    let (mut src_meta_li, _) = self.load_meta_view(&view, &[src.to_vec()]).await?;
    let Some(src_meta) = src_meta_li.pop().flatten() else {
      return Err(Error::NoSuchKey.into());
    };
    let dst_meta_key = meta_key(self.tenant_id, dst_phys, dst);
    self
      .keyspace
      .guard_user_key(self.tenant_id, dst_phys, &dst_meta_key)?;
    let raw = self
      .view_get_raw(&view, vec![dst_meta_key])
      .await?
      .pop()
      .flatten();
    let now = self.now_ms(&view);
    let (dst_meta, expired_dst) = live_dst_meta(raw, now)?;
    if dst_meta.is_some() && !replace {
      return Ok(false);
    }
    let version = self.next_version(&txn, Some(&src_meta)).await?;
    if dst_meta
      .as_ref()
      .is_some_and(|meta| version <= meta.version)
    {
      return Err(Error::VersionReuse.into());
    }
    let mut copied = src_meta.clone();
    copied.version = version;
    if src_meta.owns_external_rows() {
      if let Err(err) = self
        .copy_version_row_li(&view, src_meta.version, dst_phys, version)
        .await
      {
        self.enqueue_gc_version_db(dst_phys, version).await?;
        return Err(err.into());
      }
      // The copied pages committed after this snapshot started; the hook can
      // only read them through a transaction opened after those commits. The
      // map row is read again here so a concurrent rotation aborts the commit
      // instead of publishing rows under a physical range nobody references.
      let commit_txn = self.begin_txn().await?;
      let commit_view = View::Txn(&commit_txn);
      if self.db_entry_in_view(&commit_view, dst_db.get()).await? != dst_entry {
        self.enqueue_gc_version_db(dst_phys, version).await?;
        return Err(Error::Base(BaseError::Conflict).into());
      }
      let (mut check_src_li, _) = self.load_meta_view(&commit_view, &[src.to_vec()]).await?;
      let check_src = check_src_li.pop().flatten();
      let dst_meta_key = meta_key(self.tenant_id, dst_phys, dst);
      self
        .keyspace
        .guard_user_key(self.tenant_id, dst_phys, &dst_meta_key)?;
      let raw = self
        .view_get_raw(&commit_view, vec![dst_meta_key])
        .await?
        .pop()
        .flatten();
      let now = self.now_ms(&commit_view);
      let (check_dst, expired_check_dst) = live_dst_meta(raw, now)?;
      let mut mutation_li = Vec::new();
      if let Some(meta) = &expired_check_dst {
        self.push_drop_db(dst_phys, dst, meta, &mut mutation_li)?;
      }
      let source_changed = check_src
        .as_ref()
        .is_none_or(|meta| meta.version != src_meta.version);
      if check_dst.is_some() && !replace {
        self.enqueue_gc_version_db(dst_phys, version).await?;
        self
          .finish_txn_in_db_with_hook(dst_phys, commit_txn, mutation_li, &[dst], hook)
          .await?;
        return Ok(false);
      }
      if source_changed
        || check_dst
          .as_ref()
          .is_some_and(|meta| version <= meta.version)
      {
        self.enqueue_gc_version_db(dst_phys, version).await?;
        self
          .finish_txn_in_db_with_hook(dst_phys, commit_txn, mutation_li, &[dst], hook)
          .await?;
        return Err(Error::VersionReuse.into());
      }
      if let Some(meta) = &check_dst {
        self.push_drop_db(dst_phys, dst, meta, &mut mutation_li)?;
      }
      let dst_meta_key = meta_key(self.tenant_id, dst_phys, dst);
      mutation_li.push(MutationEntry::put(&dst_meta_key, &encode_meta(&copied)?));
      // Only a commit failure leaves the pre-committed rows unreachable.
      let flush_li = match self
        .commit_txn_in_db_with_hook(dst_phys, commit_txn, mutation_li, &[dst], hook)
        .await
      {
        Ok(flush_li) => flush_li,
        Err(err) => {
          self.enqueue_gc_version_db(dst_phys, version).await?;
          return Err(err.into());
        }
      };
      hook.after_commit(&flush_li).await?;
      return Ok(true);
    }
    let mut mutation_li = Vec::new();
    if let Some(meta) = &expired_dst {
      self.push_drop_db(dst_phys, dst, meta, &mut mutation_li)?;
    }
    if let Some(meta) = &dst_meta {
      self.push_drop_db(dst_phys, dst, meta, &mut mutation_li)?;
    }
    let dst_meta_key = meta_key(self.tenant_id, dst_phys, dst);
    mutation_li.push(MutationEntry::put(&dst_meta_key, &encode_meta(&copied)?));
    // An inline source owns no external rows, so a failed commit leaves
    // nothing to reclaim.
    let flush_li = self
      .commit_txn_in_db_with_hook(dst_phys, txn, mutation_li, &[dst], hook)
      .await?;
    hook.after_commit(&flush_li).await?;
    Ok(true)
  }

  /// `MOVE key db`: moves one container into another logical database.
  pub async fn move_to_db(
    &self,
    src: &[u8],
    dst_db: DatabaseId,
    dst: &[u8],
    replace: bool,
  ) -> Result<bool> {
    self
      .move_to_db_with_hook(
        src,
        dst_db,
        dst,
        MoveCfg {
          replace,
          src_hook: &NoHook,
          dst_hook: &NoHook,
        },
      )
      .await
  }

  /// `MOVE key db [REPLACE]` with the source and destination index hooks.
  ///
  /// The whole move runs inside one optimistic transaction: the source
  /// version rows are rewritten under the destination physical database with
  /// the same version, the destination metadata is written and the source
  /// metadata deleted. Reusing the version is safe because a version is a
  /// globally unique transaction timestamp, so no other container can own the
  /// same interval. A replaced destination is queued for GC; the source rows
  /// are owned by the destination afterwards and are never reclaimed.
  pub async fn move_to_db_with_hook<Hs, Hd, E>(
    &self,
    src: &[u8],
    dst_db: DatabaseId,
    dst: &[u8],
    cfg: MoveCfg<'_, Hs, Hd>,
  ) -> CoreResult<bool, E>
  where
    Hs: TxnHook<B>,
    Hd: TxnHook<B>,
    Hs::Error: From<Error>,
    Hd::Error: From<Error>,
    E: From<Error> + From<Hs::Error> + From<Hd::Error>,
  {
    let MoveCfg {
      replace,
      src_hook,
      dst_hook,
    } = cfg;
    if dst_db == self.db_id {
      return Err(Error::SameObject.into());
    }
    let mut txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    // Reading the map row through the same transaction makes the move conflict
    // with a concurrent `SWAPDB`/`FLUSHDB` instead of writing the old range.
    let dst_entry = self.db_entry_in_view(&view, dst_db.get()).await?;
    let dst_phys = DatabaseId::new(dst_entry.phys_db_id);
    let (mut src_li, expired_src) = self.load_meta_view(&view, &[src.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (key, meta) in &expired_src {
      self.push_drop(key, meta, &mut mutation_li)?;
    }
    let Some(src_meta) = src_li.pop().flatten() else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[], src_hook)
        .await?;
      return Err(Error::NoSuchKey.into());
    };
    let dst_meta_key = meta_key(self.tenant_id, dst_phys, dst);
    self
      .keyspace
      .guard_user_key(self.tenant_id, dst_phys, &dst_meta_key)?;
    let raw = self
      .view_get_raw(&view, vec![dst_meta_key.clone()])
      .await?
      .pop()
      .flatten();
    let now = self.now_ms(&view);
    let (dst_live, dst_expired) = live_dst_meta(raw, now)?;
    if dst_live.is_some() && !replace {
      self
        .finish_txn_with_hook(txn, mutation_li, &[], src_hook)
        .await?;
      return Ok(false);
    }
    if let Some(meta) = &dst_expired {
      self.push_drop_db(dst_phys, dst, meta, &mut mutation_li)?;
    }
    if let Some(meta) = &dst_live {
      self.push_drop_db(dst_phys, dst, meta, &mut mutation_li)?;
    }
    // Rewrite every version row of the source container under the destination
    // physical database. The sub-key tail after `V{version}` is identical, so
    // the copy keeps the tag, index, counter and group payloads byte-for-byte.
    if src_meta.owns_external_rows() {
      let old_prefix = version_start(self.tenant_id, self.phys_db_id.get(), src_meta.version);
      let new_prefix = version_start(self.tenant_id, dst_phys, src_meta.version);
      let end = version_end(self.tenant_id, self.phys_db_id.get(), src_meta.version);
      let mut cursor = old_prefix.clone();
      loop {
        let pair_li = self.view_scan(&view, &cursor, &end, FLUSH_BATCH).await?;
        if pair_li.is_empty() {
          break;
        }
        let page_len = pair_li.len();
        for (key, value) in pair_li {
          let tail = key.get(old_prefix.len()..).ok_or(Error::CorruptMeta)?;
          let mut dst_key = Vec::with_capacity(new_prefix.len() + tail.len());
          dst_key.extend_from_slice(&new_prefix);
          dst_key.extend_from_slice(tail);
          mutation_li.push(MutationEntry::put(&dst_key, &value));
          cursor = key;
          cursor.push(0);
        }
        if page_len < FLUSH_BATCH as usize {
          break;
        }
      }
    }
    mutation_li.push(MutationEntry::put(&dst_meta_key, &encode_meta(&src_meta)?));
    // The source metadata row is deleted without a GC task: its version
    // interval now belongs to the destination database.
    mutation_li.push(MutationEntry::delete(&meta_key(
      self.tenant_id,
      self.phys_db_id.get(),
      src,
    )));
    self.validate_cross_db_mutation(&mutation_li)?;
    let primary = dst_meta_key;
    txn
      .record_mutation_li(mutation_li, &primary)
      .map_err(Error::from)?;
    let src_flush_li = src_hook.attach(&mut txn, &[src]).await?;
    let dst_flush_li = dst_hook.attach(&mut txn, &[dst]).await?;
    txn.commit().await.map_err(Error::from)?;
    src_hook.after_commit(&src_flush_li).await?;
    dst_hook.after_commit(&dst_flush_li).await?;
    Ok(true)
  }

  /// Reads one database map entry through an open transaction.
  async fn db_entry_in_view(&self, view: &View<'_, B>, logical_db_id: u64) -> Result<DbMapEntry> {
    let key = db_map_key(self.tenant_id, logical_db_id);
    self.keyspace.guard_db_map_key(self.tenant_id, &key)?;
    let raw = self.view_get_raw(view, vec![key]).await?.pop().flatten();
    db_map_decode(logical_db_id, raw.as_deref())
  }

  /// Rejects one cross-database batch whose rows leave the tenant namespace.
  fn validate_cross_db_mutation(&self, mutation_li: &[MutationEntry]) -> Result<()> {
    for entry in mutation_li {
      if entry.key.starts_with(SYS_VALKEY_GC) {
        // Every GC row was built by this engine from a validated database.
        continue;
      }
      if SYS_VALKEY_PREFIX_LI
        .iter()
        .any(|prefix| entry.key.starts_with(prefix))
      {
        self.keyspace.guard_system_key(self.tenant_id, &entry.key)?;
        continue;
      }
      let (tenant_id, db_id) = parse_user_key_scope(&entry.key).ok_or(Error::Namespace)?;
      if tenant_id != self.tenant_id {
        return Err(Error::Namespace);
      }
      self
        .keyspace
        .guard_user_key(self.tenant_id, db_id, &entry.key)?;
    }
    Ok(())
  }

  /// Queues the metadata deletes of `expired_li` and returns the keys dropped.
  fn drop_expired_li<'a>(
    &self,
    expired_li: &'a [(Vec<u8>, ValkeyMeta)],
  ) -> Result<ExpiredDrop<'a>> {
    let mut mutation_li = Vec::with_capacity(expired_li.len());
    let mut expired_key_li = Vec::with_capacity(expired_li.len());
    for (key, meta) in expired_li {
      self.push_drop(key, meta, &mut mutation_li)?;
      expired_key_li.push(key.as_slice());
    }
    Ok((mutation_li, expired_key_li))
  }

  /// Copies one source version interval into `dst_db` in bounded pages.
  ///
  /// Every page commits on its own, so a large string or a container with
  /// millions of rows never builds one unbounded write set.
  async fn copy_version_row_li(
    &self,
    view: &View<'_, B>,
    src_version: u64,
    dst_db: DatabaseId,
    dst_version: u64,
  ) -> Result<()> {
    let old_prefix = version_start(self.tenant_id, self.phys_db_id.get(), src_version);
    let new_prefix = version_start(self.tenant_id, dst_db, dst_version);
    let end = version_end(self.tenant_id, self.phys_db_id.get(), src_version);
    let mut cursor = old_prefix.clone();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, FLUSH_BATCH).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      let mut mutation_li = Vec::with_capacity(page_len);
      for (key, value) in pair_li {
        let tail = key.get(old_prefix.len()..).ok_or(Error::CorruptMeta)?;
        let mut dst_key = Vec::with_capacity(new_prefix.len() + tail.len());
        dst_key.extend_from_slice(&new_prefix);
        dst_key.extend_from_slice(tail);
        mutation_li.push(MutationEntry::put(&dst_key, &value));
        cursor = key;
        cursor.push(0);
      }
      let txn = self.begin_txn().await?;
      self.finish_txn_in_db(dst_db, txn, mutation_li).await?;
      if page_len < FLUSH_BATCH as usize {
        break;
      }
    }
    Ok(())
  }
}

/// Splits one destination metadata row into its live and expired forms.
fn live_dst_meta(raw: Option<Vec<u8>>, now: u64) -> Result<DstMetaPair> {
  match raw {
    Some(raw) => {
      let meta = decode_meta(&raw)?;
      if is_expired(&meta, now) || hash_all_expired(&meta, now)? {
        Ok((None, Some(meta)))
      } else {
        Ok((Some(meta), None))
      }
    }
    None => Ok((None, None)),
  }
}
