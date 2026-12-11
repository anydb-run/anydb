//! Cross-key and cross-database container copies.
//!
//! Both forms read the source metadata and its version rows through one
//! transaction and write the destination metadata, the copied rows and the GC
//! task of a replaced destination in that same batch.

use anydb_base::DatabaseId;
use anydb_kv::{KvClient, MutationEntry};

use crate::{
  Error, Result, ValkeyStore,
  container::FLUSH_BATCH,
  decode_meta, encode_meta,
  hash_meta::hash_all_expired,
  key::{meta_key, version_end, version_start},
  store::{View, is_expired},
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `COPY`: duplicates one container, optionally replacing the target.
  pub async fn copy(&self, src: &[u8], dst: &[u8], replace: bool) -> Result<bool> {
    if src == dst {
      return Err(Error::BadOption);
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let key_li = vec![src.to_vec(), dst.to_vec()];
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &key_li).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li)?;
    }
    let dst_meta = meta_li.pop().flatten();
    let Some(src_meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Err(Error::NoSuchKey);
    };
    if dst_meta.is_some() && !replace {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    }
    let version = self.next_version(&txn, Some(&src_meta)).await?;
    if dst_meta
      .as_ref()
      .is_some_and(|meta| version <= meta.version)
    {
      return Err(Error::VersionReuse);
    }
    if let Some(meta) = &dst_meta {
      self.push_drop(dst, meta, &mut mutation_li)?;
    }
    let mut copied = src_meta.clone();
    copied.version = version;
    // Inline containers own no version rows, so the copy scan would always be
    // empty and only cost one `SCAN` round trip. An external container is
    // copied page by page in bounded transactions; the target metadata row is
    // written last, so no reader ever observes a half-copied container.
    if src_meta.owns_external_rows()
      && let Err(err) = self
        .copy_version_row_li(&view, src_meta.version, version)
        .await
    {
      // Rows already pre-committed by earlier pages must not leak.
      self.enqueue_gc_version(version).await?;
      return Err(err);
    }
    self.push_meta(dst, &copied, &mut mutation_li)?;
    if let Err(err) = self.finish_txn(txn, mutation_li).await {
      // A conflicting metadata commit leaves the copied rows unreachable.
      self.enqueue_gc_version(version).await?;
      return Err(err);
    }
    Ok(true)
  }

  /// `COPY ... DB`: duplicates one container into another database atomically.
  ///
  /// The source metadata, the destination metadata and every copied version row
  /// are read and written through one transaction, so no reader ever observes a
  /// half-copied container. A live destination is replaced only when `replace`
  /// is set; its discarded version and GC task are written under `dst_db`.
  pub async fn copy_to_db(
    &self,
    src: &[u8],
    dst_db: DatabaseId,
    dst: &[u8],
    replace: bool,
  ) -> Result<bool> {
    if dst_db == self.db_id && src == dst {
      return Err(Error::BadOption);
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut src_meta_li, _) = self.load_meta_view(&view, &[src.to_vec()]).await?;
    let Some(src_meta) = src_meta_li.pop().flatten() else {
      return Err(Error::NoSuchKey);
    };
    let dst_meta_key = meta_key(self.tenant_id, dst_db, dst);
    self
      .keyspace
      .guard_user_key(self.tenant_id, dst_db, &dst_meta_key)?;
    let raw = self
      .view_get_raw(&view, vec![dst_meta_key])
      .await?
      .pop()
      .flatten();
    let now = self.now_ms(&view);
    let (dst_meta, expired_dst) = match raw {
      Some(raw) => {
        let meta = decode_meta(&raw)?;
        if is_expired(&meta, now) || hash_all_expired(&meta, now)? {
          (None, Some(meta))
        } else {
          (Some(meta), None)
        }
      }
      None => (None, None),
    };
    if dst_meta.is_some() && !replace {
      return Ok(false);
    }
    let mut mutation_li = Vec::new();
    if let Some(meta) = &expired_dst {
      self.push_drop_db(dst_db, dst, meta, &mut mutation_li)?;
    }
    let version = self.next_version(&txn, Some(&src_meta)).await?;
    if dst_meta
      .as_ref()
      .is_some_and(|meta| version <= meta.version)
    {
      return Err(Error::VersionReuse);
    }
    if let Some(meta) = &dst_meta {
      self.push_drop_db(dst_db, dst, meta, &mut mutation_li)?;
    }
    let mut copied = src_meta.clone();
    copied.version = version;
    if src_meta.owns_external_rows() {
      self
        .copy_version_rows_in_txn(&view, src_meta.version, dst_db, version, &mut mutation_li)
        .await?;
    }
    let dst_meta_key = meta_key(self.tenant_id, dst_db, dst);
    mutation_li.push(MutationEntry::put(&dst_meta_key, &encode_meta(&copied)?));
    self.finish_txn_in_db(dst_db, txn, mutation_li).await?;
    Ok(true)
  }

  /// Copies one source version interval into another database inside `view`.
  async fn copy_version_rows_in_txn(
    &self,
    view: &View<'_, B>,
    src_version: u64,
    dst_db: DatabaseId,
    dst_version: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let src_prefix = version_start(self.tenant_id, self.db_id, src_version);
    let dst_prefix = version_start(self.tenant_id, dst_db, dst_version);
    let end = version_end(self.tenant_id, self.db_id, src_version);
    let mut cursor = src_prefix.clone();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, FLUSH_BATCH).await?;
      if pair_li.is_empty() {
        return Ok(());
      }
      let page_len = pair_li.len();
      for (key, value) in pair_li {
        let tail = key.get(src_prefix.len()..).ok_or(Error::CorruptMeta)?;
        let mut dst_key = Vec::with_capacity(dst_prefix.len() + tail.len());
        dst_key.extend_from_slice(&dst_prefix);
        dst_key.extend_from_slice(tail);
        mutation_li.push(MutationEntry::put(&dst_key, &value));
        cursor = key;
        cursor.push(0);
      }
      if page_len < FLUSH_BATCH as usize {
        return Ok(());
      }
    }
  }

  async fn copy_version_row_li(
    &self,
    view: &View<'_, B>,
    src_version: u64,
    dst_version: u64,
  ) -> Result<()> {
    let old_prefix = version_start(self.tenant_id, self.db_id, src_version);
    let new_prefix = version_start(self.tenant_id, self.db_id, dst_version);
    let end = version_end(self.tenant_id, self.db_id, src_version);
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
      self.commit(mutation_li).await?;
      if page_len < FLUSH_BATCH as usize {
        break;
      }
    }
    Ok(())
  }
}
