//! Physical access to sorted-set metadata, rows, counters and rewrites.
//!
//! Reads share one snapshot with the metadata row. Every mutation reads the
//! metadata inside its optimistic transaction, so a concurrent writer of the
//! same container forces a prewrite conflict instead of a lost update. The
//! cardinality stays inline until a writer conflict or the split threshold
//! lazily promotes it to 64 counter shards.

use anydb_kv::{KvClient, MutationEntry, TiKvTxn};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  store::View,
  store_ctx::{ExpiredLi, MetaDst},
  zset::{
    ZItem, ZSET_ENC_EXTERNAL, ZSET_ENC_INLINE, ZSET_SWEEP_PAGE, zset_data_key, zset_index_decode,
    zset_index_end, zset_index_key, zset_index_start, zset_inline_decode, zset_inline_encode,
    zset_inline_fits, zset_is_external, zset_is_inline, zset_item_sort, zset_meta_empty,
    zset_score_decode, zset_score_encode, zset_sortable_decode, zset_sortable_encode,
  },
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Builds one primary score row of the bound container.
  pub(crate) fn zset_data_key_of(&self, version: u64, member: &[u8]) -> Vec<u8> {
    zset_data_key(self.tenant_id, self.phys_db.get(), version, member)
  }

  /// Builds one score-order index row of the bound container.
  pub(crate) fn zset_index_key_of(&self, version: u64, sortable: u64, member: &[u8]) -> Vec<u8> {
    zset_index_key(
      self.tenant_id,
      self.phys_db.get(),
      version,
      sortable,
      member,
    )
  }

  /// Half-open score-order range of one version.
  pub(crate) fn zset_index_range(&self, version: u64) -> (Vec<u8>, Vec<u8>) {
    (
      zset_index_start(self.tenant_id, self.phys_db.get(), version),
      zset_index_end(self.tenant_id, self.phys_db.get(), version),
    )
  }

  /// Loads the metadata of one sorted set and purges an expired container.
  pub(crate) async fn zset_load_view(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Option<ValkeyMeta>> {
    let meta_li = self
      .zset_load_key_li(view, &[key.to_vec()], mutation_li)
      .await?;
    Ok(meta_li.into_iter().next().flatten())
  }

  /// Loads several sorted sets in one snapshot.
  ///
  /// Expired slots become `None` and are dropped inside the caller's
  /// transaction. Any live slot of another type is a `WRONGTYPE` error.
  pub(crate) async fn zset_load_key_li(
    &self,
    view: &View<'_, B>,
    key_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<Option<ValkeyMeta>>> {
    let (meta_li, expired_li) = self.load_meta_view(view, key_li).await?;
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, mutation_li).await?;
    }
    for meta in meta_li.iter().flatten() {
      if meta.kind != ValkeyType::ZSet {
        return Err(Error::WrongType);
      }
      if !zset_is_inline(meta) && !zset_is_external(meta) {
        return Err(Error::CorruptMeta);
      }
    }
    Ok(meta_li)
  }

  /// Loads an `*STORE` destination without a type check.
  pub(crate) async fn zset_load_dst_view(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Option<ValkeyMeta>> {
    let (mut meta_li, expired_li) = self.load_meta_view(view, &[key.to_vec()]).await?;
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, mutation_li).await?;
    }
    Ok(meta_li.pop().flatten())
  }

  /// Loads one sorted-set metadata row for a read-only command.
  pub(crate) async fn zset_load_read(
    &self,
    view: &View<'_, B>,
    key: &[u8],
  ) -> Result<(Option<ValkeyMeta>, ExpiredLi)> {
    let (mut meta_li, expired_li) = self.load_meta_view(view, &[key.to_vec()]).await?;
    let meta = meta_li.pop().flatten();
    if let Some(meta) = &meta {
      if meta.kind != ValkeyType::ZSet {
        return Err(Error::WrongType);
      }
      if !zset_is_inline(meta) && !zset_is_external(meta) {
        return Err(Error::CorruptMeta);
      }
    }
    Ok((meta, expired_li))
  }

  /// Reads every element of one sorted set in score order.
  pub(crate) async fn zset_item_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
  ) -> Result<Vec<ZItem>> {
    if zset_is_inline(meta) {
      let mut item_li = zset_inline_decode(&meta.ext_header)?;
      zset_item_sort(&mut item_li);
      return Ok(item_li);
    }
    let (start, end) = self.zset_index_range(meta.version);
    let mut cursor = start.clone();
    let mut out = Vec::new();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&start, &key)?;
        out.push(ZItem::new(zset_sortable_decode(sortable), member));
        cursor = key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Reads the scores of a batch of members.
  pub(crate) async fn zset_score_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    member_li: &[Vec<u8>],
  ) -> Result<Vec<Option<f64>>> {
    let key_li: Vec<Vec<u8>> = member_li
      .iter()
      .map(|member| self.zset_data_key_of(version, member))
      .collect();
    let value_li = self.view_get_li(view, key_li).await?;
    let mut out = Vec::with_capacity(value_li.len());
    for value in value_li {
      out.push(match value {
        Some(raw) => Some(zset_score_decode(&raw)?),
        None => None,
      });
    }
    Ok(out)
  }

  /// Whether each member owns a primary row in one sorted-set version.
  pub(crate) async fn zset_member_exists_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    member_li: &[Vec<u8>],
  ) -> Result<Vec<bool>> {
    let key_li: Vec<Vec<u8>> = member_li
      .iter()
      .map(|member| self.zset_data_key_of(version, member))
      .collect();
    let value_li = self.view_get_li(view, key_li).await?;
    Ok(value_li.iter().map(Option::is_some).collect())
  }

  /// Cardinality of one live sorted set.
  pub(crate) async fn zset_card_view(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> Result<u64> {
    self.counter_total(view, meta).await
  }

  /// Stores a complete sorted-set body over any previous container.
  ///
  /// A small body stays inline in the metadata row. Any body that no longer
  /// fits, and every rewrite of an already external set, allocates a fresh
  /// version and rewrites every element as an external row. An external sorted
  /// set never demotes back to inline. A destination of another type is
  /// replaced: its metadata row is deleted and its rows are queued for GC.
  pub(crate) async fn zset_store(
    &self,
    txn: &TiKvTxn<B>,
    key: &[u8],
    dst: MetaDst<'_>,
    mut item_li: Vec<ZItem>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    zset_item_sort(&mut item_li);
    if item_li.is_empty() {
      if let Some(meta) = dst.old {
        self.push_drop(key, meta, mutation_li).await?;
      }
      return Ok(());
    }
    let inline = zset_inline_fits(&item_li, self.container_inline_max_byte());
    let keep_external = dst
      .old
      .is_some_and(|meta| meta.kind == ValkeyType::ZSet && zset_is_external(meta));
    if inline && !keep_external {
      if let Some(meta) = dst
        .old
        .filter(|meta| meta.kind == ValkeyType::ZSet && zset_is_inline(meta))
      {
        let mut next = meta.clone();
        next.expire_at_ms = dst.expire_at_ms;
        next.encoding = ZSET_ENC_INLINE;
        next.len_mode = 0;
        next.exact_len = i64::try_from(item_li.len()).map_err(|_| Error::TooLarge)?;
        next.ext_header = zset_inline_encode(&item_li)?;
        return self.push_meta(key, &next, mutation_li);
      }
      let version = self.next_version(txn, dst.old).await?;
      let mut meta = ValkeyMeta::new(ValkeyType::ZSet, version);
      meta.expire_at_ms = dst.expire_at_ms;
      meta.exact_len = i64::try_from(item_li.len()).map_err(|_| Error::TooLarge)?;
      meta.ext_header = zset_inline_encode(&item_li)?;
      self.push_meta(key, &meta, mutation_li)?;
      if let Some(old) = dst.old {
        self.push_gc(old, mutation_li).await?;
      }
      return Ok(());
    }
    self
      .zset_write_external(txn, key, dst, &item_li, mutation_li)
      .await
  }

  /// Writes one external sorted-set version with both indexes and cardinality.
  async fn zset_write_external(
    &self,
    txn: &TiKvTxn<B>,
    key: &[u8],
    dst: MetaDst<'_>,
    item_li: &[ZItem],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let version = self.next_version(txn, dst.old).await?;
    for item in item_li {
      let sortable = zset_sortable_encode(item.score);
      let data_key = self.zset_data_key_of(version, &item.member);
      mutation_li.push(MutationEntry::put(
        &data_key,
        &zset_score_encode(item.score),
      ));
      let index_key = self.zset_index_key_of(version, sortable, &item.member);
      mutation_li.push(MutationEntry::put(&index_key, &[]));
    }
    let meta = ValkeyMeta {
      kind: ValkeyType::ZSet,
      version,
      expire_at_ms: dst.expire_at_ms,
      encoding: ZSET_ENC_EXTERNAL,
      len_mode: 0,
      exact_len: i64::try_from(item_li.len()).map_err(|_| Error::TooLarge)?,
      ext_header: zset_meta_empty(),
    };
    self.push_meta(key, &meta, mutation_li)?;
    if let Some(old) = dst.old {
      self.push_gc(old, mutation_li).await?;
    }
    Ok(())
  }
}
