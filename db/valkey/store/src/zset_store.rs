//! Physical access to sorted-set metadata, rows, counters and rewrites.
//!
//! Reads share one snapshot with the metadata row. Every mutation reads the
//! metadata inside its optimistic transaction, so a concurrent writer of the
//! same container forces a prewrite conflict instead of a lost update. The
//! cardinality lives in 64 counter shards; a single batch read yields both the
//! current total and the base values a delta is applied to.

use anydb_kv::{KvClient, MutationEntry};
use ihash::HashMap;

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  key::{counter_shard_of, counter_slot_key},
  store::View,
  zset::{
    ZItem, ZSET_ENC_EXTERNAL, ZSET_ENC_INLINE, ZSET_LEN_MODE_SHARDED, ZSET_SHARD_CNT,
    ZSET_SWEEP_PAGE, zset_count_decode, zset_count_shift, zset_data_key, zset_index_decode,
    zset_index_end, zset_index_key, zset_index_start, zset_inline_decode, zset_inline_encode,
    zset_inline_fits, zset_is_external, zset_is_inline, zset_item_sort, zset_score_decode,
    zset_sortable_decode, zset_sortable_encode,
  },
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Builds one primary score row of the bound container.
  pub(crate) fn zset_data_key_of(&self, version: u64, member: &[u8]) -> Vec<u8> {
    zset_data_key(self.tenant_id, self.db_id, version, member)
  }

  /// Builds one score-order index row of the bound container.
  pub(crate) fn zset_index_key_of(&self, version: u64, sortable: u64, member: &[u8]) -> Vec<u8> {
    zset_index_key(self.tenant_id, self.db_id, version, sortable, member)
  }

  /// Half-open score-order range of one version.
  pub(crate) fn zset_index_range(&self, version: u64) -> (Vec<u8>, Vec<u8>) {
    (
      zset_index_start(self.tenant_id, self.db_id, version),
      zset_index_end(self.tenant_id, self.db_id, version),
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
      self.push_drop(expired_key, meta, mutation_li)?;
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
      self.push_drop(expired_key, meta, mutation_li)?;
    }
    Ok(meta_li.pop().flatten())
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

  /// Cardinality of one live sorted set.
  pub(crate) async fn zset_card_view(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> Result<u64> {
    if zset_is_inline(meta) {
      return u64::try_from(zset_inline_decode(&meta.ext_header)?.len())
        .map_err(|_| Error::TooLarge);
    }
    self.zset_counter_total(view, meta.version).await
  }

  /// Reads all cardinality counter shards.
  pub(crate) async fn zset_counter_value_li(
    &self,
    view: &View<'_, B>,
    version: u64,
  ) -> Result<Vec<u64>> {
    let key_li: Vec<Vec<u8>> = (0..ZSET_SHARD_CNT)
      .map(|slot| counter_slot_key(self.tenant_id, self.db_id, version, slot as u8))
      .collect();
    let value_li = self.view_get_li(view, key_li).await?;
    let mut out = Vec::with_capacity(ZSET_SHARD_CNT);
    for raw in value_li {
      out.push(match raw {
        Some(raw) => zset_count_decode(&raw)?,
        None => 0,
      });
    }
    Ok(out)
  }

  /// Sums all cardinality counter shards.
  pub(crate) async fn zset_counter_total(&self, view: &View<'_, B>, version: u64) -> Result<u64> {
    let value_li = self.zset_counter_value_li(view, version).await?;
    Ok(value_li.into_iter().fold(0_u64, u64::saturating_add))
  }

  /// Applies cardinality deltas and drops the container when nothing is left.
  ///
  /// All 64 shard values are read once: the same batch yields the current total
  /// for the empty-container decision and the base values the touched deltas
  /// are applied to, so no second read is issued.
  pub(crate) async fn zset_counter_update(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    delta_by_slot: &HashMap<u8, i64>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    if delta_by_slot.is_empty() {
      return Ok(0);
    }
    let value_li = self.zset_counter_value_li(view, meta.version).await?;
    let total = value_li
      .iter()
      .fold(0_u64, |sum, value| sum.saturating_add(*value));
    let delta_sum: i128 = delta_by_slot
      .values()
      .fold(0_i128, |sum, delta| sum.saturating_add(i128::from(*delta)));
    if i128::from(total).saturating_add(delta_sum) <= 0 {
      self.push_drop(key, meta, mutation_li)?;
      return Ok(0);
    }
    let mut next_total = total;
    for (slot, delta) in delta_by_slot {
      let cur = value_li.get(usize::from(*slot)).copied().unwrap_or(0);
      let next = zset_count_shift(cur, *delta);
      next_total = next_total.saturating_sub(cur).saturating_add(next);
      let key = counter_slot_key(self.tenant_id, self.db_id, meta.version, *slot);
      mutation_li.push(MutationEntry::put(&key, &next.to_be_bytes()));
    }
    Ok(next_total)
  }

  /// Rewrites all cardinality counters from one element list.
  pub(crate) fn zset_counter_rewrite(
    &self,
    version: u64,
    item_li: &[ZItem],
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    if item_li.is_empty() {
      return;
    }
    let mut cnt = [0_u64; ZSET_SHARD_CNT];
    for item in item_li {
      let slot = usize::from(counter_shard_of(&item.member));
      cnt[slot] = cnt[slot].saturating_add(1);
    }
    for (slot, value) in cnt.iter().enumerate() {
      if *value == 0 {
        continue;
      }
      let key = counter_slot_key(self.tenant_id, self.db_id, version, slot as u8);
      mutation_li.push(MutationEntry::put(&key, &value.to_be_bytes()));
    }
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
    key: &[u8],
    old: Option<&ValkeyMeta>,
    mut item_li: Vec<ZItem>,
    expire_at_ms: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    zset_item_sort(&mut item_li);
    if item_li.is_empty() {
      if let Some(meta) = old {
        self.push_drop(key, meta, mutation_li)?;
      }
      return Ok(());
    }
    let inline = zset_inline_fits(&item_li);
    let keep_external =
      old.is_some_and(|meta| meta.kind == ValkeyType::ZSet && zset_is_external(meta));
    if inline && !keep_external {
      if let Some(meta) = old.filter(|meta| meta.kind == ValkeyType::ZSet && zset_is_inline(meta)) {
        let mut next = meta.clone();
        next.expire_at_ms = expire_at_ms;
        next.encoding = ZSET_ENC_INLINE;
        next.len_mode = 0;
        next.exact_len = i64::try_from(item_li.len()).map_err(|_| Error::TooLarge)?;
        next.ext_header = zset_inline_encode(&item_li)?;
        return self.push_meta(key, &next, mutation_li);
      }
      let version = self.zset_next_version(old).await?;
      let mut meta = ValkeyMeta::new(ValkeyType::ZSet, version);
      meta.expire_at_ms = expire_at_ms;
      meta.exact_len = i64::try_from(item_li.len()).map_err(|_| Error::TooLarge)?;
      meta.ext_header = zset_inline_encode(&item_li)?;
      self.push_meta(key, &meta, mutation_li)?;
      if let Some(old) = old {
        self.push_gc(old, mutation_li)?;
      }
      return Ok(());
    }
    self
      .zset_write_external(key, old, &item_li, expire_at_ms, mutation_li)
      .await
  }

  /// Writes one external sorted-set version with both indexes and counters.
  async fn zset_write_external(
    &self,
    key: &[u8],
    old: Option<&ValkeyMeta>,
    item_li: &[ZItem],
    expire_at_ms: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let version = self.zset_next_version(old).await?;
    for item in item_li {
      let sortable = zset_sortable_encode(item.score);
      let data_key = self.zset_data_key_of(version, &item.member);
      mutation_li.push(MutationEntry::put(&data_key, &item.score.to_le_bytes()));
      let index_key = self.zset_index_key_of(version, sortable, &item.member);
      mutation_li.push(MutationEntry::put(&index_key, &[]));
    }
    self.zset_counter_rewrite(version, item_li, mutation_li);
    let meta = ValkeyMeta {
      kind: ValkeyType::ZSet,
      version,
      expire_at_ms,
      encoding: ZSET_ENC_EXTERNAL,
      len_mode: ZSET_LEN_MODE_SHARDED,
      exact_len: -1,
      ext_header: Vec::new(),
    };
    self.push_meta(key, &meta, mutation_li)?;
    if let Some(old) = old {
      self.push_gc(old, mutation_li)?;
    }
    Ok(())
  }

  /// Allocates one container version newer than the replaced metadata.
  pub(crate) async fn zset_next_version(&self, old: Option<&ValkeyMeta>) -> Result<u64> {
    let version = self.backend.tso().await?;
    if version == 0 || old.is_some_and(|meta| version <= meta.version) {
      return Err(Error::VersionReuse);
    }
    Ok(version)
  }
}
