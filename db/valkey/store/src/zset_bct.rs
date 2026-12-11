//! Dynamic anchor bucket count tree of large sorted sets.
//!
//! The tree is absent until the first rank query of a set that exceeds
//! [`ZSET_BCT_MIN_CARD`], so timestamp and delayed-queue workloads that only
//! call `ZADD`, `ZREM`, `ZRANGEBYSCORE` or `ZPOPMIN` never pay a tree write.
//! Once materialized, a single level of anchors partitions the score order into
//! buckets of [`ZSET_BCT_LEAF_MIN`]..=[`ZSET_BCT_LEAF_MAX`] elements. A bucket
//! that grows past the maximum splits at its local median and two neighboring
//! buckets merge when their combined size still fits, so a hot range never
//! forces a whole-tree rebuild. Anchor records are `zerocopy` `#[repr(C)]`
//! structures; every update touches only the buckets named by the mutation.

use anydb_kv::{KvClient, MutationEntry};
use ihash::HashMap;
use zerocopy::{IntoBytes, byteorder::big_endian::U64};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  store::View,
  zset::{
    ZBctAnchor, ZItem, ZSET_BCT_LEAF_MAX, ZSET_BCT_LEAF_MIN, ZSET_BCT_LEVEL_LEAF,
    ZSET_BCT_MIN_CARD, ZSET_SWEEP_PAGE, ZSetHeader, zset_bct_decode, zset_bct_key,
    zset_bct_level_end, zset_bct_prefix, zset_bct_row_prefix, zset_count_shift, zset_index_decode,
    zset_is_inline, zset_sortable_decode,
  },
};

/// Anchor rows examined by one page of a tree walk.
const BCT_PAGE: u32 = 256;
/// Largest number of splits and merges applied by one maintenance pass.
const BCT_REBALANCE_BUDGET: usize = 64;
/// Attempts of one post-commit maintenance pass.
const BCT_MAINTAIN_RETRY: usize = 3;

/// One score transition applied to the tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ZBctChange {
  /// Sortable score before the mutation, if the member existed.
  pub old_sortable: Option<u64>,
  /// Sortable score after the mutation, if the member still exists.
  pub new_sortable: Option<u64>,
}

impl ZBctChange {
  /// Builds one score transition.
  #[inline]
  #[must_use]
  pub(crate) fn new(old_sortable: Option<u64>, new_sortable: Option<u64>) -> Self {
    Self {
      old_sortable,
      new_sortable,
    }
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Runs the post-commit tree maintenance as a bounded best effort.
  ///
  /// The caller already committed its primary write, so a retryable transaction
  /// conflict in this separate transaction must not surface as a command error
  /// and make the client replay the primary write. Retrying absorbs it; if every
  /// attempt loses, the committed anchors stay consistent and the next write
  /// runs the same bounded pass again. Every other failure is real data
  /// corruption or a namespace violation and is reported to the caller.
  pub(crate) async fn zset_bct_maintain(&self, key: &[u8]) -> Result<()> {
    for _ in 0..BCT_MAINTAIN_RETRY {
      match self.zset_bct_rebalance(key).await {
        Ok(()) => return Ok(()),
        Err(Error::Kv(err)) if err.is_retryable() => {}
        Err(err) => return Err(err),
      }
    }
    Ok(())
  }

  /// Builds the anchor level before a rank query needs it.
  ///
  /// The build runs in its own transaction, so the command that asked for the
  /// first rank observes the committed anchors with a fresh snapshot. This is
  /// the deferred `bct_build` step: ordinary writes never rebuild the tree and
  /// the first rank query pays one bounded index sweep.
  pub(crate) async fn zset_bct_ensure(&self, key: &[u8]) -> Result<()> {
    let view = self.snapshot_view().await?;
    let Some(meta) = self
      .fetch_meta_view(&view, &[key.to_vec()])
      .await?
      .pop()
      .flatten()
    else {
      return Ok(());
    };
    if meta.bct_enabled() || zset_is_inline(&meta) || meta.kind != ValkeyType::ZSet {
      return Ok(());
    }
    if self.zset_card_view(&view, &meta).await? <= ZSET_BCT_MIN_CARD {
      return Ok(());
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    };
    if meta.bct_enabled() || self.zset_card_view(&view, &meta).await? <= ZSET_BCT_MIN_CARD {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    }
    self
      .zset_bct_build(&view, key, &meta, &mut mutation_li)
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    // An equal-score run can make the initial buckets larger than the target,
    // so the same bounded split pass runs once right after the build.
    self.zset_bct_maintain(key).await?;
    Ok(())
  }

  /// Scans every index row once and writes the dynamic anchor level.
  async fn zset_bct_build(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<ValkeyMeta> {
    let (start, end) = self.zset_index_range(meta.version);
    let mut anchor_li: Vec<ZBctAnchor> = Vec::new();
    let mut leaf_start = 0_u64;
    let mut leaf_last = 0_u64;
    let mut leaf_cnt = 0_u64;
    let mut cursor = start.clone();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let (sortable, _) = zset_index_decode(&start, &row_key)?;
        // A bucket boundary is a score boundary: an equal-score run stays in
        // one bucket, so two anchors never share the same start key.
        if leaf_cnt >= ZSET_BCT_LEAF_MAX && sortable != leaf_last {
          anchor_li.push(ZBctAnchor::new(leaf_start, leaf_cnt));
          leaf_cnt = 0;
        }
        if leaf_cnt == 0 {
          leaf_start = sortable;
        }
        leaf_last = sortable;
        leaf_cnt = leaf_cnt.saturating_add(1);
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    if leaf_cnt != 0 {
      anchor_li.push(ZBctAnchor::new(leaf_start, leaf_cnt));
    }
    self.zset_bct_write_anchor_li(meta.version, &anchor_li, mutation_li);
    let mut next = meta.clone();
    next.set_bct_enabled(true);
    let header = ZSetHeader {
      leaf_cnt: U64::new(u64::try_from(anchor_li.len()).map_err(|_| Error::TooLarge)?),
    };
    header.encode(&mut next);
    self.push_meta(key, &next, mutation_li)?;
    Ok(next)
  }

  /// Applies score transitions to the leaf anchor counts.
  ///
  /// Returns whether a bucket crossed its size bounds and needs the post-commit
  /// maintenance pass. That pass runs after the metadata commit so it observes
  /// the final rows, which keeps median splits exact without a second scan.
  pub(crate) async fn zset_bct_apply(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    change_li: &[ZBctChange],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<bool> {
    if !meta.bct_enabled() || change_li.is_empty() {
      return Ok(false);
    }
    let anchor_li = self.zset_bct_anchor_li(view, meta.version).await?;
    if anchor_li.is_empty() {
      return Ok(true);
    }
    let first_start = anchor_li
      .first()
      .map(|anchor| anchor.start.get())
      .unwrap_or(0);
    let mut delta_by_start: HashMap<u64, i64> = HashMap::default();
    let mut min_start = first_start;
    for change in change_li {
      if let Some(old) = change.old_sortable {
        let start = zset_bct_locate(&anchor_li, old);
        *delta_by_start.entry(start).or_insert(0) -= 1;
      }
      if let Some(new) = change.new_sortable {
        let start = zset_bct_locate(&anchor_li, new);
        min_start = min_start.min(new);
        *delta_by_start.entry(start).or_insert(0) += 1;
      }
    }
    let mut rebalance = false;
    let mut first_next = None;
    for anchor in &anchor_li {
      if let Some(delta) = delta_by_start.remove(&anchor.start.get()) {
        let next = zset_count_shift(anchor.count.get(), delta);
        if !(ZSET_BCT_LEAF_MIN..=ZSET_BCT_LEAF_MAX).contains(&next) {
          rebalance = true;
        }
        if anchor.start.get() == first_start {
          first_next = Some(next);
        }
        self.zset_bct_put_anchor(meta.version, anchor.start.get(), next, mutation_li);
      }
    }
    // A new minimum score extends the first bucket downwards; its stale start
    // would otherwise hide the element from a rank seek.
    if min_start < first_start
      && let Some(first) = anchor_li.first()
    {
      let count = first_next.unwrap_or_else(|| first.count.get());
      self.zset_bct_delete_anchor(meta.version, first.start.get(), mutation_li);
      self.zset_bct_put_anchor(meta.version, min_start, count, mutation_li);
    }
    Ok(rebalance)
  }

  /// Splits and merges out-of-range buckets after the metadata commit.
  pub(crate) async fn zset_bct_rebalance(&self, key: &[u8]) -> Result<()> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    };
    if !meta.bct_enabled() {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    }
    let mut anchor_li = self.zset_bct_anchor_li(&view, meta.version).await?;
    if anchor_li.is_empty() {
      if self.zset_card_view(&view, &meta).await? > ZSET_BCT_MIN_CARD {
        self
          .zset_bct_build(&view, key, &meta, &mut mutation_li)
          .await?;
      }
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    }
    let mut budget = BCT_REBALANCE_BUDGET;
    let mut changed = false;
    let mut idx = 0_usize;
    while idx < anchor_li.len() && budget > 0 {
      let anchor = anchor_li[idx];
      let next_start = anchor_li
        .get(idx + 1)
        .map(|next| next.start.get())
        .unwrap_or(u64::MAX);
      if anchor.count.get() > ZSET_BCT_LEAF_MAX {
        budget -= 1;
        let Some(split) = self
          .zset_bct_split(&view, meta.version, anchor, next_start)
          .await?
        else {
          // An equal-score run cannot split on a score boundary; advance so the
          // pass does not burn its budget on the same bucket.
          idx += 1;
          continue;
        };
        self.zset_bct_put_anchor(meta.version, anchor.start.get(), split.0, &mut mutation_li);
        self.zset_bct_put_anchor(meta.version, split.1, split.2, &mut mutation_li);
        anchor_li[idx] = ZBctAnchor::new(anchor.start.get(), split.0);
        anchor_li.insert(idx + 1, ZBctAnchor::new(split.1, split.2));
        changed = true;
        // The left half of a bucket larger than `2 * ZSET_BCT_LEAF_MAX` can
        // still exceed the maximum; split it again before moving on.
        if anchor_li[idx].count.get() <= ZSET_BCT_LEAF_MAX {
          idx += 1;
        }
        continue;
      }
      if anchor.count.get() < ZSET_BCT_LEAF_MIN {
        // Prefer merging a small bucket into its left neighbour, which removes
        // the current anchor and keeps the smaller tail bucket from surviving.
        if idx > 0 {
          let prev = anchor_li[idx - 1];
          let combined = prev.count.get().saturating_add(anchor.count.get());
          if combined <= ZSET_BCT_LEAF_MAX {
            budget -= 1;
            self.zset_bct_delete_anchor(meta.version, anchor.start.get(), &mut mutation_li);
            self.zset_bct_put_anchor(meta.version, prev.start.get(), combined, &mut mutation_li);
            anchor_li[idx - 1] = ZBctAnchor::new(prev.start.get(), combined);
            anchor_li.remove(idx);
            changed = true;
            continue;
          }
        }
        if let Some(next) = anchor_li.get(idx + 1).copied() {
          let combined = anchor.count.get().saturating_add(next.count.get());
          if combined <= ZSET_BCT_LEAF_MAX {
            budget -= 1;
            self.zset_bct_delete_anchor(meta.version, next.start.get(), &mut mutation_li);
            self.zset_bct_put_anchor(meta.version, anchor.start.get(), combined, &mut mutation_li);
            anchor_li[idx] = ZBctAnchor::new(anchor.start.get(), combined);
            anchor_li.remove(idx + 1);
            changed = true;
          }
        }
      }
      idx += 1;
    }
    if changed {
      let mut next_meta = meta;
      let header = ZSetHeader {
        leaf_cnt: U64::new(u64::try_from(anchor_li.len()).map_err(|_| Error::TooLarge)?),
      };
      header.encode(&mut next_meta);
      self.push_meta(key, &next_meta, &mut mutation_li)?;
    }
    self.finish_txn(txn, mutation_li).await?;
    Ok(())
  }

  /// Splits one oversized bucket at its local median.
  ///
  /// Returns the left count, the new bucket start and the right count. A bucket
  /// whose elements all share one score cannot be split on a score boundary and
  /// is left untouched.
  async fn zset_bct_split(
    &self,
    view: &View<'_, B>,
    version: u64,
    anchor: ZBctAnchor,
    next_start: u64,
  ) -> Result<Option<(u64, u64, u64)>> {
    let mut sortable_li = self
      .zset_bct_bucket_sortable_li(view, version, anchor.start.get(), next_start)
      .await?;
    let total = u64::try_from(sortable_li.len()).map_err(|_| Error::TooLarge)?;
    if total < 2 {
      return Ok(None);
    }
    let mid = usize::try_from(total / 2).map_err(|_| Error::TooLarge)?;
    // Only a distinct-score boundary keeps the two anchor start keys apart;
    // pick the boundary closest to the median so equal-score runs stay whole
    // while both sides remain non-empty.
    let mut best = None;
    let mut best_dist = usize::MAX;
    for idx in 1..sortable_li.len() {
      if sortable_li[idx] == sortable_li[idx - 1] {
        continue;
      }
      let dist = idx.abs_diff(mid);
      if dist < best_dist {
        best_dist = dist;
        best = Some(idx);
      }
    }
    let Some(left) = best else {
      return Ok(None);
    };
    let boundary = sortable_li.get(left).copied().ok_or(Error::CorruptZSet)?;
    let right = total.saturating_sub(u64::try_from(left).map_err(|_| Error::TooLarge)?);
    if right == 0 {
      return Ok(None);
    }
    sortable_li.clear();
    Ok(Some((
      u64::try_from(left).map_err(|_| Error::TooLarge)?,
      boundary,
      right,
    )))
  }

  /// Collects the sortable scores of one bucket in ascending order.
  async fn zset_bct_bucket_sortable_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    start: u64,
    next_start: u64,
  ) -> Result<Vec<u64>> {
    let prefix = self.zset_index_range(version).0;
    let begin = self.zset_index_key_of(version, start, b"");
    let end = if next_start == u64::MAX {
      self.zset_index_range(version).1
    } else {
      self.zset_index_key_of(version, next_start, b"")
    };
    let mut out = Vec::new();
    let mut cursor = begin;
    while cursor < end {
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let (sortable, _) = zset_index_decode(&prefix, &row_key)?;
        out.push(sortable);
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Exact ascending rank of one index position.
  pub(crate) async fn zset_bct_rank(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    sortable: u64,
    member: &[u8],
  ) -> Result<u64> {
    let anchor_li = self.zset_bct_anchor_li(view, meta.version).await?;
    let leaf_start = zset_bct_locate(&anchor_li, sortable);
    let mut rank = 0_u64;
    for anchor in &anchor_li {
      if anchor.start.get() >= leaf_start {
        break;
      }
      rank = rank.saturating_add(anchor.count.get());
    }
    let start = self.zset_index_key_of(meta.version, leaf_start, b"");
    let end = self.zset_index_key_of(meta.version, sortable, member);
    if start < end {
      rank = rank.saturating_add(self.zset_count_range(view, &start, &end).await?);
    }
    Ok(rank)
  }

  /// Element at one ascending rank.
  pub(crate) async fn zset_bct_seek(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    rank: u64,
  ) -> Result<Option<ZItem>> {
    let anchor_li = self.zset_bct_anchor_li(view, meta.version).await?;
    let mut acc = 0_u64;
    let mut target = None;
    for (idx, anchor) in anchor_li.iter().enumerate() {
      let next = acc.saturating_add(anchor.count.get());
      if next > rank {
        target = Some((idx, rank.saturating_sub(acc)));
        break;
      }
      acc = next;
    }
    let Some((idx, skip)) = target else {
      return Ok(None);
    };
    let anchor = anchor_li.get(idx).copied().ok_or(Error::CorruptZSet)?;
    let next_start = anchor_li
      .get(idx + 1)
      .map(|next| next.start.get())
      .unwrap_or(u64::MAX);
    let start = self.zset_index_key_of(meta.version, anchor.start.get(), b"");
    let end = if next_start == u64::MAX {
      self.zset_index_range(meta.version).1
    } else {
      self.zset_index_key_of(meta.version, next_start, b"")
    };
    self
      .zset_seek_index(view, meta.version, &start, &end, skip)
      .await
  }

  /// Counts index rows strictly inside one half-open range.
  pub(crate) async fn zset_count_range(
    &self,
    view: &View<'_, B>,
    start: &[u8],
    end: &[u8],
  ) -> Result<u64> {
    let mut cursor = start.to_vec();
    let mut cnt = 0_u64;
    loop {
      let pair_li = self.view_scan(view, &cursor, end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      cnt = cnt.saturating_add(u64::try_from(page_len).map_err(|_| Error::TooLarge)?);
      for (row_key, _) in pair_li {
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(cnt)
  }

  /// Returns the index element at `skip` inside a half-open range.
  async fn zset_seek_index(
    &self,
    view: &View<'_, B>,
    version: u64,
    start: &[u8],
    end: &[u8],
    skip: u64,
  ) -> Result<Option<ZItem>> {
    let prefix = self.zset_index_range(version).0;
    let mut cursor = start.to_vec();
    let mut rest = skip;
    loop {
      let pair_li = self.view_scan(view, &cursor, end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        if rest == 0 {
          let (sortable, member) = zset_index_decode(&prefix, &row_key)?;
          return Ok(Some(ZItem::new(zset_sortable_decode(sortable), member)));
        }
        rest -= 1;
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(None)
  }

  /// Reads every leaf anchor in ascending start order.
  pub(crate) async fn zset_bct_anchor_li(
    &self,
    view: &View<'_, B>,
    version: u64,
  ) -> Result<Vec<ZBctAnchor>> {
    let prefix = zset_bct_row_prefix(self.tenant_id, self.phys_db_id.get(), version);
    let start = zset_bct_prefix(
      self.tenant_id,
      self.phys_db_id.get(),
      version,
      ZSET_BCT_LEVEL_LEAF,
      0,
    );
    let end = zset_bct_level_end(
      self.tenant_id,
      self.phys_db_id.get(),
      version,
      ZSET_BCT_LEVEL_LEAF,
    );
    let mut cursor = start;
    let mut out = Vec::new();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, BCT_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, raw) in pair_li {
        let (_, anchor_start) = zset_bct_decode(&prefix, &row_key)?;
        let mut anchor = ZBctAnchor::decode(&raw)?;
        anchor.start = U64::new(anchor_start);
        out.push(anchor);
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < BCT_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Rewrites one leaf anchor count.
  fn zset_bct_put_anchor(
    &self,
    version: u64,
    start: u64,
    count: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    if count == 0 {
      self.zset_bct_delete_anchor(version, start, mutation_li);
      return;
    }
    let key = zset_bct_key(
      self.tenant_id,
      self.phys_db_id.get(),
      version,
      ZSET_BCT_LEVEL_LEAF,
      start,
    );
    let value = ZBctAnchor::new(start, count);
    mutation_li.push(MutationEntry::put(&key, value.as_bytes()));
  }

  /// Removes one leaf anchor.
  fn zset_bct_delete_anchor(&self, version: u64, start: u64, mutation_li: &mut Vec<MutationEntry>) {
    let key = zset_bct_key(
      self.tenant_id,
      self.phys_db_id.get(),
      version,
      ZSET_BCT_LEVEL_LEAF,
      start,
    );
    mutation_li.push(MutationEntry::delete(&key));
  }

  /// Writes one set of leaf anchors.
  fn zset_bct_write_anchor_li(
    &self,
    version: u64,
    anchor_li: &[ZBctAnchor],
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    for anchor in anchor_li {
      self.zset_bct_put_anchor(version, anchor.start.get(), anchor.count.get(), mutation_li);
    }
  }
}

/// Selects the bucket whose start is the greatest one not above `sortable`.
fn zset_bct_locate(anchor_li: &[ZBctAnchor], sortable: u64) -> u64 {
  let mut start = anchor_li
    .first()
    .map(|anchor| anchor.start.get())
    .unwrap_or(0);
  for anchor in anchor_li {
    if anchor.start.get() > sortable {
      break;
    }
    start = anchor.start.get();
  }
  start
}
