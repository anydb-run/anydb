//! Dynamic anchor bucket count tree of large sorted sets.
//!
//! The tree is absent until the first rank query of a set that exceeds
//! [`ZSET_BCT_MIN_CARD`], so timestamp and delayed-queue workloads that only
//! call `ZADD`, `ZREM`, `ZRANGEBYSCORE` or `ZPOPMIN` never pay a tree write.
//! Once materialized, a root level groups consecutive leaf buckets and every
//! leaf bucket spreads its count over [`ZSET_BCT_SHARD_CNT`] shard rows keyed
//! by the sortable score of the contributing element, so concurrent writers of
//! one hot score bucket never serialize on a single anchor row. A bucket that
//! grows past the maximum splits at its local median and two neighboring
//! buckets merge when their combined size still fits, so a hot range never
//! forces a whole-tree rebuild. Anchor records are `zerocopy` `#[repr(C)]`
//! structures; every update touches only the shard rows named by the mutation.

use anydb_kv::{KvClient, MutationEntry};
use ihash::HashMap;
use zerocopy::{IntoBytes, byteorder::big_endian::U64};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  store::View,
  zset::{
    ZBctAnchor, ZItem, ZSET_BCT_LEAF_MAX, ZSET_BCT_LEAF_MIN, ZSET_BCT_LEVEL_ROOT,
    ZSET_BCT_MIN_CARD, ZSET_BCT_SHARD_CNT, ZSET_SWEEP_PAGE, ZSetHeader, zset_bct_shard_key,
    zset_bct_shard_of, zset_count_shift, zset_index_decode,
  },
  zset_bct_root::zset_bct_root_index,
};

mod alert;
mod build;
mod fix;

use self::{
  alert::{
    ALERT_CORRUPT, ALERT_FAILED, ALERT_QUARANTINE_FAILED, ALERT_RETRY_EXHAUSTED, pause_gate,
    push_alert,
  },
  fix::ZBctFixer,
};

/// Largest number of splits and merges applied by one maintenance pass.
const BCT_REBALANCE_BUDGET: usize = 64;
/// Attempts of one post-commit maintenance pass.
const BCT_MAINTAIN_RETRY: usize = 3;

/// Staged leaf shard deltas and their mutation buffer of one apply pass.
struct ZBctDelta<'a> {
  /// Pending `(bucket start, shard) -> delta` writes.
  leaf: HashMap<(u64, u8), i64>,
  /// Mutation buffer the shard writes are staged into.
  mutation_li: &'a mut Vec<MutationEntry>,
}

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
  /// The caller already committed its primary write, so no maintenance failure
  /// may surface as a command error and make the client replay that write. The
  /// pass is fenced by `expected_version`: a key that was replaced, expired or
  /// retyped after the commit is left untouched. Retryable conflicts are
  /// absorbed by a bounded retry; any remaining failure is reported through the
  /// out-of-band alert queue and the untrusted tree is disabled so later rank
  /// queries fall back to the exact index scan instead of trusting bad counts.
  pub(crate) async fn zset_bct_maintain(&self, key: &[u8], expected_version: u64) {
    pause_gate().await;
    for _ in 0..BCT_MAINTAIN_RETRY {
      match self.zset_bct_rebalance(key, expected_version).await {
        Ok(()) => return,
        Err(Error::Kv(err)) if err.is_retryable() => {}
        Err(err) => {
          let kind = match err {
            Error::CorruptMeta | Error::CorruptZSet => ALERT_CORRUPT,
            _ => ALERT_FAILED,
          };
          push_alert(key, expected_version, kind);
          self.zset_bct_quarantine(key, expected_version).await;
          return;
        }
      }
    }
    push_alert(key, expected_version, ALERT_RETRY_EXHAUSTED);
    self.zset_bct_quarantine(key, expected_version).await;
  }

  /// Disables an untrusted tree after a bounded maintenance failure.
  async fn zset_bct_quarantine(&self, key: &[u8], expected_version: u64) {
    for _ in 0..BCT_MAINTAIN_RETRY {
      match self.zset_bct_quarantine_once(key, expected_version).await {
        Ok(()) => return,
        Err(Error::Kv(err)) if err.is_retryable() => {}
        Err(_) => {
          push_alert(key, expected_version, ALERT_QUARANTINE_FAILED);
          return;
        }
      }
    }
    push_alert(key, expected_version, ALERT_QUARANTINE_FAILED);
  }

  /// Clears the BCT flag of the fenced container in one small transaction.
  ///
  /// Clearing the flag makes every rank query use the exact index scan and lets
  /// the next rank query rebuild the tree from that exact source. The stale
  /// anchor rows stay behind until that rebuild replaces them.
  async fn zset_bct_quarantine_once(&self, key: &[u8], expected_version: u64) -> Result<()> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let (mut meta_li, _expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(mut meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    };
    if !zset_bct_fence_matches(&meta, expected_version) {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    }
    meta.set_bct_enabled(false);
    self.push_meta(key, &meta, &mut mutation_li)?;
    self.finish_txn(txn, mutation_li).await
  }

  /// Applies score transitions to the sharded leaf anchor counts.
  ///
  /// Only the root groups named by a transition contribute bucket rows, so an
  /// update of one member reads one bounded group instead of every leaf of a
  /// billion-element tree. Each delta lands on the shard row selected by the
  /// moved element's own score, so concurrent writers of one hot bucket write
  /// distinct rows. Returns whether a bucket crossed its size bounds and needs
  /// the post-commit maintenance pass; that pass runs after the metadata commit
  /// so it observes the final rows.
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
    let root_li = self.zset_bct_root_li(view, meta.version).await?;
    if root_li.is_empty() {
      return Ok(true);
    }
    let first_root_start = root_li.first().map_or(0, |root| root.start.get());
    // Only the root groups touched by a score transition contribute leaf rows,
    // so an update of one member reads one bounded group instead of every leaf
    // of a billion-element tree.
    let mut group_idx_li: Vec<usize> = Vec::new();
    for change in change_li {
      for sortable in [change.old_sortable, change.new_sortable]
        .into_iter()
        .flatten()
      {
        let idx = zset_bct_root_index(&root_li, sortable);
        if !group_idx_li.contains(&idx) {
          group_idx_li.push(idx);
        }
      }
    }
    group_idx_li.sort_unstable();
    let mut anchor_li: Vec<ZBctAnchor> = Vec::new();
    for idx in &group_idx_li {
      let begin = root_li.get(*idx).map_or(0, |root| root.start.get());
      let end = root_li
        .get(idx + 1)
        .map_or(u64::MAX, |root| root.start.get());
      let row_li = self
        .zset_bct_leaf_li_range(view, meta.version, begin, end)
        .await?;
      for anchor in fold_anchor_li(&row_li) {
        if anchor_li
          .last()
          .is_none_or(|last| last.start.get() != anchor.start.get())
        {
          anchor_li.push(anchor);
        }
      }
    }
    if anchor_li.is_empty() {
      return Ok(true);
    }
    let mut root_delta: HashMap<u64, i64> = HashMap::default();
    let mut delta = ZBctDelta {
      leaf: HashMap::default(),
      mutation_li,
    };
    // The first live leaf of the touched groups: a score below it finds no
    // bucket of its own and must never be absorbed by the fallback bucket,
    // whose start lies above the score.
    let first_leaf_start = anchor_li
      .first()
      .map(|anchor| anchor.start.get())
      .unwrap_or(first_root_start);
    for change in change_li {
      for (sortable, score_delta) in [(change.old_sortable, -1_i64), (change.new_sortable, 1_i64)] {
        let Some(sortable) = sortable else {
          continue;
        };
        let root_idx = zset_bct_root_index(&root_li, sortable);
        let root_start = root_li.get(root_idx).map_or(0, |root| root.start.get());
        // Key the delta at the owning root group start when the score falls
        // below every live leaf: the extend pass re-keys it into the new
        // global first bucket, and a hole between a stale root start and the
        // first live leaf gains its own bucket there.
        let start = if sortable < first_leaf_start {
          root_start
        } else {
          zset_bct_locate(&anchor_li, sortable)
        };
        let shard = zset_bct_shard_of(sortable);
        *delta.leaf.entry((start, shard)).or_insert(0) += score_delta;
        *root_delta.entry(root_start).or_insert(0) += score_delta;
      }
    }
    // Only a score strictly below both the global first root start and the
    // first live leaf extends the first anchor downwards. The two starts fall
    // apart once the global first bucket has been emptied: its rows are gone
    // while the first root row keeps the stale start, and a new global minimum
    // must still gain a bucket of its own instead of landing in no bucket.
    let new_min = change_li
      .iter()
      .filter_map(|change| change.new_sortable)
      .min();
    let extend_first = new_min.is_some_and(|min| {
      anchor_li
        .first()
        .is_some_and(|first| min < first_root_start.min(first.start.get()))
    });
    let mut rebalance = false;
    if extend_first {
      let extend_to = new_min.unwrap_or(first_root_start);
      rebalance |= self
        .zset_bct_rekey_bucket(view, meta.version, first_root_start, extend_to, &mut delta)
        .await?;
      // The first root group starts at its first leaf, so its own row moves
      // down together with the bucket it now covers.
      if let Some(first) = root_li.first() {
        let root_shift = root_delta.remove(&first_root_start).unwrap_or(0);
        let next = zset_count_shift(first.count.get(), root_shift);
        self.zset_bct_delete_level(
          meta.version,
          ZSET_BCT_LEVEL_ROOT,
          first_root_start,
          delta.mutation_li,
        );
        self.zset_bct_put_level(
          meta.version,
          ZSET_BCT_LEVEL_ROOT,
          &ZBctAnchor::new(extend_to, next),
          delta.mutation_li,
        );
      }
    }
    self
      .zset_bct_apply_delta(view, meta.version, &mut delta, &mut rebalance)
      .await?;
    self.zset_bct_apply_root(meta.version, &root_li, &root_delta, mutation_li);
    Ok(rebalance)
  }

  /// Moves the first bucket's shard rows down to a new global minimum score.
  ///
  /// The bucket keeps its per-shard decomposition; only its start key moves, so
  /// every shard row is re-keyed and the deltas of the extending elements merge
  /// into the same rows.
  async fn zset_bct_rekey_bucket(
    &self,
    view: &View<'_, B>,
    version: u64,
    from_start: u64,
    to_start: u64,
    delta: &mut ZBctDelta<'_>,
  ) -> Result<bool> {
    if from_start == to_start {
      return Ok(false);
    }
    let stored = self
      .zset_bct_bucket_shard_li(view, version, from_start)
      .await?;
    let mut rebalance = false;
    for shard in 0..ZSET_BCT_SHARD_CNT {
      let cur = stored
        .iter()
        .find(|(row_shard, _)| *row_shard == shard)
        .map_or(0, |(_, count)| *count);
      let delta_value = delta.leaf.remove(&(from_start, shard)).unwrap_or(0);
      let next = zset_count_shift(cur, delta_value);
      if next > 0 && !(ZSET_BCT_LEAF_MIN..=ZSET_BCT_LEAF_MAX).contains(&next) {
        rebalance = true;
      }
      self.zset_bct_put_shard(version, to_start, shard, next, delta.mutation_li);
      if cur > 0 {
        let key = zset_bct_shard_key(
          self.tenant_id,
          self.phys_db.get(),
          version,
          from_start,
          shard,
        );
        delta.mutation_li.push(MutationEntry::delete(&key));
      }
    }
    Ok(rebalance)
  }

  /// Writes every remaining leaf shard delta onto its current row value.
  async fn zset_bct_apply_delta(
    &self,
    view: &View<'_, B>,
    version: u64,
    delta: &mut ZBctDelta<'_>,
    rebalance: &mut bool,
  ) -> Result<()> {
    if delta.leaf.is_empty() {
      return Ok(());
    }
    let probe_li: Vec<(u64, u8)> = delta.leaf.keys().copied().collect();
    let key_li: Vec<Vec<u8>> = probe_li
      .iter()
      .map(|(start, shard)| {
        zset_bct_shard_key(self.tenant_id, self.phys_db.get(), version, *start, *shard)
      })
      .collect();
    let raw_li = self.view_get_li(view, key_li).await?;
    for ((start, shard), raw) in probe_li.into_iter().zip(raw_li) {
      let delta_value = delta.leaf.remove(&(start, shard)).unwrap_or(0);
      let cur = match raw {
        Some(raw) => ZBctAnchor::decode(&raw)?.count.get(),
        None => 0,
      };
      let next = zset_count_shift(cur, delta_value);
      if next > 0 && !(ZSET_BCT_LEAF_MIN..=ZSET_BCT_LEAF_MAX).contains(&next) {
        *rebalance = true;
      }
      self.zset_bct_put_shard(version, start, shard, next, delta.mutation_li);
    }
    Ok(())
  }

  /// Writes the root deltas of one apply pass onto the plain root rows.
  fn zset_bct_apply_root(
    &self,
    version: u64,
    root_li: &[ZBctAnchor],
    root_delta: &HashMap<u64, i64>,
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    for (start, delta) in root_delta {
      let Some(anchor) = root_li.iter().find(|root| root.start.get() == *start) else {
        continue;
      };
      let next = zset_count_shift(anchor.count.get(), *delta);
      self.zset_bct_put_level(
        version,
        ZSET_BCT_LEVEL_ROOT,
        &ZBctAnchor::new(anchor.start.get(), next),
        mutation_li,
      );
    }
  }

  /// Splits and merges out-of-range buckets after the metadata commit.
  ///
  /// The pass never loads the whole leaf level into memory: one paged sweep
  /// collects the out-of-range bucket starts and every fix then reads only its
  /// own bucket rows, its neighbours and the affected root groups. It first
  /// fences the container by `expected_version`, kind and expiry, so a key that
  /// was replaced after the primary commit is never touched.
  pub(crate) async fn zset_bct_rebalance(&self, key: &[u8], expected_version: u64) -> Result<()> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let (mut meta_li, _expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    };
    if !zset_bct_fence_matches(&meta, expected_version) {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    }
    let root_li = self.zset_bct_root_li(&view, meta.version).await?;
    let (offender_li, row_cnt) = self.zset_bct_sweep(&view, meta.version).await?;
    if row_cnt == 0 && self.zset_card_view(&view, &meta).await? > ZSET_BCT_MIN_CARD {
      self
        .zset_bct_build(&view, key, &meta, &mut mutation_li)
        .await?;
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    }
    if row_cnt == 0 {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    }
    let mut budget = BCT_REBALANCE_BUDGET;
    let mut fixer = ZBctFixer::new(self, meta.version, &root_li, &mut mutation_li);
    for start in offender_li {
      if budget == 0 {
        break;
      }
      fixer.fix_bucket(&view, start, &mut budget).await?;
    }
    let (root_changed, row_delta) = fixer.finish();
    if root_changed || row_delta != 0 {
      let mut next_meta = meta;
      let header = ZSetHeader {
        leaf_cnt: U64::new(row_cnt.saturating_add_signed(row_delta)),
      };
      header.encode(&mut next_meta);
      self.push_meta(key, &next_meta, &mut mutation_li)?;
    }
    self.finish_txn(txn, mutation_li).await?;
    Ok(())
  }

  /// Exact ascending rank of one index position.
  pub(crate) async fn zset_bct_rank(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    sortable: u64,
    member: &[u8],
  ) -> Result<u64> {
    let root_li = self.zset_bct_root_li(view, meta.version).await?;
    let (leaf_begin, leaf_end, mut rank) = if root_li.is_empty() {
      (0_u64, u64::MAX, 0_u64)
    } else {
      let idx = zset_bct_root_index(&root_li, sortable);
      let mut rank = 0_u64;
      for root in &root_li[..idx] {
        rank = rank.saturating_add(root.count.get());
      }
      let begin = root_li.get(idx).map_or(0, |root| root.start.get());
      let end = root_li
        .get(idx + 1)
        .map_or(u64::MAX, |root| root.start.get());
      (begin, end, rank)
    };
    let row_li = self
      .zset_bct_leaf_li_range(view, meta.version, leaf_begin, leaf_end)
      .await?;
    let leaf_li = fold_anchor_li(&row_li);
    let leaf_start = zset_bct_locate(&leaf_li, sortable);
    for anchor in &leaf_li {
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
    let root_li = self.zset_bct_root_li(view, meta.version).await?;
    if root_li.is_empty() {
      return self
        .zset_bct_seek_group(view, meta, 0, u64::MAX, rank)
        .await;
    }
    let mut acc = 0_u64;
    let mut target = None;
    for (idx, root) in root_li.iter().enumerate() {
      let next = acc.saturating_add(root.count.get());
      if next > rank {
        target = Some((idx, rank.saturating_sub(acc)));
        break;
      }
      acc = next;
    }
    let Some((idx, skip)) = target else {
      return Ok(None);
    };
    let begin = root_li.get(idx).map_or(0, |root| root.start.get());
    let end = root_li
      .get(idx + 1)
      .map_or(u64::MAX, |root| root.start.get());
    self.zset_bct_seek_group(view, meta, begin, end, skip).await
  }

  /// Resolves one rank inside the leaf anchors of one root group.
  async fn zset_bct_seek_group(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    begin: u64,
    end: u64,
    rank: u64,
  ) -> Result<Option<ZItem>> {
    let row_li = self
      .zset_bct_leaf_li_range(view, meta.version, begin, end)
      .await?;
    let leaf_li = fold_anchor_li(&row_li);
    let mut rest = rank;
    let mut target = None;
    for (idx, leaf) in leaf_li.iter().enumerate() {
      let next = leaf.count.get();
      if next > rest {
        target = Some((idx, rest));
        break;
      }
      rest -= next;
    }
    let Some((idx, skip)) = target else {
      return Ok(None);
    };
    let anchor = leaf_li.get(idx).copied().ok_or(Error::CorruptZSet)?;
    let next_start = leaf_li.get(idx + 1).map_or(end, |next| next.start.get());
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

  /// Splits one oversized bucket at its local median.
  ///
  /// Returns the left count, the new bucket start, the right count and the
  /// per-shard decompositions of both halves. A bucket whose elements all share
  /// one score cannot be split on a score boundary and is left untouched.
  pub(crate) async fn zset_bct_split(
    &self,
    view: &View<'_, B>,
    version: u64,
    anchor: ZBctAnchor,
    next_start: u64,
  ) -> Result<
    Option<(
      u64,
      u64,
      u64,
      (
        [u64; ZSET_BCT_SHARD_CNT as usize],
        [u64; ZSET_BCT_SHARD_CNT as usize],
      ),
    )>,
  > {
    let sortable_li = self
      .zset_bct_bucket_sortable_li(view, version, anchor.start.get(), next_start)
      .await?;
    let total = sortable_li.len();
    if total < 2 {
      return Ok(None);
    }
    let mid = total / 2;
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
    let boundary = *sortable_li.get(left).ok_or(Error::CorruptZSet)?;
    let mut left_cnt = [0_u64; ZSET_BCT_SHARD_CNT as usize];
    let mut right_cnt = [0_u64; ZSET_BCT_SHARD_CNT as usize];
    for (idx, sortable) in sortable_li.iter().enumerate() {
      let slot = zset_bct_shard_of(*sortable) as usize;
      if idx < left {
        left_cnt[slot] = left_cnt[slot].saturating_add(1);
      } else {
        right_cnt[slot] = right_cnt[slot].saturating_add(1);
      }
    }
    Ok(Some((
      u64::try_from(left).map_err(|_| Error::TooLarge)?,
      boundary,
      u64::try_from(sortable_li.len() - left).map_err(|_| Error::TooLarge)?,
      (left_cnt, right_cnt),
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

  /// Writes one leaf shard delta row, dropping it when the count reaches zero.
  pub(crate) fn zset_bct_put_shard(
    &self,
    version: u64,
    start: u64,
    shard: u8,
    count: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    let key = zset_bct_shard_key(self.tenant_id, self.phys_db.get(), version, start, shard);
    if count == 0 {
      mutation_li.push(MutationEntry::delete(&key));
      return;
    }
    let value = ZBctAnchor::new(start, count);
    mutation_li.push(MutationEntry::put(&key, value.as_bytes()));
  }
}

/// Whether a reloaded metadata row still names the container the primary write
/// committed into.
///
/// `load_meta_view` already turns an expired slot into `None`, so this check
/// covers the remaining fence dimensions: a retyped key or a new version under
/// the same name must never receive the old container's tree maintenance.
fn zset_bct_fence_matches(meta: &ValkeyMeta, expected_version: u64) -> bool {
  meta.kind == ValkeyType::ZSet && meta.version == expected_version && meta.bct_enabled()
}

/// Folds raw per-row anchors into one anchor per bucket start.
pub(crate) fn fold_anchor_li(row_li: &[ZBctAnchor]) -> Vec<ZBctAnchor> {
  let mut out: Vec<ZBctAnchor> = Vec::new();
  for row in row_li {
    match out.last_mut() {
      Some(last) if last.start.get() == row.start.get() => {
        let next = last.count.get().saturating_add(row.count.get());
        *last = ZBctAnchor::new(row.start.get(), next);
      }
      _ => out.push(*row),
    }
  }
  out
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
