//! Local split and merge maintenance over the sharded leaf buckets.
//!
//! The maintenance pass never holds the whole leaf level: one paged sweep
//! folds raw shard rows into bucket anchors and keeps only the out-of-range
//! starts, and every fix then reads its own bucket rows, its neighbours and
//! the affected root groups before rewriting them in place.

use anydb_kv::{KvClient, MutationEntry};
use ihash::HashMap;

use super::{BCT_REBALANCE_BUDGET, fold_anchor_li};
use crate::{
  Error, Result, ValkeyStore,
  store::View,
  zset::{
    ZBctAnchor, ZSET_BCT_LEAF_MAX, ZSET_BCT_LEAF_MIN, ZSET_BCT_LEVEL_LEAF, ZSET_BCT_LEVEL_ROOT,
    ZSET_BCT_SHARD_CNT, zset_bct_level_end, zset_bct_prefix, zset_bct_row_prefix,
    zset_bct_shard_decode, zset_bct_shard_key,
  },
  zset_bct_root::zset_bct_root_index,
};

/// Raw leaf shard rows read by one page of a maintenance sweep.
const BCT_SWEEP_PAGE: u32 = 512;
/// Raw leaf shard rows read when one bucket is probed.
const BCT_BUCKET_PAGE: u32 = 64;
/// One bucket owns at most one row per shard, so a bounded probe never spills
/// into the neighbouring bucket.
const BCT_BUCKET_ROW_MAX: usize = ZSET_BCT_SHARD_CNT as usize + 1;

/// One leaf shard row as stored.
#[derive(Debug, Clone, Copy)]
pub(super) struct ZBctShardRow {
  /// First sortable score covered by the owning bucket.
  start: u64,
  /// Shard index inside the owning bucket.
  shard: u8,
  /// Element count contributed by this shard.
  count: u64,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Paged sweep of the leaf level collecting out-of-range bucket starts.
  ///
  /// Returns the offending starts in ascending order and the total raw row
  /// count of the level. Only one page of shard rows is held at a time; the
  /// trailing rows of a full page may still belong to an unfinished bucket and
  /// are carried into the next page.
  pub(super) async fn zset_bct_sweep(
    &self,
    view: &View<'_, B>,
    version: u64,
  ) -> Result<(Vec<u64>, u64)> {
    let prefix = zset_bct_row_prefix(self.tenant_id, self.phys_db.get(), version);
    let begin = zset_bct_prefix(
      self.tenant_id,
      self.phys_db.get(),
      version,
      ZSET_BCT_LEVEL_LEAF,
      0,
    );
    let end = zset_bct_level_end(
      self.tenant_id,
      self.phys_db.get(),
      version,
      ZSET_BCT_LEVEL_LEAF,
    );
    let mut cursor = begin;
    let mut offender_li = Vec::new();
    let mut carry: Vec<ZBctShardRow> = Vec::new();
    let mut row_cnt = 0_u64;
    let mut done = false;
    while !done {
      let pair_li = self.view_scan(view, &cursor, &end, BCT_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, raw) in pair_li {
        let (start, shard) = zset_bct_shard_decode(&prefix, &row_key)?;
        let anchor = ZBctAnchor::decode(&raw)?;
        carry.push(ZBctShardRow {
          start,
          shard,
          count: anchor.count.get(),
        });
        row_cnt += 1;
        cursor = row_key;
        cursor.push(0);
      }
      done = page_len < BCT_SWEEP_PAGE as usize;
      // Rows of one bucket are contiguous, so only the trailing rows of a full
      // page can still grow; everything before them is final.
      let keep_from = if done {
        0
      } else {
        let last_start = carry.last().map_or(0, |row| row.start);
        carry.partition_point(|row| row.start == last_start)
      };
      let rest = carry.split_off(keep_from.min(carry.len()));
      for anchor in fold_shard_row_li(&carry) {
        if !(ZSET_BCT_LEAF_MIN..=ZSET_BCT_LEAF_MAX).contains(&anchor.count.get()) {
          push_unique_start(&mut offender_li, anchor.start.get());
        }
      }
      carry = rest;
      if offender_li.len() >= BCT_REBALANCE_BUDGET * 2 {
        done = true;
      }
    }
    for anchor in fold_shard_row_li(&carry) {
      if !(ZSET_BCT_LEAF_MIN..=ZSET_BCT_LEAF_MAX).contains(&anchor.count.get()) {
        push_unique_start(&mut offender_li, anchor.start.get());
      }
    }
    Ok((offender_li, row_cnt))
  }

  /// Reads the raw keys of every anchor row of one level.
  pub(super) async fn zset_bct_row_key_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    level: u8,
  ) -> Result<Vec<Vec<u8>>> {
    let begin = zset_bct_prefix(self.tenant_id, self.phys_db.get(), version, level, 0);
    let end = zset_bct_level_end(self.tenant_id, self.phys_db.get(), version, level);
    let mut cursor = begin;
    let mut out = Vec::new();
    while cursor < end {
      let pair_li = self.view_scan(view, &cursor, &end, BCT_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        out.push(row_key.clone());
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < BCT_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Reads the shard rows of one bucket in shard order.
  ///
  /// A bucket owns at most one row per shard, so the bounded probe never spills
  /// into the neighbouring bucket even when a legacy plain row precedes them.
  pub(crate) async fn zset_bct_bucket_shard_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    start: u64,
  ) -> Result<Vec<(u8, u64)>> {
    let rows = self
      .zset_bct_shard_range(
        view,
        version,
        start,
        start.saturating_add(1),
        BCT_BUCKET_PAGE,
      )
      .await?;
    Ok(
      rows
        .into_iter()
        .filter(|(_, row)| row.start == start)
        .take(BCT_BUCKET_ROW_MAX)
        .map(|(_, row)| (row.shard, row.count))
        .collect(),
    )
  }

  /// Scans the leaf shard rows whose bucket start lies in `[begin, end)`.
  ///
  /// `end == u64::MAX` names the exclusive end of the leaf level.
  async fn zset_bct_shard_range(
    &self,
    view: &View<'_, B>,
    version: u64,
    begin: u64,
    end: u64,
    page: u32,
  ) -> Result<Vec<(Vec<u8>, ZBctShardRow)>> {
    let prefix = zset_bct_row_prefix(self.tenant_id, self.phys_db.get(), version);
    let start_key = zset_bct_shard_key(self.tenant_id, self.phys_db.get(), version, begin, 0);
    let end_key = if end == u64::MAX {
      zset_bct_level_end(
        self.tenant_id,
        self.phys_db.get(),
        version,
        ZSET_BCT_LEVEL_LEAF,
      )
    } else {
      zset_bct_shard_key(self.tenant_id, self.phys_db.get(), version, end, 0)
    };
    let mut cursor = start_key;
    let mut out = Vec::new();
    while cursor < end_key {
      let pair_li = self.view_scan(view, &cursor, &end_key, page).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, raw) in pair_li {
        let (start, shard) = zset_bct_shard_decode(&prefix, &row_key)?;
        let anchor = ZBctAnchor::decode(&raw)?;
        out.push((
          row_key.clone(),
          ZBctShardRow {
            start,
            shard,
            count: anchor.count.get(),
          },
        ));
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < page as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Reads the aggregated leaf anchors of one root group.
  pub(super) async fn zset_bct_group_anchor_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    begin: u64,
    end: u64,
  ) -> Result<Vec<ZBctAnchor>> {
    let row_li = self
      .zset_bct_leaf_li_range(view, version, begin, end)
      .await?;
    Ok(fold_anchor_li(&row_li))
  }
}

/// Local split and merge worker over the cached leaf groups of one pass.
pub(super) struct ZBctFixer<'a, B: KvClient + 'static> {
  store: &'a ValkeyStore<B>,
  version: u64,
  root_li: &'a [ZBctAnchor],
  /// Aggregated leaf anchors per touched root group.
  group_li: HashMap<usize, Vec<ZBctAnchor>>,
  mutation_li: &'a mut Vec<MutationEntry>,
  /// Staged per-shard decompositions of buckets this pass already rewrote, so
  /// a later fix inside the same transaction never reads its own stale
  /// snapshot rows and overwrites the first write.
  staged: HashMap<u64, [u64; ZSET_BCT_SHARD_CNT as usize]>,
  /// Whether any root row needs a rewrite.
  root_changed: bool,
  /// Leaf shard row count delta of this pass.
  row_delta: i64,
}

impl<'a, B: KvClient + 'static> ZBctFixer<'a, B> {
  /// Builds one worker over the preloaded root level.
  pub(super) fn new(
    store: &'a ValkeyStore<B>,
    version: u64,
    root_li: &'a [ZBctAnchor],
    mutation_li: &'a mut Vec<MutationEntry>,
  ) -> Self {
    Self {
      store,
      version,
      root_li,
      group_li: HashMap::default(),
      mutation_li,
      staged: HashMap::default(),
      root_changed: false,
      row_delta: 0,
    }
  }

  /// Fixes one out-of-range bucket by splitting or merging it.
  pub(super) async fn fix_bucket(
    &mut self,
    view: &View<'_, B>,
    start: u64,
    budget: &mut usize,
  ) -> Result<()> {
    let group = zset_bct_root_index(self.root_li, start);
    let leaves = self.group_anchor_li(view, group).await?;
    let Some(idx) = leaves.iter().position(|anchor| anchor.start.get() == start) else {
      return Ok(());
    };
    let count = leaves
      .get(idx)
      .map(|anchor| anchor.count.get())
      .ok_or(Error::CorruptZSet)?;
    if count > ZSET_BCT_LEAF_MAX {
      return self.split_bucket(view, group, idx, budget).await;
    }
    if count < ZSET_BCT_LEAF_MIN {
      return self.merge_bucket(view, group, idx, budget).await;
    }
    Ok(())
  }

  /// Per-shard decomposition of one bucket, preferring the staged overlay.
  async fn bucket_cnt(
    &mut self,
    view: &View<'_, B>,
    start: u64,
  ) -> Result<[u64; ZSET_BCT_SHARD_CNT as usize]> {
    if let Some(cnt) = self.staged.get(&start) {
      return Ok(*cnt);
    }
    let rows = self
      .store
      .zset_bct_bucket_shard_li(view, self.version, start)
      .await?;
    let mut cnt = [0_u64; ZSET_BCT_SHARD_CNT as usize];
    for (shard, count) in rows {
      let slot = usize::from(shard);
      cnt[slot] = cnt[slot].saturating_add(count);
    }
    Ok(cnt)
  }

  /// Remembers the staged decomposition of one rewritten bucket.
  fn stage_bucket(&mut self, start: u64, cnt: [u64; ZSET_BCT_SHARD_CNT as usize]) {
    self.staged.insert(start, cnt);
  }

  /// Forgets the staged decomposition of one removed bucket.
  fn drop_bucket(&mut self, start: u64) {
    self.staged.remove(&start);
  }

  /// Raw row keys of one bucket as the snapshot holds them.
  ///
  /// Rows written by an earlier fix of the same pass are invisible here; a
  /// delete of such a key is a no-op because the merged rewrite below always
  /// re-puts every nonzero shard of the surviving bucket.
  async fn bucket_key_li(&self, view: &View<'_, B>, start: u64) -> Result<Vec<Vec<u8>>> {
    let rows = self
      .store
      .zset_bct_shard_range(
        view,
        self.version,
        start,
        start.saturating_add(1),
        BCT_BUCKET_PAGE,
      )
      .await?;
    Ok(
      rows
        .into_iter()
        .filter(|(_, row)| row.start == start)
        .take(BCT_BUCKET_ROW_MAX)
        .map(|(key, _)| key)
        .collect(),
    )
  }

  /// Aggregated leaf anchors of one root group, loaded once per pass.
  async fn group_anchor_li(&mut self, view: &View<'_, B>, group: usize) -> Result<Vec<ZBctAnchor>> {
    if let Some(leaves) = self.group_li.get(&group) {
      return Ok(leaves.clone());
    }
    let begin = self.root_li.get(group).map_or(0, |root| root.start.get());
    let end = self
      .root_li
      .get(group + 1)
      .map_or(u64::MAX, |root| root.start.get());
    let leaves = self
      .store
      .zset_bct_group_anchor_li(view, self.version, begin, end)
      .await?;
    self.group_li.insert(group, leaves.clone());
    Ok(leaves)
  }

  /// Replaces the cached leaf list of one group.
  fn set_group_li(&mut self, group: usize, leaves: Vec<ZBctAnchor>) {
    self.group_li.insert(group, leaves);
  }

  /// Splits one oversized bucket at its local median, repeatedly if needed.
  async fn split_bucket(
    &mut self,
    view: &View<'_, B>,
    group: usize,
    idx: usize,
    budget: &mut usize,
  ) -> Result<()> {
    let mut leaves = self.group_anchor_li(view, group).await?;
    while *budget > 0 {
      let Some(anchor) = leaves.get(idx).copied() else {
        break;
      };
      if anchor.count.get() <= ZSET_BCT_LEAF_MAX {
        break;
      }
      let next_start = leaves
        .get(idx + 1)
        .map_or(u64::MAX, |next| next.start.get());
      let Some((left, boundary, right, (left_cnt, right_cnt))) = self
        .store
        .zset_bct_split(view, self.version, anchor, next_start)
        .await?
      else {
        // An equal-score run cannot split on a score boundary; leave it alone
        // so the pass does not burn its budget on the same bucket.
        break;
      };
      *budget -= 1;
      let start = anchor.start.get();
      // The decomposition the bucket owns right now: a start this pass already
      // rewrote is staged, so its rows are charged once even though the raw
      // snapshot rows of an earlier split are deleted again below.
      let prev_cnt = self.bucket_cnt(view, start).await?;
      let old_rows = self
        .store
        .zset_bct_bucket_shard_li(view, self.version, start)
        .await?;
      for (shard, _) in &old_rows {
        let key = zset_bct_shard_key(
          self.store.tenant_id,
          self.store.phys_db.get(),
          self.version,
          start,
          *shard,
        );
        self.mutation_li.push(MutationEntry::delete(&key));
      }
      let mut written = 0_u64;
      for (shard, count) in left_cnt.iter().enumerate() {
        if *count == 0 {
          continue;
        }
        self
          .store
          .zset_bct_put_shard(self.version, start, shard as u8, *count, self.mutation_li);
        written += 1;
      }
      for (shard, count) in right_cnt.iter().enumerate() {
        if *count == 0 {
          continue;
        }
        self.store.zset_bct_put_shard(
          self.version,
          boundary,
          shard as u8,
          *count,
          self.mutation_li,
        );
        written += 1;
      }
      // Stage both halves so a later merge of the same pass reads the split
      // products instead of all-zero snapshot rows and never overwrites the
      // rows just written above.
      self.stage_bucket(start, left_cnt);
      self.stage_bucket(boundary, right_cnt);
      self.row_delta += i64::try_from(written).unwrap_or(i64::MAX)
        - i64::try_from(prev_cnt.iter().filter(|cnt| **cnt > 0).count()).unwrap_or(i64::MAX);
      leaves[idx] = ZBctAnchor::new(start, left);
      leaves.insert(idx + 1, ZBctAnchor::new(boundary, right));
    }
    self.set_group_li(group, leaves);
    Ok(())
  }

  /// Merges one undersized bucket into a fitting neighbour.
  async fn merge_bucket(
    &mut self,
    view: &View<'_, B>,
    group: usize,
    idx: usize,
    budget: &mut usize,
  ) -> Result<()> {
    let leaves = self.group_anchor_li(view, group).await?;
    let anchor = leaves.get(idx).copied().ok_or(Error::CorruptZSet)?;
    // Prefer merging into the left neighbour, which removes the current anchor
    // and keeps the smaller tail bucket from surviving.
    if idx > 0 || group > 0 {
      let (left_group, left_idx) = if idx > 0 {
        (group, idx - 1)
      } else {
        let prev_len = self.group_anchor_li(view, group - 1).await?.len();
        (group - 1, prev_len.saturating_sub(1))
      };
      let left_leaves = self.group_anchor_li(view, left_group).await?;
      if let Some(left) = left_leaves.get(left_idx).copied()
        && left.count.get().saturating_add(anchor.count.get()) <= ZSET_BCT_LEAF_MAX
      {
        *budget -= 1;
        self
          .merge_two(view, left_group, left_idx, group, idx)
          .await?;
        return Ok(());
      }
    }
    let (right_group, right_idx) = if idx + 1 < leaves.len() {
      (group, idx + 1)
    } else if group + 1 < self.root_li.len() {
      (group + 1, 0)
    } else {
      return Ok(());
    };
    let right_leaves = self.group_anchor_li(view, right_group).await?;
    if let Some(right) = right_leaves.get(right_idx).copied()
      && anchor.count.get().saturating_add(right.count.get()) <= ZSET_BCT_LEAF_MAX
    {
      *budget -= 1;
      self
        .merge_two(view, group, idx, right_group, right_idx)
        .await?;
    }
    Ok(())
  }

  /// Folds the shard rows of two adjacent buckets into the left one.
  ///
  /// The left bucket keeps its start and absorbs the rows of the right one;
  /// the cached leaf lists are refreshed and the root rows are finalized by
  /// [`ZBctFixer::finish`].
  async fn merge_two(
    &mut self,
    view: &View<'_, B>,
    left_group: usize,
    left_idx: usize,
    right_group: usize,
    right_idx: usize,
  ) -> Result<()> {
    let left_leaves = self.group_anchor_li(view, left_group).await?;
    let right_leaves = self.group_anchor_li(view, right_group).await?;
    let left = left_leaves
      .get(left_idx)
      .copied()
      .ok_or(Error::CorruptZSet)?;
    let right = right_leaves
      .get(right_idx)
      .copied()
      .ok_or(Error::CorruptZSet)?;
    let left_cnt = self.bucket_cnt(view, left.start.get()).await?;
    let right_cnt = self.bucket_cnt(view, right.start.get()).await?;
    let mut shard_cnt = left_cnt;
    for (slot, count) in right_cnt.iter().enumerate() {
      shard_cnt[slot] = shard_cnt[slot].saturating_add(*count);
    }
    let mut drop_key_li = self.bucket_key_li(view, left.start.get()).await?;
    drop_key_li.extend(self.bucket_key_li(view, right.start.get()).await?);
    for key in &drop_key_li {
      self.mutation_li.push(MutationEntry::delete(key));
    }
    let mut written = 0_u64;
    for (shard, count) in shard_cnt.iter().enumerate() {
      if *count == 0 {
        continue;
      }
      self.store.zset_bct_put_shard(
        self.version,
        left.start.get(),
        shard as u8,
        *count,
        self.mutation_li,
      );
      written += 1;
    }
    self.row_delta += i64::try_from(written).unwrap_or(i64::MAX)
      - i64::try_from(drop_key_li.len()).unwrap_or(i64::MAX);
    self.stage_bucket(left.start.get(), shard_cnt);
    self.drop_bucket(right.start.get());
    let merged = ZBctAnchor::new(
      left.start.get(),
      left.count.get().saturating_add(right.count.get()),
    );
    if left_group == right_group {
      let mut leaves = left_leaves;
      leaves[left_idx] = merged;
      leaves.remove(right_idx);
      self.set_group_li(left_group, leaves);
      self.root_changed = true;
      return Ok(());
    }
    let mut left_next = left_leaves;
    if let Some(slot) = left_next.get_mut(left_idx) {
      *slot = merged;
    }
    self.set_group_li(left_group, left_next);
    let mut right_next = right_leaves;
    right_next.remove(right_idx);
    self.set_group_li(right_group, right_next);
    self.root_changed = true;
    Ok(())
  }

  /// Rewrites the root rows of every touched group from its cached leaves.
  pub(super) fn finish(&mut self) -> (bool, i64) {
    for (group, leaves) in &self.group_li {
      let next = leaves.first().map(|first| {
        let total = leaves
          .iter()
          .fold(0_u64, |acc, anchor| acc.saturating_add(anchor.count.get()));
        ZBctAnchor::new(first.start.get(), total)
      });
      match (self.root_li.get(*group), next) {
        (Some(old_anchor), Some(next_anchor)) => {
          if old_anchor.start != next_anchor.start || old_anchor.count != next_anchor.count {
            // A moved group start would leave the old root row behind, so
            // remove it before the replacement is put and the root level never
            // keeps a stale overlapping row.
            if old_anchor.start != next_anchor.start {
              self.store.zset_bct_delete_level(
                self.version,
                ZSET_BCT_LEVEL_ROOT,
                old_anchor.start.get(),
                self.mutation_li,
              );
            }
            self.store.zset_bct_put_level(
              self.version,
              ZSET_BCT_LEVEL_ROOT,
              &next_anchor,
              self.mutation_li,
            );
            self.root_changed = true;
          }
        }
        (Some(old_anchor), None) => {
          self.store.zset_bct_delete_level(
            self.version,
            ZSET_BCT_LEVEL_ROOT,
            old_anchor.start.get(),
            self.mutation_li,
          );
          self.root_changed = true;
        }
        (None, Some(next_anchor)) => {
          self.store.zset_bct_put_level(
            self.version,
            ZSET_BCT_LEVEL_ROOT,
            &next_anchor,
            self.mutation_li,
          );
          self.root_changed = true;
        }
        (None, None) => {}
      }
    }
    (self.root_changed, self.row_delta)
  }
}

/// Folds raw shard rows into one anchor per bucket start.
fn fold_shard_row_li(row_li: &[ZBctShardRow]) -> Vec<ZBctAnchor> {
  let mut out: Vec<ZBctAnchor> = Vec::new();
  for row in row_li {
    match out.last_mut() {
      Some(last) if last.start.get() == row.start => {
        let next = last.count.get().saturating_add(row.count);
        *last = ZBctAnchor::new(row.start, next);
      }
      _ => out.push(ZBctAnchor::new(row.start, row.count)),
    }
  }
  out
}

/// Appends `start` unless the list already ends the same way.
fn push_unique_start(offender_li: &mut Vec<u64>, start: u64) {
  if offender_li.last() != Some(&start) {
    offender_li.push(start);
  }
}
