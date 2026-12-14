//! Root anchor level over the dynamic leaf buckets of large sorted sets.
//!
//! A sorted set beyond [`crate::ZSET_BCT_MIN_CARD`] materialises one leaf anchor
//! per score bucket. A second level groups [`ZSET_BCT_ROOT_FANOUT`] consecutive
//! leaves, so a rank query reads the bounded root level, one root group of
//! leaves and one score bucket instead of every leaf anchor. The root records
//! use the same `(start, count)` layout as the leaves, which keeps one decoder
//! for both levels and lets a rebuild diff two sorted lists.

use core::cmp::Ordering;

use anydb_kv::{KvClient, MutationEntry};
use zerocopy::IntoBytes;

use crate::{
  Error, Result, ValkeyStore,
  store::View,
  zset::{
    ZBctAnchor, ZItem, ZSET_BCT_LEVEL_LEAF, ZSET_BCT_LEVEL_ROOT, ZSET_BCT_ROOT_FANOUT,
    ZSET_SWEEP_PAGE, zset_bct_decode, zset_bct_key, zset_bct_level_end, zset_bct_prefix,
    zset_bct_row_prefix, zset_index_decode, zset_sortable_decode,
  },
};

/// Anchor rows read by one page of a level scan.
const BCT_ROOT_PAGE: u32 = 256;

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Reads every anchor of one level in ascending start order.
  pub(crate) async fn zset_bct_level_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    level: u8,
  ) -> Result<Vec<ZBctAnchor>> {
    let prefix = zset_bct_row_prefix(self.tenant_id, self.phys_db.get(), version);
    let begin = zset_bct_prefix(self.tenant_id, self.phys_db.get(), version, level, 0);
    let end = zset_bct_level_end(self.tenant_id, self.phys_db.get(), version, level);
    self.zset_bct_level_range(view, &prefix, begin, end).await
  }

  /// Reads the root level of one sorted set.
  pub(crate) async fn zset_bct_root_li(
    &self,
    view: &View<'_, B>,
    version: u64,
  ) -> Result<Vec<ZBctAnchor>> {
    self
      .zset_bct_level_li(view, version, ZSET_BCT_LEVEL_ROOT)
      .await
  }

  /// Reads the leaf anchors whose start lies in `[begin, end)`.
  ///
  /// `end == u64::MAX` names the exclusive end of the leaf level, so a rank
  /// query of the last root group scans no further row.
  pub(crate) async fn zset_bct_leaf_li_range(
    &self,
    view: &View<'_, B>,
    version: u64,
    begin: u64,
    end: u64,
  ) -> Result<Vec<ZBctAnchor>> {
    let prefix = zset_bct_row_prefix(self.tenant_id, self.phys_db.get(), version);
    let start = zset_bct_prefix(
      self.tenant_id,
      self.phys_db.get(),
      version,
      ZSET_BCT_LEVEL_LEAF,
      begin,
    );
    let end = if end == u64::MAX {
      zset_bct_level_end(
        self.tenant_id,
        self.phys_db.get(),
        version,
        ZSET_BCT_LEVEL_LEAF,
      )
    } else {
      zset_bct_prefix(
        self.tenant_id,
        self.phys_db.get(),
        version,
        ZSET_BCT_LEVEL_LEAF,
        end,
      )
    };
    self.zset_bct_level_range(view, &prefix, start, end).await
  }

  /// Scans one half-open slice of one anchor level into memory.
  async fn zset_bct_level_range(
    &self,
    view: &View<'_, B>,
    prefix: &[u8],
    start: Vec<u8>,
    end: Vec<u8>,
  ) -> Result<Vec<ZBctAnchor>> {
    let mut cursor = start;
    let mut out = Vec::new();
    while cursor < end {
      let pair_li = self.view_scan(view, &cursor, &end, BCT_ROOT_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, raw) in pair_li {
        let (_, anchor_start) = zset_bct_decode(prefix, &row_key)?;
        let anchor = ZBctAnchor::decode(&raw)?;
        out.push(ZBctAnchor::new(anchor_start, anchor.count.get()));
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < BCT_ROOT_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Rewrites one anchor level from the difference of two sorted lists.
  ///
  /// Only rows whose start disappeared or whose count changed are mutated, so a
  /// rebuild of a billion-element tree after a bounded rebalance touches the
  /// root groups that actually moved.
  pub(crate) fn zset_bct_write_level(
    &self,
    version: u64,
    level: u8,
    old_li: &[ZBctAnchor],
    next_li: &[ZBctAnchor],
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    let mut old_idx = 0_usize;
    let mut next_idx = 0_usize;
    while old_idx < old_li.len() || next_idx < next_li.len() {
      let old = old_li.get(old_idx);
      let next = next_li.get(next_idx);
      match (old, next) {
        (Some(old_anchor), Some(next_anchor)) => {
          match old_anchor.start.get().cmp(&next_anchor.start.get()) {
            Ordering::Less => {
              self.zset_bct_delete_level(version, level, old_anchor.start.get(), mutation_li);
              old_idx += 1;
            }
            Ordering::Greater => {
              self.zset_bct_put_level(version, level, next_anchor, mutation_li);
              next_idx += 1;
            }
            Ordering::Equal => {
              if old_anchor.count != next_anchor.count {
                self.zset_bct_put_level(version, level, next_anchor, mutation_li);
              }
              old_idx += 1;
              next_idx += 1;
            }
          }
        }
        (Some(old_anchor), None) => {
          self.zset_bct_delete_level(version, level, old_anchor.start.get(), mutation_li);
          old_idx += 1;
        }
        (None, Some(next_anchor)) => {
          self.zset_bct_put_level(version, level, next_anchor, mutation_li);
          next_idx += 1;
        }
        (None, None) => break,
      }
    }
  }

  /// Rewrites one anchor count of one level.
  pub(crate) fn zset_bct_put_level(
    &self,
    version: u64,
    level: u8,
    anchor: &ZBctAnchor,
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    if anchor.count.get() == 0 {
      self.zset_bct_delete_level(version, level, anchor.start.get(), mutation_li);
      return;
    }
    let key = zset_bct_key(
      self.tenant_id,
      self.phys_db.get(),
      version,
      level,
      anchor.start.get(),
    );
    mutation_li.push(MutationEntry::put(&key, anchor.as_bytes()));
  }

  /// Removes one anchor row of one level.
  pub(crate) fn zset_bct_delete_level(
    &self,
    version: u64,
    level: u8,
    start: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    let key = zset_bct_key(self.tenant_id, self.phys_db.get(), version, level, start);
    mutation_li.push(MutationEntry::delete(&key));
  }
}

/// Groups consecutive leaves into root anchors.
#[must_use]
pub(crate) fn zset_bct_root_li_of(leaf_li: &[ZBctAnchor]) -> Vec<ZBctAnchor> {
  let fanout = usize::try_from(ZSET_BCT_ROOT_FANOUT).unwrap_or(usize::MAX);
  let mut out = Vec::with_capacity(leaf_li.len().div_ceil(fanout.max(1)));
  let mut idx = 0_usize;
  while idx < leaf_li.len() {
    let start = leaf_li[idx].start.get();
    let mut count = 0_u64;
    let mut used = 0_usize;
    while idx < leaf_li.len() && used < fanout {
      count = count.saturating_add(leaf_li[idx].count.get());
      idx += 1;
      used += 1;
    }
    out.push(ZBctAnchor::new(start, count));
  }
  out
}

/// Index of the root group whose start is the greatest one not above `sortable`.
///
/// An empty root level maps to group zero; the caller falls back to a full leaf
/// scan because a tree without roots was never materialised by this version.
#[must_use]
pub(crate) fn zset_bct_root_index(root_li: &[ZBctAnchor], sortable: u64) -> usize {
  let mut idx = 0_usize;
  for (pos, anchor) in root_li.iter().enumerate() {
    if anchor.start.get() > sortable {
      break;
    }
    idx = pos;
  }
  idx
}

impl<B: KvClient + 'static> ValkeyStore<B> {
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
  pub(crate) async fn zset_seek_index(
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
}
