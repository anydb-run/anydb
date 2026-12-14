//! Materialization of the anchor tree for one large sorted set.
//!
//! The build scans every index row once, groups the rows into sharded leaf
//! buckets and writes the root level in one dedicated transaction, so ordinary
//! writes never pay for a tree they never rank against.

use anydb_kv::{KvClient, MutationEntry};
use zerocopy::byteorder::big_endian::U64;

use crate::{
  Result, ValkeyMeta, ValkeyStore, ValkeyType,
  store::View,
  zset::{
    ZBctAnchor, ZSET_BCT_LEAF_MAX, ZSET_BCT_LEVEL_LEAF, ZSET_BCT_LEVEL_ROOT, ZSET_BCT_MIN_CARD,
    ZSET_BCT_SHARD_CNT, ZSET_SWEEP_PAGE, ZSetHeader, zset_bct_shard_of, zset_index_decode,
    zset_is_inline,
  },
  zset_bct_root::zset_bct_root_li_of,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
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
    self.zset_bct_maintain(key, meta.version).await;
    Ok(())
  }

  /// Scans every index row once and writes the sharded leaf anchor level.
  pub(super) async fn zset_bct_build(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<ValkeyMeta> {
    // Stale rows are removed before the fresh rows are staged, so a reused row
    // key is never resurrected by an earlier-format leftover.
    for row_key in self
      .zset_bct_row_key_li(view, meta.version, ZSET_BCT_LEVEL_LEAF)
      .await?
    {
      mutation_li.push(MutationEntry::delete(&row_key));
    }
    let old_root_li = self.zset_bct_root_li(view, meta.version).await?;
    let (start, end) = self.zset_index_range(meta.version);
    let mut anchor_li: Vec<ZBctAnchor> = Vec::new();
    let mut shard_cnt = [0_u64; ZSET_BCT_SHARD_CNT as usize];
    let mut row_cnt = 0_u64;
    let mut bucket_start = 0_u64;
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
          row_cnt += self.zset_bct_flush_bucket(
            meta.version,
            bucket_start,
            &shard_cnt,
            &mut anchor_li,
            mutation_li,
          );
          shard_cnt = [0_u64; ZSET_BCT_SHARD_CNT as usize];
          leaf_cnt = 0;
        }
        if leaf_cnt == 0 {
          bucket_start = sortable;
        }
        let slot = zset_bct_shard_of(sortable) as usize;
        shard_cnt[slot] = shard_cnt[slot].saturating_add(1);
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
      row_cnt += self.zset_bct_flush_bucket(
        meta.version,
        bucket_start,
        &shard_cnt,
        &mut anchor_li,
        mutation_li,
      );
    }
    let root_li = zset_bct_root_li_of(&anchor_li);
    self.zset_bct_write_level(
      meta.version,
      ZSET_BCT_LEVEL_ROOT,
      &old_root_li,
      &root_li,
      mutation_li,
    );
    let mut next = meta.clone();
    next.set_bct_enabled(true);
    let header = ZSetHeader {
      leaf_cnt: U64::new(row_cnt),
    };
    header.encode(&mut next);
    self.push_meta(key, &next, mutation_li)?;
    Ok(next)
  }

  /// Writes the shard rows of one finished bucket and returns the row count.
  fn zset_bct_flush_bucket(
    &self,
    version: u64,
    start: u64,
    shard_cnt: &[u64; ZSET_BCT_SHARD_CNT as usize],
    anchor_li: &mut Vec<ZBctAnchor>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> u64 {
    let mut total = 0_u64;
    let mut rows = 0_u64;
    for (shard, count) in shard_cnt.iter().enumerate() {
      total = total.saturating_add(*count);
      if *count == 0 {
        continue;
      }
      self.zset_bct_put_shard(version, start, shard as u8, *count, mutation_li);
      rows += 1;
    }
    anchor_li.push(ZBctAnchor::new(start, total));
    rows
  }
}
