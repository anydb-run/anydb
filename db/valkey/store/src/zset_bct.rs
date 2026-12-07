//! Adaptive sharded lazy bucket count tree of large sorted sets.
//!
//! The tree is absent until the first rank query of a set that exceeds
//! [`ZSET_BCT_MIN_CARD`], so timestamp and delayed-queue workloads that only
//! call `ZADD`, `ZREM`, `ZRANGEBYSCORE` or `ZPOPMIN` never pay a tree write.
//! Once materialized, a coarse level indexes the high 16 bits of the sortable
//! score and a fine level indexes the next 16 bits. Every bucket count is
//! spread over [`ZSET_BCT_SHARD_CNT`] member-hashed shards and folded lazily
//! when a rank is read, which keeps a hot bucket from serializing on one row.

use anydb_kv::{KvClient, MutOp, MutationEntry};
use ihash::HashMap;

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore,
  store::View,
  zset::{
    ZItem, ZSET_BCT_LEVEL_ONE, ZSET_BCT_LEVEL_TWO, ZSET_BCT_MIN_CARD, ZSET_BCT_SHARD_USIZE,
    ZSET_SWEEP_PAGE, zset_bct_decode, zset_bct_key, zset_bct_prefix, zset_bct_row_prefix,
    zset_bucket_base, zset_bucket_one, zset_bucket_shard, zset_bucket_two, zset_count_decode,
    zset_count_shift, zset_index_decode, zset_is_inline, zset_sortable_decode,
  },
};

/// Shard counters of one bucket.
type BucketCount = [u64; ZSET_BCT_SHARD_USIZE];
/// Bucket counters keyed by bucket index.
type BucketCountMap = HashMap<u64, BucketCount>;
/// Pending deltas keyed by level, bucket index and shard.
type BucketDeltaMap = HashMap<(u8, u64, u8), i64>;
/// One pending delta entry.
type BucketDeltaEntry = ((u8, u64, u8), i64);

/// One score transition applied to the tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ZBctChange {
  /// Sortable score before the mutation, if the member existed.
  pub old_sortable: Option<u64>,
  /// Sortable score after the mutation, if the member still exists.
  pub new_sortable: Option<u64>,
  /// Member bytes selecting the tree shard.
  pub member: Vec<u8>,
}

impl ZBctChange {
  /// Builds one score transition.
  #[inline]
  #[must_use]
  pub(crate) fn new(old_sortable: Option<u64>, new_sortable: Option<u64>, member: &[u8]) -> Self {
    Self {
      old_sortable,
      new_sortable,
      member: member.to_vec(),
    }
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Materializes the tree when the first rank query needs it.
  ///
  /// The second result tells the caller whether this call wrote the tree. A
  /// transaction scan cannot observe rows written by the same transaction, so
  /// the materializing command must resolve its own rank from the index rows
  /// instead of the freshly buffered bucket counts.
  pub(crate) async fn zset_bct_prepare(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<(ValkeyMeta, bool)> {
    if meta.bct_enabled() || zset_is_inline(meta) {
      return Ok((meta.clone(), false));
    }
    if self.zset_card_view(view, meta).await? <= ZSET_BCT_MIN_CARD {
      return Ok((meta.clone(), false));
    }
    let next = self
      .zset_bct_materialize(view, key, meta, mutation_li)
      .await?;
    Ok((next, true))
  }

  /// Scans every index row and writes the two bucket levels.
  async fn zset_bct_materialize(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<ValkeyMeta> {
    let (start, end) = self.zset_index_range(meta.version);
    let mut coarse: BucketCountMap = HashMap::default();
    let mut fine: BucketCountMap = HashMap::default();
    let mut cursor = start.clone();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&start, &row_key)?;
        let shard = usize::from(zset_bucket_shard(&member));
        let one = coarse
          .entry(zset_bucket_one(sortable))
          .or_insert([0; ZSET_BCT_SHARD_USIZE]);
        one[shard] = one[shard].saturating_add(1);
        let two = fine
          .entry(zset_bucket_two(sortable))
          .or_insert([0; ZSET_BCT_SHARD_USIZE]);
        two[shard] = two[shard].saturating_add(1);
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    self.zset_bct_write(meta.version, ZSET_BCT_LEVEL_ONE, &coarse, mutation_li);
    self.zset_bct_write(meta.version, ZSET_BCT_LEVEL_TWO, &fine, mutation_li);
    let mut next = meta.clone();
    next.set_bct_enabled(true);
    self.push_meta(key, &next, mutation_li)?;
    Ok(next)
  }

  /// Writes every non-zero shard of one bucket level.
  fn zset_bct_write(
    &self,
    version: u64,
    level: u8,
    count_by_bucket: &BucketCountMap,
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    for (bucket, count_li) in count_by_bucket {
      for (shard, count) in count_li.iter().enumerate() {
        if *count == 0 {
          continue;
        }
        let key = zset_bct_key(
          self.tenant_id,
          self.db_id,
          version,
          level,
          *bucket,
          shard as u8,
        );
        mutation_li.push(MutationEntry::put(&key, &count.to_be_bytes()));
      }
    }
  }

  /// Applies score transitions to the sharded bucket deltas.
  pub(crate) async fn zset_bct_apply(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    change_li: &[ZBctChange],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    if !meta.bct_enabled() || change_li.is_empty() {
      return Ok(());
    }
    let mut delta_by_row: BucketDeltaMap = HashMap::default();
    for change in change_li {
      let shard = zset_bucket_shard(&change.member);
      if let Some(old) = change.old_sortable {
        zset_bct_shift(
          &mut delta_by_row,
          ZSET_BCT_LEVEL_ONE,
          zset_bucket_one(old),
          shard,
          -1,
        );
        zset_bct_shift(
          &mut delta_by_row,
          ZSET_BCT_LEVEL_TWO,
          zset_bucket_two(old),
          shard,
          -1,
        );
      }
      if let Some(new) = change.new_sortable {
        zset_bct_shift(
          &mut delta_by_row,
          ZSET_BCT_LEVEL_ONE,
          zset_bucket_one(new),
          shard,
          1,
        );
        zset_bct_shift(
          &mut delta_by_row,
          ZSET_BCT_LEVEL_TWO,
          zset_bucket_two(new),
          shard,
          1,
        );
      }
    }
    let entry_li: Vec<BucketDeltaEntry> = delta_by_row
      .into_iter()
      .filter(|(_, delta)| *delta != 0)
      .collect();
    if entry_li.is_empty() {
      return Ok(());
    }
    // A row materialized earlier in this transaction is invisible to the
    // snapshot, so the newest pending batch entry takes precedence over a
    // database read. Without this, a lazy materialization followed by a rank
    // trim in the same transaction would delete the freshly written counts.
    let mut latest_by_key: HashMap<&[u8], usize> = HashMap::default();
    for (idx, entry) in mutation_li.iter().enumerate() {
      latest_by_key.insert(entry.key.as_slice(), idx);
    }
    let mut cur_li: Vec<Option<u64>> = Vec::with_capacity(entry_li.len());
    let mut fetch_key_li = Vec::new();
    let mut fetch_pos_li = Vec::new();
    for (pos, ((level, bucket, shard), _)) in entry_li.iter().enumerate() {
      let key = zset_bct_key(
        self.tenant_id,
        self.db_id,
        meta.version,
        *level,
        *bucket,
        *shard,
      );
      let pending = latest_by_key
        .get(key.as_slice())
        .and_then(|idx| mutation_li.get(*idx));
      let base = match pending {
        Some(entry) => match entry.op {
          MutOp::Put => Some(zset_count_decode(&entry.value)?),
          MutOp::Delete => Some(0),
          MutOp::Lock | MutOp::SharedLock => None,
        },
        None => None,
      };
      if base.is_none() {
        fetch_key_li.push(key);
        fetch_pos_li.push(pos);
      }
      cur_li.push(base);
    }
    if !fetch_key_li.is_empty() {
      let value_li = self.view_get_li(view, fetch_key_li).await?;
      for (pos, value) in fetch_pos_li.into_iter().zip(value_li) {
        let cur = match value {
          Some(raw) => zset_count_decode(&raw)?,
          None => 0,
        };
        if let Some(slot) = cur_li.get_mut(pos) {
          *slot = Some(cur);
        }
      }
    }
    for (((level, bucket, shard), delta), cur) in entry_li.into_iter().zip(cur_li) {
      let cur = cur.ok_or(Error::CorruptZSet)?;
      let next = zset_count_shift(cur, delta);
      let key = zset_bct_key(
        self.tenant_id,
        self.db_id,
        meta.version,
        level,
        bucket,
        shard,
      );
      if next == 0 {
        mutation_li.push(MutationEntry::delete(&key));
      } else {
        mutation_li.push(MutationEntry::put(&key, &next.to_be_bytes()));
      }
    }
    Ok(())
  }

  /// Exact ascending rank of one index position under a materialized tree.
  pub(crate) async fn zset_bct_rank(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    sortable: u64,
    member: &[u8],
  ) -> Result<u64> {
    let fine = zset_bucket_two(sortable);
    let coarse = zset_bucket_one(sortable);
    let l1_start = zset_bct_prefix(
      self.tenant_id,
      self.db_id,
      meta.version,
      ZSET_BCT_LEVEL_ONE,
      0,
    );
    let l1_end = zset_bct_prefix(
      self.tenant_id,
      self.db_id,
      meta.version,
      ZSET_BCT_LEVEL_ONE,
      coarse,
    );
    let l1 = self.zset_bct_fold(view, &l1_start, &l1_end).await?;
    let l2_start = zset_bct_prefix(
      self.tenant_id,
      self.db_id,
      meta.version,
      ZSET_BCT_LEVEL_TWO,
      coarse << 16,
    );
    let l2_end = zset_bct_prefix(
      self.tenant_id,
      self.db_id,
      meta.version,
      ZSET_BCT_LEVEL_TWO,
      fine,
    );
    let l2 = self.zset_bct_fold(view, &l2_start, &l2_end).await?;
    let inner_start = self.zset_index_key_of(meta.version, zset_bucket_base(sortable), b"");
    let inner_end = self.zset_index_key_of(meta.version, sortable, member);
    let inner = if inner_start < inner_end {
      self
        .zset_count_range(view, &inner_start, &inner_end)
        .await?
    } else {
      0
    };
    Ok(l1.saturating_add(l2).saturating_add(inner))
  }

  /// Element at one ascending rank under a materialized tree.
  pub(crate) async fn zset_bct_seek(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    rank: u64,
  ) -> Result<Option<ZItem>> {
    let l1_start = zset_bct_prefix(
      self.tenant_id,
      self.db_id,
      meta.version,
      ZSET_BCT_LEVEL_ONE,
      0,
    );
    let l1_end = zset_bct_prefix(
      self.tenant_id,
      self.db_id,
      meta.version,
      ZSET_BCT_LEVEL_TWO,
      0,
    );
    let Some((coarse, rest)) = self
      .zset_bct_locate(
        view,
        meta.version,
        (&l1_start, &l1_end),
        ZSET_BCT_LEVEL_ONE,
        rank,
      )
      .await?
    else {
      return Ok(None);
    };
    let l2_start = zset_bct_prefix(
      self.tenant_id,
      self.db_id,
      meta.version,
      ZSET_BCT_LEVEL_TWO,
      coarse << 16,
    );
    let l2_end = if coarse >= 0xFFFF {
      zset_bct_prefix(
        self.tenant_id,
        self.db_id,
        meta.version,
        ZSET_BCT_LEVEL_TWO + 1,
        0,
      )
    } else {
      zset_bct_prefix(
        self.tenant_id,
        self.db_id,
        meta.version,
        ZSET_BCT_LEVEL_TWO,
        (coarse + 1) << 16,
      )
    };
    let Some((fine, skip)) = self
      .zset_bct_locate(
        view,
        meta.version,
        (&l2_start, &l2_end),
        ZSET_BCT_LEVEL_TWO,
        rest,
      )
      .await?
    else {
      return Ok(None);
    };
    let index_end = self.zset_index_range(meta.version).1;
    let start = self.zset_index_key_of(meta.version, fine << 32, b"");
    let end = match fine
      .checked_add(1)
      .and_then(|next| next.checked_mul(1_u64 << 32))
    {
      Some(next) => self.zset_index_key_of(meta.version, next, b""),
      None => index_end,
    };
    self.zset_seek_index(view, &start, &end, skip).await
  }

  /// Sums the bucket counters of one tree range.
  async fn zset_bct_fold(&self, view: &View<'_, B>, start: &[u8], end: &[u8]) -> Result<u64> {
    if start >= end {
      return Ok(0);
    }
    let mut cursor = start.to_vec();
    let mut sum = 0_u64;
    loop {
      let pair_li = self.view_scan(view, &cursor, end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, value) in pair_li {
        sum = sum.saturating_add(zset_count_decode(&value)?);
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(sum)
  }

  /// Finds the bucket containing one rank and its residual rank inside it.
  async fn zset_bct_locate(
    &self,
    view: &View<'_, B>,
    version: u64,
    range: (&[u8], &[u8]),
    level: u8,
    rank: u64,
  ) -> Result<Option<(u64, u64)>> {
    let (start, end) = range;
    let prefix = zset_bct_row_prefix(self.tenant_id, self.db_id, version);
    let mut cursor = start.to_vec();
    let mut acc = 0_u64;
    let mut cur_bucket = None;
    let mut cur_cnt = 0_u64;
    loop {
      let pair_li = self.view_scan(view, &cursor, end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, value) in pair_li {
        let (row_level, bucket) = zset_bct_decode(&prefix, &row_key)?;
        if row_level == level {
          if cur_bucket != Some(bucket) {
            if let Some(hit) = zset_bct_take(&mut acc, cur_bucket, cur_cnt, rank) {
              return Ok(Some(hit));
            }
            cur_bucket = Some(bucket);
            cur_cnt = 0;
          }
          cur_cnt = cur_cnt.saturating_add(zset_count_decode(&value)?);
        }
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(zset_bct_take(&mut acc, cur_bucket, cur_cnt, rank))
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
    start: &[u8],
    end: &[u8],
    skip: u64,
  ) -> Result<Option<ZItem>> {
    let prefix = start
      .get(..start.len().saturating_sub(8))
      .ok_or(Error::CorruptZSet)?;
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
          let (sortable, member) = zset_index_decode(prefix, &row_key)?;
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

/// Accumulates one bucket count and returns a rank hit when it belongs to it.
fn zset_bct_take(acc: &mut u64, bucket: Option<u64>, cnt: u64, rank: u64) -> Option<(u64, u64)> {
  let bucket = bucket?;
  if acc.saturating_add(cnt) > rank {
    return Some((bucket, rank.saturating_sub(*acc)));
  }
  *acc = acc.saturating_add(cnt);
  None
}

/// Applies one signed delta to a keyed bucket shard.
fn zset_bct_shift(
  delta_by_row: &mut BucketDeltaMap,
  level: u8,
  bucket: u64,
  shard: u8,
  delta: i64,
) {
  *delta_by_row.entry((level, bucket, shard)).or_insert(0) += delta;
}
