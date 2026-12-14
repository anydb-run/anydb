//! Sorted-set removal, trimming and pop commands.
//!
//! Range trimming resolves the affected index or primary-row range first, then
//! removes every matched element through the same dual-index path as `ZREM`.
//! The scanned sortable score is passed straight to the removal helper, so a
//! trim never re-reads the primary rows it just indexed. `ZPOPMIN` walks the
//! index forward and `ZPOPMAX` walks it backward, which keeps both pop ends
//! bounded by the requested count instead of the container size.

use anydb_kv::{KvClient, MutationEntry, TiKvTxn};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore,
  store::View,
  store_ctx::MetaDst,
  zset::{
    ZItem, ZLexBound, ZSET_SWEEP_PAGE, ZScoreBound, zset_data_start, zset_index_decode,
    zset_is_inline, zset_item_sort, zset_lex_range, zset_score_decode, zset_score_range,
    zset_sortable_decode, zset_sortable_encode,
  },
  zset_bound::{zset_lex_match, zset_rank_bound, zset_score_bound_check, zset_score_match},
};

/// Whether one score range covers every possible element.
fn zset_score_covers_all(min: ZScoreBound, max: ZScoreBound) -> bool {
  matches!((min, max), (ZScoreBound::NegInf, ZScoreBound::PosInf))
}

/// Whether one lexicographic range covers every possible member.
fn zset_lex_covers_all(min: &ZLexBound, max: &ZLexBound) -> bool {
  matches!((min, max), (ZLexBound::NegInf, ZLexBound::PosInf))
}

/// Whether one rank interval covers every element of a set of `len` items.
fn zset_rank_covers_all(len: i64, start: i64, stop: i64) -> bool {
  len > 0 && start <= -len && stop >= len - 1
}

/// Element count of a set whose every element is about to be removed.
fn zset_full_len(meta: &ValkeyMeta) -> u64 {
  u64::try_from(meta.exact_len).unwrap_or_default()
}

/// Borrowed state shared by one inline sorted-set trim.
struct TrimCtx<'a, 'b, B: KvClient + 'static> {
  txn: &'a TiKvTxn<B>,
  view: &'a View<'b, B>,
  key: &'a [u8],
  meta: &'a ValkeyMeta,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `ZREMRANGEBYSCORE`: removes every element inside the score bounds.
  pub async fn zremrangebyscore(
    &self,
    key: &[u8],
    min: ZScoreBound,
    max: ZScoreBound,
  ) -> Result<u64> {
    zset_score_bound_check(min, max)?;
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    if meta.exact_len >= 0 && zset_score_covers_all(min, max) {
      let removed = zset_full_len(&meta);
      self.push_drop(key, &meta, &mut mutation_li).await?;
      self.finish_txn(txn, mutation_li).await?;
      return Ok(removed);
    }
    let ctx = TrimCtx {
      txn: &txn,
      view: &view,
      key,
      meta: &meta,
    };
    let (removed, rebalance) = if zset_is_inline(&meta) {
      (
        self
          .zset_trim_inline_score(&ctx, (min, max), &mut mutation_li)
          .await?,
        false,
      )
    } else {
      let Some((start, end)) =
        zset_score_range(self.tenant_id, self.phys_db.get(), meta.version, min, max)
      else {
        self.finish_txn(txn, mutation_li).await?;
        return Ok(0);
      };
      let scored_li = self
        .zset_scan_index_scored(&view, meta.version, &start, &end)
        .await?;
      self
        .zset_remove_scored(&view, key, &meta, &scored_li, &mut mutation_li)
        .await?
    };
    self.finish_txn(txn, mutation_li).await?;
    if rebalance {
      self.zset_bct_maintain(key, meta.version).await;
    }
    Ok(removed)
  }

  /// `ZREMRANGEBYLEX`: removes every element inside the member bounds.
  pub async fn zremrangebylex(&self, key: &[u8], min: &ZLexBound, max: &ZLexBound) -> Result<u64> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    if meta.exact_len >= 0 && zset_lex_covers_all(min, max) {
      let removed = zset_full_len(&meta);
      self.push_drop(key, &meta, &mut mutation_li).await?;
      self.finish_txn(txn, mutation_li).await?;
      return Ok(removed);
    }
    let ctx = TrimCtx {
      txn: &txn,
      view: &view,
      key,
      meta: &meta,
    };
    let (removed, rebalance) = if zset_is_inline(&meta) {
      (
        self
          .zset_trim_inline_lex(&ctx, (min, max), &mut mutation_li)
          .await?,
        false,
      )
    } else {
      let Some((start, end)) =
        zset_lex_range(self.tenant_id, self.phys_db.get(), meta.version, min, max)
      else {
        self.finish_txn(txn, mutation_li).await?;
        return Ok(0);
      };
      let scored_li = self
        .zset_scan_data_scored(&view, meta.version, &start, &end)
        .await?;
      self
        .zset_remove_scored(&view, key, &meta, &scored_li, &mut mutation_li)
        .await?
    };
    self.finish_txn(txn, mutation_li).await?;
    if rebalance {
      self.zset_bct_maintain(key, meta.version).await;
    }
    Ok(removed)
  }

  /// `ZREMRANGEBYRANK`: removes every element inside the rank interval.
  pub async fn zremrangebyrank(&self, key: &[u8], start: i64, stop: i64) -> Result<u64> {
    self.zset_bct_ensure(key).await?;
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    if zset_rank_covers_all(meta.exact_len, start, stop) {
      let removed = zset_full_len(&meta);
      self.push_drop(key, &meta, &mut mutation_li).await?;
      self.finish_txn(txn, mutation_li).await?;
      return Ok(removed);
    }
    let ctx = TrimCtx {
      txn: &txn,
      view: &view,
      key,
      meta: &meta,
    };
    let (removed, rebalance) = if zset_is_inline(&meta) {
      (
        self
          .zset_trim_inline_rank(&ctx, (start, stop), &mut mutation_li)
          .await?,
        false,
      )
    } else {
      let (item_li, meta) = self
        .zset_range_index(&view, &meta, (start, stop, false))
        .await?;
      if item_li.is_empty() {
        (0, false)
      } else {
        let scored_li: Vec<(u64, Vec<u8>)> = item_li
          .into_iter()
          .map(|item| (zset_sortable_encode(item.score), item.member))
          .collect();
        self
          .zset_remove_scored(&view, key, &meta, &scored_li, &mut mutation_li)
          .await?
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    if rebalance {
      self.zset_bct_maintain(key, meta.version).await;
    }
    Ok(removed)
  }

  /// `ZPOPMIN`: removes and returns the lowest-scored elements.
  pub async fn zpopmin(&self, key: &[u8], count: Option<i64>) -> Result<Vec<ZItem>> {
    self.zset_pop(key, count, false).await
  }

  /// `ZPOPMAX`: removes and returns the highest-scored elements.
  pub async fn zpopmax(&self, key: &[u8], count: Option<i64>) -> Result<Vec<ZItem>> {
    self.zset_pop(key, count, true).await
  }

  async fn zset_pop(&self, key: &[u8], count: Option<i64>, max: bool) -> Result<Vec<ZItem>> {
    let raw_cnt = count.unwrap_or(1);
    if raw_cnt < 0 {
      return Err(Error::BadCount);
    }
    let cnt = usize::try_from(raw_cnt).unwrap_or(usize::MAX);
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    };
    if cnt == 0 {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    }
    let (popped_li, rebalance) = self
      .zset_pop_limited(
        &TrimCtx {
          txn: &txn,
          view: &view,
          key,
          meta: &meta,
        },
        (cnt, max),
        &mut mutation_li,
      )
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    if rebalance {
      self.zset_bct_maintain(key, meta.version).await;
    }
    Ok(popped_li)
  }

  /// `ZMPOP`: pops from the first non-empty key of a list.
  pub async fn zmpop(
    &self,
    key_li: &[Vec<u8>],
    min: bool,
    count: Option<i64>,
  ) -> Result<Option<(Vec<u8>, Vec<ZItem>)>> {
    let raw_cnt = count.unwrap_or(1);
    if raw_cnt < 0 {
      return Err(Error::BadCount);
    }
    let cnt = usize::try_from(raw_cnt).unwrap_or(usize::MAX);
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta_li = self
      .zset_load_key_li(&view, key_li, &mut mutation_li)
      .await?;
    let mut popped = None;
    let mut rebalance = false;
    let mut maintain_version = None;
    for (key, slot) in key_li.iter().zip(meta_li) {
      let Some(meta) = slot else {
        continue;
      };
      if self.zset_card_view(&view, &meta).await? == 0 {
        continue;
      }
      let (item_li, needs_fix) = self
        .zset_pop_limited(
          &TrimCtx {
            txn: &txn,
            view: &view,
            key,
            meta: &meta,
          },
          (cnt, !min),
          &mut mutation_li,
        )
        .await?;
      rebalance = needs_fix;
      if !item_li.is_empty() {
        maintain_version = Some(meta.version);
        popped = Some((key.clone(), item_li));
        break;
      }
    }
    self.finish_txn(txn, mutation_li).await?;
    if rebalance
      && let Some((key, _)) = &popped
      && let Some(version) = maintain_version
    {
      self.zset_bct_maintain(key, version).await;
    }
    Ok(popped)
  }

  /// Pops up to `cnt` elements from one already loaded sorted set.
  async fn zset_pop_limited(
    &self,
    ctx: &TrimCtx<'_, '_, B>,
    span: (usize, bool),
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<(Vec<ZItem>, bool)> {
    let (cnt, max) = span;
    let TrimCtx {
      txn,
      view,
      key,
      meta,
    } = *ctx;
    if zset_is_inline(meta) {
      let mut item_li = self.zset_item_li(view, meta).await?;
      zset_item_sort(&mut item_li);
      let (mut popped, kept) = zset_split_tail(item_li, cnt, max);
      if max {
        popped.reverse();
      }
      if !popped.is_empty() {
        self
          .zset_store(
            txn,
            key,
            MetaDst {
              old: Some(meta),
              expire_at_ms: meta.expire_at_ms,
            },
            kept,
            mutation_li,
          )
          .await?;
      }
      return Ok((popped, false));
    }
    let popped = if max {
      self.zset_top_item_li(view, meta, cnt).await?
    } else {
      self.zset_head_item_li(view, meta, cnt).await?
    };
    if popped.is_empty() {
      return Ok((popped, false));
    }
    let scored_li: Vec<(u64, Vec<u8>)> = popped
      .iter()
      .map(|item| (zset_sortable_encode(item.score), item.member.clone()))
      .collect();
    let (_, rebalance) = self
      .zset_remove_scored(view, key, meta, &scored_li, mutation_li)
      .await?;
    Ok((popped, rebalance))
  }

  async fn zset_trim_inline_score(
    &self,
    ctx: &TrimCtx<'_, '_, B>,
    bound: (ZScoreBound, ZScoreBound),
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    let (min, max) = bound;
    let item_li = self.zset_item_li(ctx.view, ctx.meta).await?;
    let total = item_li.len();
    let kept: Vec<ZItem> = item_li
      .into_iter()
      .filter(|item| !zset_score_match(item.score, min, max))
      .collect();
    let removed = u64::try_from(total - kept.len()).map_err(|_| Error::TooLarge)?;
    if removed > 0 {
      self
        .zset_store(
          ctx.txn,
          ctx.key,
          MetaDst {
            old: Some(ctx.meta),
            expire_at_ms: ctx.meta.expire_at_ms,
          },
          kept,
          mutation_li,
        )
        .await?;
    }
    Ok(removed)
  }

  async fn zset_trim_inline_lex(
    &self,
    ctx: &TrimCtx<'_, '_, B>,
    bound: (&ZLexBound, &ZLexBound),
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    let (min, max) = bound;
    let item_li = self.zset_item_li(ctx.view, ctx.meta).await?;
    let total = item_li.len();
    let kept: Vec<ZItem> = item_li
      .into_iter()
      .filter(|item| !zset_lex_match(&item.member, min, max))
      .collect();
    let removed = u64::try_from(total - kept.len()).map_err(|_| Error::TooLarge)?;
    if removed > 0 {
      self
        .zset_store(
          ctx.txn,
          ctx.key,
          MetaDst {
            old: Some(ctx.meta),
            expire_at_ms: ctx.meta.expire_at_ms,
          },
          kept,
          mutation_li,
        )
        .await?;
    }
    Ok(removed)
  }

  async fn zset_trim_inline_rank(
    &self,
    ctx: &TrimCtx<'_, '_, B>,
    span: (i64, i64),
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    let (start, stop) = span;
    let mut item_li = self.zset_item_li(ctx.view, ctx.meta).await?;
    zset_item_sort(&mut item_li);
    let card = u64::try_from(item_li.len()).map_err(|_| Error::TooLarge)?;
    let Some((first, last)) = zset_rank_bound(start, stop, card) else {
      return Ok(0);
    };
    let begin = usize::try_from(first).map_err(|_| Error::TooLarge)?;
    let end = usize::try_from(last).map_err(|_| Error::TooLarge)?;
    let removed = end.saturating_sub(begin).saturating_add(1);
    item_li.drain(begin..=end);
    let removed = u64::try_from(removed).map_err(|_| Error::TooLarge)?;
    self
      .zset_store(
        ctx.txn,
        ctx.key,
        MetaDst {
          old: Some(ctx.meta),
          expire_at_ms: ctx.meta.expire_at_ms,
        },
        item_li,
        mutation_li,
      )
      .await?;
    Ok(removed)
  }

  /// Scans index rows in one range and returns their sortable scores.
  async fn zset_scan_index_scored(
    &self,
    view: &View<'_, B>,
    version: u64,
    start: &[u8],
    end: &[u8],
  ) -> Result<Vec<(u64, Vec<u8>)>> {
    if start >= end {
      return Ok(Vec::new());
    }
    let prefix = self.zset_index_range(version).0;
    let mut cursor = start.to_vec();
    let mut out = Vec::new();
    loop {
      let pair_li = self.view_scan(view, &cursor, end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&prefix, &row_key)?;
        out.push((sortable, member));
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Scans primary rows in one range and returns their stored sortable score.
  async fn zset_scan_data_scored(
    &self,
    view: &View<'_, B>,
    version: u64,
    start: &[u8],
    end: &[u8],
  ) -> Result<Vec<(u64, Vec<u8>)>> {
    if start >= end {
      return Ok(Vec::new());
    }
    let prefix = zset_data_start(self.tenant_id, self.phys_db.get(), version);
    let mut cursor = start.to_vec();
    let mut out = Vec::new();
    loop {
      let pair_li = self.view_scan(view, &cursor, end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, value) in pair_li {
        let member = row_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Error::CorruptZSet)?
          .to_vec();
        let score = zset_score_decode(&value)?;
        out.push((zset_sortable_encode(score), member));
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Streams `count` index elements from the lowest score upwards.
  async fn zset_head_item_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    cnt: usize,
  ) -> Result<Vec<ZItem>> {
    let (start, end) = self.zset_index_range(meta.version);
    let mut cursor = start.clone();
    let mut out = Vec::new();
    while out.len() < cnt {
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&start, &row_key)?;
        out.push(ZItem::new(zset_sortable_decode(sortable), member));
        if out.len() >= cnt {
          return Ok(out);
        }
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Streams `count` index elements from the highest score downwards.
  ///
  /// The reverse scan starts at the exclusive end of the index, so the work is
  /// bounded by the requested count instead of the container cardinality.
  async fn zset_top_item_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    cnt: usize,
  ) -> Result<Vec<ZItem>> {
    let (start, end) = self.zset_index_range(meta.version);
    let mut cursor = end;
    let mut out = Vec::new();
    while out.len() < cnt {
      let pair_li = self
        .view_scan_reverse(view, &start, &cursor, ZSET_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      let next_cursor = pair_li.last().map(|(row_key, _)| row_key.clone());
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&start, &row_key)?;
        out.push(ZItem::new(zset_sortable_decode(sortable), member));
        if out.len() >= cnt {
          return Ok(out);
        }
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
      cursor = next_cursor.ok_or(Error::CorruptZSet)?;
    }
    Ok(out)
  }
}

/// Splits an ascending element list into the popped tail and the kept head.
fn zset_split_tail(mut item_li: Vec<ZItem>, cnt: usize, max: bool) -> (Vec<ZItem>, Vec<ZItem>) {
  let take = cnt.min(item_li.len());
  if max {
    let kept = item_li.split_off(item_li.len() - take);
    (kept, item_li)
  } else {
    let popped: Vec<ZItem> = item_li.drain(..take).collect();
    (popped, item_li)
  }
}
