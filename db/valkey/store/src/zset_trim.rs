//! Sorted-set removal, trimming and pop commands.
//!
//! Range trimming resolves the affected index or primary-row range first, then
//! removes every matched element through the same dual-index path as `ZREM`.
//! `ZPOPMIN`/`ZPOPMAX` never materialize the adaptive tree, so a delayed-queue
//! workload that only pushes and pops keeps the tree absent.

use std::collections::VecDeque;

use anydb_kv::{KvClient, MutationEntry, TiKvTxn};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore,
  store::View,
  store_ctx::MetaDst,
  zset::{
    ZItem, ZLexBound, ZSET_SWEEP_PAGE, ZScoreBound, zset_data_start, zset_index_decode,
    zset_is_inline, zset_item_sort, zset_lex_range, zset_score_range, zset_sortable_decode,
  },
};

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
    zset_trim_bound_check(min, max)?;
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let removed = if zset_is_inline(&meta) {
      self
        .zset_trim_inline_score(
          &TrimCtx {
            txn: &txn,
            view: &view,
            key,
            meta: &meta,
          },
          (min, max),
          &mut mutation_li,
        )
        .await?
    } else {
      let Some((start, end)) = zset_score_range(self.tenant_id, self.db_id, meta.version, min, max)
      else {
        self.finish_txn(txn, mutation_li).await?;
        return Ok(0);
      };
      let member_li = self
        .zset_scan_index_member(&view, meta.version, &start, &end)
        .await?;
      self
        .zset_remove_external(&view, key, &meta, &member_li, &mut mutation_li)
        .await?
    };
    self.finish_txn(txn, mutation_li).await?;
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
    let removed = if zset_is_inline(&meta) {
      self
        .zset_trim_inline_lex(
          &TrimCtx {
            txn: &txn,
            view: &view,
            key,
            meta: &meta,
          },
          (min, max),
          &mut mutation_li,
        )
        .await?
    } else {
      let Some((start, end)) = zset_lex_range(self.tenant_id, self.db_id, meta.version, min, max)
      else {
        self.finish_txn(txn, mutation_li).await?;
        return Ok(0);
      };
      let member_li = self
        .zset_scan_data_member(&view, meta.version, &start, &end)
        .await?;
      self
        .zset_remove_external(&view, key, &meta, &member_li, &mut mutation_li)
        .await?
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(removed)
  }

  /// `ZREMRANGEBYRANK`: removes every element inside the rank interval.
  pub async fn zremrangebyrank(&self, key: &[u8], start: i64, stop: i64) -> Result<u64> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let removed = if zset_is_inline(&meta) {
      self
        .zset_trim_inline_rank(
          &TrimCtx {
            txn: &txn,
            view: &view,
            key,
            meta: &meta,
          },
          (start, stop),
          &mut mutation_li,
        )
        .await?
    } else {
      let (item_li, meta) = self
        .zset_range_index(&view, key, &meta, (start, stop, false), &mut mutation_li)
        .await?;
      if item_li.is_empty() {
        0
      } else {
        let member_li: Vec<Vec<u8>> = item_li.into_iter().map(|item| item.member).collect();
        self
          .zset_remove_external(&view, key, &meta, &member_li, &mut mutation_li)
          .await?
      }
    };
    self.finish_txn(txn, mutation_li).await?;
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
    let (popped_li, kept_li) = if zset_is_inline(&meta) {
      let mut item_li = self.zset_item_li(&view, &meta).await?;
      zset_item_sort(&mut item_li);
      let tail = zset_split_tail(item_li, cnt, max);
      let mut popped = tail.0;
      if max {
        popped.reverse();
      }
      (popped, tail.1)
    } else {
      let mut popped = if max {
        self.zset_tail_item_li(&view, &meta, cnt).await?
      } else {
        self.zset_head_item_li(&view, &meta, cnt).await?
      };
      if max {
        popped.reverse();
      }
      (popped, Vec::new())
    };
    if zset_is_inline(&meta) {
      if !popped_li.is_empty() {
        self
          .zset_store(
            &txn,
            key,
            MetaDst {
              old: Some(&meta),
              expire_at_ms: meta.expire_at_ms,
            },
            kept_li,
            &mut mutation_li,
          )
          .await?;
      }
    } else if !popped_li.is_empty() {
      let member_li: Vec<Vec<u8>> = popped_li.iter().map(|item| item.member.clone()).collect();
      self
        .zset_remove_external(&view, key, &meta, &member_li, &mut mutation_li)
        .await?;
    }
    self.finish_txn(txn, mutation_li).await?;
    Ok(popped_li)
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
      .filter(|item| !zset_score_in(item.score, min, max))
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
      .filter(|item| !zset_lex_in(&item.member, min, max))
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
    let Some((first, last)) = zset_trim_bounds(start, stop, card) else {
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

  /// Scans index rows in one range and returns their members.
  async fn zset_scan_index_member(
    &self,
    view: &View<'_, B>,
    version: u64,
    start: &[u8],
    end: &[u8],
  ) -> Result<Vec<Vec<u8>>> {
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
        let (_, member) = zset_index_decode(&prefix, &row_key)?;
        out.push(member);
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Scans primary rows in one range and returns their member bytes.
  async fn zset_scan_data_member(
    &self,
    view: &View<'_, B>,
    version: u64,
    start: &[u8],
    end: &[u8],
  ) -> Result<Vec<Vec<u8>>> {
    if start >= end {
      return Ok(Vec::new());
    }
    let prefix = zset_data_start(self.tenant_id, self.db_id, version);
    let mut cursor = start.to_vec();
    let mut out = Vec::new();
    loop {
      let pair_li = self.view_scan(view, &cursor, end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let member = row_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Error::CorruptZSet)?
          .to_vec();
        out.push(member);
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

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
          break;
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

  async fn zset_tail_item_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    cnt: usize,
  ) -> Result<Vec<ZItem>> {
    let (start, end) = self.zset_index_range(meta.version);
    let mut cursor = start.clone();
    let mut ring: VecDeque<ZItem> = VecDeque::new();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&start, &row_key)?;
        if ring.len() >= cnt {
          ring.pop_front();
        }
        ring.push_back(ZItem::new(zset_sortable_decode(sortable), member));
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(ring.into_iter().collect())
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

/// Normalizes one inclusive rank interval against the current cardinality.
fn zset_trim_bounds(start: i64, stop: i64, card: u64) -> Option<(u64, u64)> {
  if card == 0 {
    return None;
  }
  let card_i = i128::from(card);
  let mut first = i128::from(start);
  let mut last = i128::from(stop);
  if first < 0 {
    first = first.saturating_add(card_i);
  }
  if last < 0 {
    last = last.saturating_add(card_i);
  }
  first = first.max(0);
  last = last.min(card_i.saturating_sub(1));
  if first > last || first >= card_i {
    return None;
  }
  Some((u64::try_from(first).ok()?, u64::try_from(last).ok()?))
}

/// Validates score bounds before a trim starts.
fn zset_trim_bound_check(min: ZScoreBound, max: ZScoreBound) -> Result<()> {
  for bound in [min, max] {
    if let ZScoreBound::Incl(value) | ZScoreBound::Excl(value) = bound
      && value.is_nan()
    {
      return Err(Error::BadFloat);
    }
  }
  Ok(())
}

fn zset_score_in(score: f64, min: ZScoreBound, max: ZScoreBound) -> bool {
  let lower = match min {
    ZScoreBound::NegInf => true,
    ZScoreBound::PosInf => false,
    ZScoreBound::Incl(value) => score >= value,
    ZScoreBound::Excl(value) => score > value,
  };
  let upper = match max {
    ZScoreBound::PosInf => true,
    ZScoreBound::NegInf => false,
    ZScoreBound::Incl(value) => score <= value,
    ZScoreBound::Excl(value) => score < value,
  };
  lower && upper
}

fn zset_lex_in(member: &[u8], min: &ZLexBound, max: &ZLexBound) -> bool {
  let lower = match min {
    ZLexBound::NegInf => true,
    ZLexBound::PosInf => false,
    ZLexBound::Incl(value) => member >= value.as_slice(),
    ZLexBound::Excl(value) => member > value.as_slice(),
  };
  let upper = match max {
    ZLexBound::PosInf => true,
    ZLexBound::NegInf => false,
    ZLexBound::Incl(value) => member <= value.as_slice(),
    ZLexBound::Excl(value) => member < value.as_slice(),
  };
  lower && upper
}
