//! Sorted-set range and rank queries.
//!
//! `BYSCORE` walks the score-order index, `BYLEX` walks the primary rows in
//! member order, and rank-based access reaches the first element through the
//! adaptive tree before streaming the requested span. Rank queries materialize
//! the tree lazily once a set exceeds [`ZSET_BCT_MIN_CARD`].

use anydb_kv::{KvClient, MutationEntry};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore,
  store::View,
  zset::{
    ZItem, ZLexBound, ZRangeBy, ZRangeCfg, ZRankOutcome, ZSET_SWEEP_PAGE, ZScoreBound,
    zset_data_start, zset_index_decode, zset_is_inline, zset_item_sort, zset_lex_range,
    zset_score_decode, zset_score_range, zset_sortable_decode, zset_sortable_encode,
  },
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `ZRANGE` family: returns elements selected by rank, score or member bytes.
  pub async fn zrange(&self, key: &[u8], by: &ZRangeBy, cfg: ZRangeCfg) -> Result<Vec<ZItem>> {
    zset_bound_check(by)?;
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    };
    let mut item_li = match by {
      ZRangeBy::Index { start, stop } => {
        self
          .zset_range_index(
            &view,
            key,
            &meta,
            (*start, *stop, cfg.rev),
            &mut mutation_li,
          )
          .await?
          .0
      }
      ZRangeBy::Score { min, max } => self.zset_range_score(&view, &meta, *min, *max).await?,
      ZRangeBy::Lex { min, max } => self.zset_range_lex(&view, &meta, min, max).await?,
    };
    if cfg.rev {
      item_li.reverse();
    }
    zset_apply_limit(&mut item_li, cfg.limit);
    self.finish_txn(txn, mutation_li).await?;
    Ok(item_li)
  }

  /// `ZCOUNT`: elements whose score lies inside the given bounds.
  pub async fn zcount(&self, key: &[u8], min: ZScoreBound, max: ZScoreBound) -> Result<u64> {
    let by = ZRangeBy::Score { min, max };
    zset_bound_check(&by)?;
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let cnt = if zset_is_inline(&meta) {
      let item_li = self.zset_item_li(&view, &meta).await?;
      u64::try_from(
        item_li
          .iter()
          .filter(|item| zset_score_match(item.score, min, max))
          .count(),
      )
      .map_err(|_| Error::TooLarge)?
    } else {
      let range = zset_score_range(self.tenant_id, self.db_id, meta.version, min, max);
      match range {
        Some((start, end)) if start < end => self.zset_count_range(&view, &start, &end).await?,
        _ => 0,
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(cnt)
  }

  /// `ZLEXCOUNT`: elements whose member bytes lie inside the given bounds.
  pub async fn zlexcount(&self, key: &[u8], min: &ZLexBound, max: &ZLexBound) -> Result<u64> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let cnt = if zset_is_inline(&meta) {
      let item_li = self.zset_item_li(&view, &meta).await?;
      u64::try_from(
        item_li
          .iter()
          .filter(|item| zset_lex_match(&item.member, min, max))
          .count(),
      )
      .map_err(|_| Error::TooLarge)?
    } else {
      let range = zset_lex_range(self.tenant_id, self.db_id, meta.version, min, max);
      match range {
        Some((start, end)) if start < end => self.zset_count_range(&view, &start, &end).await?,
        _ => 0,
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(cnt)
  }

  /// `ZRANK`: ascending rank of one member.
  pub async fn zrank(&self, key: &[u8], member: &[u8]) -> Result<Option<ZRankOutcome>> {
    self.zset_rank_of(key, member, false).await
  }

  /// `ZREVRANK`: descending rank of one member.
  pub async fn zrevrank(&self, key: &[u8], member: &[u8]) -> Result<Option<ZRankOutcome>> {
    self.zset_rank_of(key, member, true).await
  }

  async fn zset_rank_of(
    &self,
    key: &[u8],
    member: &[u8],
    rev: bool,
  ) -> Result<Option<ZRankOutcome>> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(None);
    };
    let Some(score) = self.zset_member_score(&view, &meta, member).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(None);
    };
    let card = self.zset_card_view(&view, &meta).await?;
    let (meta, fresh) = self
      .zset_bct_prepare(&view, key, &meta, &mut mutation_li)
      .await?;
    let asc = if zset_is_inline(&meta) {
      let live = self.zset_item_li(&view, &meta).await?;
      zset_inline_rank(&live, member).ok_or(Error::CorruptZSet)?
    } else if meta.bct_enabled() && !fresh {
      self
        .zset_bct_rank(&view, &meta, zset_sortable_encode(score), member)
        .await?
    } else {
      let start = self.zset_index_range(meta.version).0;
      let end = self.zset_index_key_of(meta.version, zset_sortable_encode(score), member);
      if start < end {
        self.zset_count_range(&view, &start, &end).await?
      } else {
        0
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    let rank = if rev {
      card.saturating_sub(1).saturating_sub(asc)
    } else {
      asc
    };
    Ok(Some(ZRankOutcome { rank, score }))
  }

  async fn zset_member_score(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    member: &[u8],
  ) -> Result<Option<f64>> {
    if zset_is_inline(meta) {
      let live = self.zset_item_li(view, meta).await?;
      return Ok(
        live
          .into_iter()
          .find(|item| item.member == member)
          .map(|item| item.score),
      );
    }
    Ok(
      self
        .zset_score_li(view, meta.version, &[member.to_vec()])
        .await?
        .into_iter()
        .next()
        .flatten(),
    )
  }

  /// Rank-based range, returned in ascending order.
  pub(crate) async fn zset_range_index(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    span: (i64, i64, bool),
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<(Vec<ZItem>, ValkeyMeta)> {
    let (start, stop, rev) = span;
    let card = self.zset_card_view(view, meta).await?;
    let Some((first, last)) = zset_rank_bounds(start, stop, card) else {
      return Ok((Vec::new(), meta.clone()));
    };
    let (first, last) = if rev {
      (
        card.saturating_sub(1).saturating_sub(last),
        card.saturating_sub(1).saturating_sub(first),
      )
    } else {
      (first, last)
    };
    let (meta, fresh) = self.zset_bct_prepare(view, key, meta, mutation_li).await?;
    if !meta.bct_enabled() || fresh {
      let item_li = self.zset_item_li(view, &meta).await?;
      let begin = usize::try_from(first).map_err(|_| Error::TooLarge)?;
      let end = usize::try_from(last).map_err(|_| Error::TooLarge)?;
      let item_li = item_li
        .into_iter()
        .skip(begin)
        .take(end.saturating_sub(begin).saturating_add(1))
        .collect();
      return Ok((item_li, meta));
    }
    let Some(first_item) = self.zset_bct_seek(view, &meta, first).await? else {
      return Ok((Vec::new(), meta));
    };
    let cnt = last.saturating_sub(first).saturating_add(1);
    let item_li = self
      .zset_index_item_from(view, &meta, &first_item, cnt)
      .await?;
    Ok((item_li, meta))
  }

  /// Score-based range in ascending score order.
  async fn zset_range_score(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    min: ZScoreBound,
    max: ZScoreBound,
  ) -> Result<Vec<ZItem>> {
    if zset_is_inline(meta) {
      let mut item_li = self.zset_item_li(view, meta).await?;
      item_li.retain(|item| zset_score_match(item.score, min, max));
      zset_item_sort(&mut item_li);
      return Ok(item_li);
    }
    let Some((start, end)) = zset_score_range(self.tenant_id, self.db_id, meta.version, min, max)
    else {
      return Ok(Vec::new());
    };
    if start >= end {
      return Ok(Vec::new());
    }
    let prefix = self.zset_index_range(meta.version).0;
    let mut cursor = start.clone();
    let mut out = Vec::new();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&prefix, &row_key)?;
        out.push(ZItem::new(zset_sortable_decode(sortable), member));
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Member-byte range in ascending member order.
  async fn zset_range_lex(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    min: &ZLexBound,
    max: &ZLexBound,
  ) -> Result<Vec<ZItem>> {
    if zset_is_inline(meta) {
      let mut item_li = self.zset_item_li(view, meta).await?;
      item_li.retain(|item| zset_lex_match(&item.member, min, max));
      item_li.sort_by(|left, right| left.member.cmp(&right.member));
      return Ok(item_li);
    }
    let Some((start, end)) = zset_lex_range(self.tenant_id, self.db_id, meta.version, min, max)
    else {
      return Ok(Vec::new());
    };
    if start >= end {
      return Ok(Vec::new());
    }
    let prefix = zset_data_start(self.tenant_id, self.db_id, meta.version);
    let mut cursor = start.clone();
    let mut out = Vec::new();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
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
        out.push(ZItem::new(score, member));
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Streams `count` index elements starting at `first`.
  async fn zset_index_item_from(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    first: &ZItem,
    count: u64,
  ) -> Result<Vec<ZItem>> {
    if count == 0 {
      return Ok(Vec::new());
    }
    let start = self.zset_index_key_of(
      meta.version,
      zset_sortable_encode(first.score),
      &first.member,
    );
    let end = self.zset_index_range(meta.version).1;
    let prefix = self.zset_index_range(meta.version).0;
    let mut cursor = start;
    let mut out = Vec::new();
    while u64::try_from(out.len()).unwrap_or(u64::MAX) < count {
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&prefix, &row_key)?;
        out.push(ZItem::new(zset_sortable_decode(sortable), member));
        if u64::try_from(out.len()).unwrap_or(u64::MAX) >= count {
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
}

/// Normalized half-open rank interval of one inclusive rank request.
fn zset_rank_bounds(start: i64, stop: i64, card: u64) -> Option<(u64, u64)> {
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

/// Applies one post-ordering `LIMIT` clause.
fn zset_apply_limit(item_li: &mut Vec<ZItem>, limit: Option<(usize, usize)>) {
  let Some((offset, count)) = limit else {
    return;
  };
  if offset >= item_li.len() {
    item_li.clear();
    return;
  }
  item_li.drain(..offset);
  item_li.truncate(count);
}

/// Validates score bounds before a range scan starts.
fn zset_bound_check(by: &ZRangeBy) -> Result<()> {
  if let ZRangeBy::Score { min, max } = by {
    for bound in [min, max] {
      if let ZScoreBound::Incl(value) | ZScoreBound::Excl(value) = bound
        && value.is_nan()
      {
        return Err(Error::BadFloat);
      }
    }
  }
  Ok(())
}

/// Whether one score falls inside the given bounds.
fn zset_score_match(score: f64, min: ZScoreBound, max: ZScoreBound) -> bool {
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

/// Whether one member falls inside the given lexicographic bounds.
fn zset_lex_match(member: &[u8], min: &ZLexBound, max: &ZLexBound) -> bool {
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

/// Position of one member in an ascending inline element slice.
fn zset_inline_rank(item_li: &[ZItem], member: &[u8]) -> Option<u64> {
  u64::try_from(item_li.iter().position(|item| item.member == member)?).ok()
}
