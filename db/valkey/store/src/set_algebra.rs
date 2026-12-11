//! Valkey Set algebra: intersection, union, difference and their store forms.
//!
//! Intersection starts from the smallest input and checks the remaining members
//! against the other sets, so the working set is bounded by the smallest input
//! rather than the union size. Union and difference stream one input at a time
//! and only keep the accumulated result. The `*STORE` forms compute the result
//! inside the same transaction that replaces the destination key, so a reader
//! never observes a partial result.

use core::result::Result as CoreResult;

use anydb_kv::KvClient;
use ihash::HashSet;

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore,
  key::{set_data_end, set_data_start},
  set::{set_inline_decode, set_is_inline},
  store::View,
};

/// Largest member batch submitted to one multi-key lookup.
pub const SET_BATCH_MAX: usize = 1_024;

/// Set operation selected by one algebra command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SetOp {
  /// Members present in every input.
  Intersect,
  /// Members present in any input.
  Union,
  /// Members of the first input missing from every later input.
  Diff,
}

use crate::store_ctx::MetaDst;
impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `SINTER`: members present in every input set.
  pub async fn sinter(&self, key_li: &[Vec<u8>]) -> Result<Vec<Vec<u8>>> {
    self.set_read(key_li, SetOp::Intersect).await
  }

  /// `SINTERCARD`: intersection cardinality, capped by `limit` when non-zero.
  ///
  /// The smallest input is streamed in bounded pages and every page stops as
  /// soon as the requested limit is reached, so a huge intersection never
  /// materializes.
  pub async fn sintercard(&self, key_li: &[Vec<u8>], limit: usize) -> Result<u64> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta_li = self
      .set_load_key_li(&view, key_li, &mut mutation_li)
      .await?;
    let cnt = self.set_intersect_card(&view, &meta_li, limit).await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(cnt)
  }

  async fn set_intersect_card(
    &self,
    view: &View<'_, B>,
    meta_li: &[Option<ValkeyMeta>],
    limit: usize,
  ) -> Result<u64> {
    let mut live_li = Vec::with_capacity(meta_li.len());
    for slot in meta_li {
      let Some(meta) = slot else {
        return Ok(0);
      };
      live_li.push(meta);
    }
    if live_li.is_empty() {
      return Ok(0);
    }
    let mut best = 0_usize;
    let mut best_card = u64::MAX;
    for (idx, meta) in live_li.iter().enumerate() {
      let card = self.set_card_view(view, meta).await?;
      if card == 0 {
        return Ok(0);
      }
      if card < best_card {
        best = idx;
        best_card = card;
      }
    }
    let cap = if limit == 0 {
      u64::MAX
    } else {
      u64::try_from(limit).unwrap_or(u64::MAX)
    };
    let base = live_li[best];
    let other_li: Vec<&ValkeyMeta> = live_li
      .iter()
      .enumerate()
      .filter(|(idx, _)| *idx != best)
      .map(|(_, meta)| *meta)
      .collect();
    let mut cnt = 0_u64;
    if set_is_inline(base) {
      let member_li = set_inline_decode(&base.ext_header)?;
      for batch in member_li.chunks(SET_BATCH_MAX) {
        cnt = cnt.saturating_add(
          self
            .set_count_batch(view, &other_li, batch.to_vec())
            .await?,
        );
        if cnt >= cap {
          return Ok(cap);
        }
      }
      return Ok(cnt);
    }
    let (start, end) = (
      set_data_start(self.tenant_id, self.phys_db_id.get(), base.version),
      set_data_end(self.tenant_id, self.phys_db_id.get(), base.version),
    );
    let prefix = start.clone();
    let mut cursor = start;
    while cursor < end {
      let pair_li = self
        .view_scan(view, &cursor, &end, SET_BATCH_MAX as u32)
        .await?;
      if pair_li.is_empty() {
        return Ok(cnt);
      }
      let page_len = pair_li.len();
      let mut batch_li = Vec::with_capacity(page_len);
      for (row_key, _) in pair_li {
        batch_li.push(
          row_key
            .strip_prefix(prefix.as_slice())
            .ok_or(Error::CorruptSet)?
            .to_vec(),
        );
        cursor = row_key;
        cursor.push(0);
      }
      cnt = cnt.saturating_add(self.set_count_batch(view, &other_li, batch_li).await?);
      if cnt >= cap {
        return Ok(cap);
      }
      if page_len < SET_BATCH_MAX {
        return Ok(cnt);
      }
    }
    Ok(cnt)
  }

  /// Counts the members of one batch present in every other set.
  async fn set_count_batch(
    &self,
    view: &View<'_, B>,
    other_li: &[&ValkeyMeta],
    batch_li: Vec<Vec<u8>>,
  ) -> Result<u64> {
    let kept = self.set_filter(view, other_li, batch_li).await?;
    u64::try_from(kept.len()).map_err(|_| Error::TooLarge)
  }

  /// Keeps only the members present in every one of `other_li`.
  async fn set_filter(
    &self,
    view: &View<'_, B>,
    other_li: &[&ValkeyMeta],
    mut member_li: Vec<Vec<u8>>,
  ) -> Result<Vec<Vec<u8>>> {
    for meta in other_li {
      if member_li.is_empty() {
        break;
      }
      let keep_li = self.set_contains_li(view, meta, &member_li).await?;
      member_li = apply_keep(member_li, keep_li, true);
    }
    Ok(member_li)
  }

  /// `SUNION`: members present in any input set.
  pub async fn sunion(&self, key_li: &[Vec<u8>]) -> Result<Vec<Vec<u8>>> {
    self.set_read(key_li, SetOp::Union).await
  }

  /// `SDIFF`: members of the first input missing from every later input.
  pub async fn sdiff(&self, key_li: &[Vec<u8>]) -> Result<Vec<Vec<u8>>> {
    self.set_read(key_li, SetOp::Diff).await
  }

  /// `SINTERSTORE`: replaces `dst` with the intersection and returns its size.
  pub async fn sinterstore(&self, dst: &[u8], key_li: &[Vec<u8>]) -> Result<u64> {
    self.sinterstore_with_hook(dst, key_li, &NoHook).await
  }

  /// `SINTERSTORE` with a secondary-index hook running in the same transaction.
  pub async fn sinterstore_with_hook<H, E>(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.set_store_op(dst, key_li, SetOp::Intersect, hook).await
  }

  /// `SUNIONSTORE`: replaces `dst` with the union and returns its size.
  pub async fn sunionstore(&self, dst: &[u8], key_li: &[Vec<u8>]) -> Result<u64> {
    self.sunionstore_with_hook(dst, key_li, &NoHook).await
  }

  /// `SUNIONSTORE` with a secondary-index hook running in the same transaction.
  pub async fn sunionstore_with_hook<H, E>(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.set_store_op(dst, key_li, SetOp::Union, hook).await
  }

  /// `SDIFFSTORE`: replaces `dst` with the difference and returns its size.
  pub async fn sdiffstore(&self, dst: &[u8], key_li: &[Vec<u8>]) -> Result<u64> {
    self.sdiffstore_with_hook(dst, key_li, &NoHook).await
  }

  /// `SDIFFSTORE` with a secondary-index hook running in the same transaction.
  pub async fn sdiffstore_with_hook<H, E>(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.set_store_op(dst, key_li, SetOp::Diff, hook).await
  }

  /// Computes one algebra result in a read transaction.
  async fn set_read(&self, key_li: &[Vec<u8>], op: SetOp) -> Result<Vec<Vec<u8>>> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta_li = self
      .set_load_key_li(&view, key_li, &mut mutation_li)
      .await?;
    let member_li = self.set_compute(&view, &meta_li, op).await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(member_li)
  }

  /// Computes one algebra result and stores it into `dst` atomically.
  ///
  /// Only the source keys are type checked. The destination may hold any type:
  /// its metadata is deleted and its external rows are queued for GC when the
  /// computed set replaces or empties it.
  async fn set_store_op<H, E>(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    op: SetOp,
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let src_meta_li = self
      .set_load_key_li(&view, key_li, &mut mutation_li)
      .await?;
    let member_li = self.set_compute(&view, &src_meta_li, op).await?;
    let cnt = u64::try_from(member_li.len()).map_err(|_| Error::TooLarge)?;
    let dst_meta = self.set_load_dst_view(&view, dst, &mut mutation_li).await?;
    self
      .set_store(
        &txn,
        dst,
        MetaDst {
          old: dst_meta.as_ref(),
          expire_at_ms: 0,
        },
        member_li,
        &mut mutation_li,
      )
      .await?;
    self
      .finish_txn_with_hook(txn, mutation_li, &[dst], hook)
      .await?;
    Ok(cnt)
  }

  /// Evaluates one algebra operation over an aligned metadata slice.
  async fn set_compute(
    &self,
    view: &View<'_, B>,
    meta_li: &[Option<ValkeyMeta>],
    op: SetOp,
  ) -> Result<Vec<Vec<u8>>> {
    match op {
      SetOp::Intersect => self.set_intersect(view, meta_li).await,
      SetOp::Union => self.set_union(view, meta_li).await,
      SetOp::Diff => self.set_diff(view, meta_li).await,
    }
  }

  async fn set_intersect(
    &self,
    view: &View<'_, B>,
    meta_li: &[Option<ValkeyMeta>],
  ) -> Result<Vec<Vec<u8>>> {
    let mut live_li = Vec::with_capacity(meta_li.len());
    for slot in meta_li {
      match slot {
        Some(meta) => live_li.push(meta),
        None => return Ok(Vec::new()),
      }
    }
    if live_li.is_empty() {
      return Ok(Vec::new());
    }
    let mut best = 0_usize;
    let mut best_card = u64::MAX;
    for (idx, meta) in live_li.iter().enumerate() {
      let card = self.set_card_view(view, meta).await?;
      if card == 0 {
        return Ok(Vec::new());
      }
      if card < best_card {
        best = idx;
        best_card = card;
      }
    }
    let base_li = self.set_member_li(view, live_li[best]).await?;
    let other_li: Vec<&ValkeyMeta> = live_li
      .iter()
      .enumerate()
      .filter(|(idx, _)| *idx != best)
      .map(|(_, meta)| *meta)
      .collect();
    let mut out = Vec::with_capacity(base_li.len());
    for batch in base_li.chunks(SET_BATCH_MAX) {
      out.extend(self.set_filter(view, &other_li, batch.to_vec()).await?);
    }
    Ok(out)
  }

  async fn set_union(
    &self,
    view: &View<'_, B>,
    meta_li: &[Option<ValkeyMeta>],
  ) -> Result<Vec<Vec<u8>>> {
    let mut union: HashSet<Vec<u8>> = HashSet::default();
    for meta in meta_li.iter().flatten() {
      for member in self.set_member_li(view, meta).await? {
        union.insert(member);
      }
    }
    Ok(union.into_iter().collect())
  }

  async fn set_diff(
    &self,
    view: &View<'_, B>,
    meta_li: &[Option<ValkeyMeta>],
  ) -> Result<Vec<Vec<u8>>> {
    let Some(first) = meta_li.first().and_then(Option::as_ref) else {
      return Ok(Vec::new());
    };
    let base_li = self.set_member_li(view, first).await?;
    let drop_meta_li: Vec<&ValkeyMeta> = meta_li.iter().skip(1).flatten().collect();
    let mut out = Vec::with_capacity(base_li.len());
    for batch in base_li.chunks(SET_BATCH_MAX) {
      let mut kept = batch.to_vec();
      for &meta in &drop_meta_li {
        if kept.is_empty() {
          break;
        }
        let drop_li = self.set_contains_li(view, meta, &kept).await?;
        kept = apply_keep(kept, drop_li, false);
      }
      out.extend(kept);
    }
    Ok(out)
  }
}

/// Applies one membership flag list to a member list.
fn apply_keep(member_li: Vec<Vec<u8>>, flag_li: Vec<bool>, keep: bool) -> Vec<Vec<u8>> {
  member_li
    .into_iter()
    .zip(flag_li)
    .filter(|(_, flag)| *flag == keep)
    .map(|(member, _)| member)
    .collect()
}
