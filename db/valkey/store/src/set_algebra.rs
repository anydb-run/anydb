//! Valkey Set algebra: intersection, union, difference and their store forms.
//!
//! Intersection starts from the smallest input and checks the remaining members
//! against the other sets, so the working set is bounded by the smallest input
//! rather than the union size. Union and difference stream one input at a time
//! and only keep the accumulated result. The `*STORE` forms compute the result
//! inside the same transaction that replaces the destination key, so a reader
//! never observes a partial result.

use anydb_kv::KvClient;
use ihash::HashSet;

use crate::{Error, Result, ValkeyMeta, ValkeyStore, store::View};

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
  pub async fn sintercard(&self, key_li: &[Vec<u8>], limit: usize) -> Result<u64> {
    let member_li = self.set_read(key_li, SetOp::Intersect).await?;
    let cnt = u64::try_from(member_li.len()).map_err(|_| Error::TooLarge)?;
    let cap = u64::try_from(limit).unwrap_or(u64::MAX);
    Ok(if limit == 0 { cnt } else { cnt.min(cap) })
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
    self.set_store_op(dst, key_li, SetOp::Intersect).await
  }

  /// `SUNIONSTORE`: replaces `dst` with the union and returns its size.
  pub async fn sunionstore(&self, dst: &[u8], key_li: &[Vec<u8>]) -> Result<u64> {
    self.set_store_op(dst, key_li, SetOp::Union).await
  }

  /// `SDIFFSTORE`: replaces `dst` with the difference and returns its size.
  pub async fn sdiffstore(&self, dst: &[u8], key_li: &[Vec<u8>]) -> Result<u64> {
    self.set_store_op(dst, key_li, SetOp::Diff).await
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
  async fn set_store_op(&self, dst: &[u8], key_li: &[Vec<u8>], op: SetOp) -> Result<u64> {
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
    self.finish_txn(txn, mutation_li).await?;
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
    let mut base_li = self.set_member_li(view, live_li[best]).await?;
    for (idx, meta) in live_li.iter().enumerate() {
      if idx == best || base_li.is_empty() {
        continue;
      }
      let keep_li = self.set_contains_li(view, meta, &base_li).await?;
      base_li = apply_keep(base_li, keep_li, true);
    }
    Ok(base_li)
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
    let mut base_li = self.set_member_li(view, first).await?;
    for meta in meta_li.iter().skip(1).flatten() {
      if base_li.is_empty() {
        break;
      }
      let drop_li = self.set_contains_li(view, meta, &base_li).await?;
      base_li = apply_keep(base_li, drop_li, false);
    }
    Ok(base_li)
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
