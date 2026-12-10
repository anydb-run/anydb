//! Sorted-set algebra: union, intersection, difference and their store forms.
//!
//! Union and difference stream one source at a time and keep only the
//! accumulated result. Intersection starts from the first source and drops
//! members missing from any later one, so the working map is bounded by that
//! source. The `*STORE` forms compute the result inside the same transaction
//! that replaces the destination, so a reader never observes a partial result.

use anydb_kv::{KvClient, MutationEntry};
use ihash::HashMap;

use crate::{
  Error, Result, ValkeyStore,
  store::View,
  zset::{ZAggregate, ZItem, zset_item_sort},
};

/// Algebra operation selected by one command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ZSetOp {
  /// Members present in any source.
  Union,
  /// Members present in every source.
  Intersect,
  /// Members of the first source missing from every later source.
  Diff,
}

use crate::store_ctx::MetaDst;
impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `ZUNION`: weighted union of the source sets.
  pub async fn zunion(
    &self,
    key_li: &[Vec<u8>],
    weight_li: &[f64],
    aggregate: ZAggregate,
  ) -> Result<Vec<ZItem>> {
    zset_weight_check(key_li.len(), weight_li)?;
    self
      .zset_algebra_read(key_li, weight_li, aggregate, ZSetOp::Union)
      .await
  }

  /// `ZINTER`: weighted intersection of the source sets.
  pub async fn zinter(
    &self,
    key_li: &[Vec<u8>],
    weight_li: &[f64],
    aggregate: ZAggregate,
  ) -> Result<Vec<ZItem>> {
    zset_weight_check(key_li.len(), weight_li)?;
    self
      .zset_algebra_read(key_li, weight_li, aggregate, ZSetOp::Intersect)
      .await
  }

  /// `ZDIFF`: members of the first source missing from every later one.
  pub async fn zdiff(&self, key_li: &[Vec<u8>]) -> Result<Vec<ZItem>> {
    self
      .zset_algebra_read(key_li, &[], ZAggregate::Sum, ZSetOp::Diff)
      .await
  }

  /// `ZUNIONSTORE`: replaces `dst` with the weighted union and returns its size.
  pub async fn zunionstore(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    weight_li: &[f64],
    aggregate: ZAggregate,
  ) -> Result<u64> {
    zset_weight_check(key_li.len(), weight_li)?;
    self
      .zset_algebra_store(dst, key_li, weight_li, aggregate, ZSetOp::Union)
      .await
  }

  /// `ZINTERSTORE`: replaces `dst` with the weighted intersection.
  pub async fn zinterstore(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    weight_li: &[f64],
    aggregate: ZAggregate,
  ) -> Result<u64> {
    zset_weight_check(key_li.len(), weight_li)?;
    self
      .zset_algebra_store(dst, key_li, weight_li, aggregate, ZSetOp::Intersect)
      .await
  }

  /// `ZDIFFSTORE`: replaces `dst` with the difference and returns its size.
  pub async fn zdiffstore(&self, dst: &[u8], key_li: &[Vec<u8>]) -> Result<u64> {
    self
      .zset_algebra_store(dst, key_li, &[], ZAggregate::Sum, ZSetOp::Diff)
      .await
  }

  async fn zset_algebra_read(
    &self,
    key_li: &[Vec<u8>],
    weight_li: &[f64],
    aggregate: ZAggregate,
    op: ZSetOp,
  ) -> Result<Vec<ZItem>> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let source_li = self.zset_source_li(&view, key_li, &mut mutation_li).await?;
    let item_li = zset_compute(source_li, weight_li, aggregate, op);
    self.finish_txn(txn, mutation_li).await?;
    Ok(item_li)
  }

  async fn zset_algebra_store(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    weight_li: &[f64],
    aggregate: ZAggregate,
    op: ZSetOp,
  ) -> Result<u64> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let source_li = self.zset_source_li(&view, key_li, &mut mutation_li).await?;
    let item_li = zset_compute(source_li, weight_li, aggregate, op);
    let cnt = u64::try_from(item_li.len()).map_err(|_| Error::TooLarge)?;
    let dst_meta = self
      .zset_load_dst_view(&view, dst, &mut mutation_li)
      .await?;
    self
      .zset_store(
        &txn,
        dst,
        MetaDst {
          old: dst_meta.as_ref(),
          expire_at_ms: 0,
        },
        item_li,
        &mut mutation_li,
      )
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(cnt)
  }

  async fn zset_source_li(
    &self,
    view: &View<'_, B>,
    key_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<Vec<ZItem>>> {
    let meta_li = self.zset_load_key_li(view, key_li, mutation_li).await?;
    let mut out = Vec::with_capacity(meta_li.len());
    for meta in meta_li {
      match meta {
        Some(meta) => out.push(self.zset_item_li(view, &meta).await?),
        None => out.push(Vec::new()),
      }
    }
    Ok(out)
  }
}

fn zset_compute(
  source_li: Vec<Vec<ZItem>>,
  weight_li: &[f64],
  aggregate: ZAggregate,
  op: ZSetOp,
) -> Vec<ZItem> {
  let acc = match op {
    ZSetOp::Union => zset_union(source_li, weight_li, aggregate),
    ZSetOp::Intersect => zset_intersect(source_li, weight_li, aggregate),
    ZSetOp::Diff => zset_diff(source_li),
  };
  let mut item_li: Vec<ZItem> = acc
    .into_iter()
    .map(|(member, score)| ZItem::new(score, member))
    .collect();
  zset_item_sort(&mut item_li);
  item_li
}

fn zset_union(
  source_li: Vec<Vec<ZItem>>,
  weight_li: &[f64],
  aggregate: ZAggregate,
) -> HashMap<Vec<u8>, f64> {
  let mut acc: HashMap<Vec<u8>, f64> = HashMap::default();
  for (idx, source) in source_li.into_iter().enumerate() {
    let weight = weight_li.get(idx).copied().unwrap_or(1.0);
    for item in source {
      let value = zset_weighted(item.score, weight);
      acc
        .entry(item.member)
        .and_modify(|cur| *cur = zset_agg(aggregate, *cur, value))
        .or_insert(value);
    }
  }
  acc
}

fn zset_intersect(
  source_li: Vec<Vec<ZItem>>,
  weight_li: &[f64],
  aggregate: ZAggregate,
) -> HashMap<Vec<u8>, f64> {
  let mut iter = source_li.into_iter();
  let Some(first) = iter.next() else {
    return HashMap::default();
  };
  let first_weight = weight_li.first().copied().unwrap_or(1.0);
  let mut acc: HashMap<Vec<u8>, f64> = first
    .into_iter()
    .map(|item| (item.member, zset_weighted(item.score, first_weight)))
    .collect();
  for (offset, source) in iter.enumerate() {
    if acc.is_empty() {
      break;
    }
    let weight = weight_li.get(offset + 1).copied().unwrap_or(1.0);
    let mut next: HashMap<Vec<u8>, f64> = source
      .into_iter()
      .map(|item| (item.member, zset_weighted(item.score, weight)))
      .collect();
    acc.retain(|member, cur| match next.remove(member) {
      Some(value) => {
        *cur = zset_agg(aggregate, *cur, value);
        true
      }
      None => false,
    });
  }
  acc
}

fn zset_diff(source_li: Vec<Vec<ZItem>>) -> HashMap<Vec<u8>, f64> {
  let mut iter = source_li.into_iter();
  let Some(first) = iter.next() else {
    return HashMap::default();
  };
  let mut acc: HashMap<Vec<u8>, f64> = first
    .into_iter()
    .map(|item| (item.member, item.score))
    .collect();
  for source in iter {
    if acc.is_empty() {
      break;
    }
    for item in source {
      acc.remove(&item.member);
    }
  }
  acc
}

fn zset_weighted(score: f64, weight: f64) -> f64 {
  let value = score * weight;
  if value.is_nan() || value == 0.0 {
    0.0
  } else {
    value
  }
}

fn zset_agg(aggregate: ZAggregate, left: f64, right: f64) -> f64 {
  match aggregate {
    ZAggregate::Sum => {
      let sum = left + right;
      if sum.is_nan() || sum == 0.0 { 0.0 } else { sum }
    }
    ZAggregate::Min => {
      if right < left {
        right
      } else {
        left
      }
    }
    ZAggregate::Max => {
      if right > left {
        right
      } else {
        left
      }
    }
  }
}

fn zset_weight_check(key_cnt: usize, weight_li: &[f64]) -> Result<()> {
  if !weight_li.is_empty() && weight_li.len() != key_cnt {
    return Err(Error::BadOption);
  }
  for weight in weight_li {
    if weight.is_nan() {
      return Err(Error::BadFloat);
    }
  }
  Ok(())
}
