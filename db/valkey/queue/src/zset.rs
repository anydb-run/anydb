//! Sorted-set storage backing the blocking `BZPOP*` family.
//!
//! A small sorted set stays inline in its metadata row. A larger one promotes
//! to one member row storing the score and one ordered index row keyed by the
//! order-preserving score bytes followed by the member, so `ZPOPMIN` and
//! `ZPOPMAX` are one bounded range scan instead of a full member sweep.

use core::cmp::Ordering;
use std::time::{Duration, Instant};

use anydb_kv::{KvClient, MutationEntry};
use anydb_valkey_store::{SubTag, ValkeyMeta, ValkeyType, sub_key};

use crate::{
  block::{BlockOutcome, DeadlineWait, deadline_of},
  cfg::{ZSET_ENC_EXTERNAL, ZSET_ENC_INLINE},
  engine::{TxnCtx, ValkeyQueue, View},
  error::{Error, Result},
};

/// One `(score, member)` pair of a sorted set.
pub type ZPair = (f64, Vec<u8>);

/// One sorted-set population result.
#[derive(Debug, Clone, PartialEq)]
pub struct ZSetPop {
  /// Key that produced the members.
  pub key: Vec<u8>,
  /// Popped pairs in pop order.
  pub pair_li: Vec<ZPair>,
}

/// Whether one sorted-set metadata row uses a supported encoding.
pub(crate) fn zset_check(meta: &ValkeyMeta) -> Result<()> {
  if meta.kind != ValkeyType::ZSet {
    return Err(Error::WrongType);
  }
  match meta.encoding_tag() {
    ZSET_ENC_INLINE | ZSET_ENC_EXTERNAL => Ok(()),
    _ => Err(Error::CorruptZSet),
  }
}

/// Serialized byte count of one inline sorted set.
pub(crate) fn zset_inline_len(pair_li: &[ZPair]) -> usize {
  pair_li.iter().fold(2_usize, |acc, (_score, member)| {
    acc.saturating_add(10).saturating_add(member.len())
  })
}

/// Order-preserving big-endian encoding of one finite score.
#[inline]
#[must_use]
pub fn encode_score(score: f64) -> [u8; 8] {
  let bits = score.to_bits();
  let ordered = if bits & (1_u64 << 63) != 0 {
    !bits
  } else {
    bits | (1_u64 << 63)
  };
  ordered.to_be_bytes()
}

/// Decodes a score produced by [`encode_score`].
#[inline]
#[must_use]
pub fn decode_score(raw: &[u8]) -> Option<f64> {
  let arr: [u8; 8] = raw.try_into().ok()?;
  let ordered = u64::from_be_bytes(arr);
  let bits = if ordered & (1_u64 << 63) != 0 {
    ordered & !(1_u64 << 63)
  } else {
    !ordered
  };
  Some(f64::from_bits(bits))
}

fn inline_encode(pair_li: &[ZPair]) -> Result<Vec<u8>> {
  let cnt = u16::try_from(pair_li.len()).map_err(|_| Error::BadCount)?;
  let mut out = Vec::with_capacity(zset_inline_len(pair_li));
  out.extend_from_slice(&cnt.to_be_bytes());
  for (score, member) in pair_li {
    out.extend_from_slice(&encode_score(*score));
    let len = u16::try_from(member.len()).map_err(|_| Error::BadCount)?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(member);
  }
  Ok(out)
}

fn inline_decode(raw: &[u8]) -> Result<Vec<ZPair>> {
  if raw.is_empty() {
    return Ok(Vec::new());
  }
  let mut idx = 0_usize;
  let cnt = usize::from(read_u16(raw, &mut idx)?);
  if cnt > raw.len() / 10 {
    return Err(Error::CorruptZSet);
  }
  let mut out = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let score_raw = take(raw, &mut idx, 8)?;
    let score = decode_score(score_raw).ok_or(Error::CorruptZSet)?;
    let len = usize::from(read_u16(raw, &mut idx)?);
    let member = take(raw, &mut idx, len)?.to_vec();
    out.push((score, member));
  }
  if idx != raw.len() {
    return Err(Error::CorruptZSet);
  }
  Ok(out)
}

fn read_u16(raw: &[u8], idx: &mut usize) -> Result<u16> {
  let bytes = take(raw, idx, 2)?;
  let arr: [u8; 2] = bytes.try_into().map_err(|_| Error::CorruptZSet)?;
  Ok(u16::from_be_bytes(arr))
}

fn take<'a>(raw: &'a [u8], idx: &mut usize, len: usize) -> Result<&'a [u8]> {
  let end = idx.checked_add(len).ok_or(Error::CorruptZSet)?;
  let bytes = raw.get(*idx..end).ok_or(Error::CorruptZSet)?;
  *idx = end;
  Ok(bytes)
}

fn score_order(left: &ZPair, right: &ZPair) -> Ordering {
  left
    .0
    .total_cmp(&right.0)
    .then_with(|| left.1.cmp(&right.1))
}

impl<B: KvClient + 'static> ValkeyQueue<B> {
  /// `ZADD`: adds or updates members and returns the newly added count.
  pub async fn zadd(&self, key: &[u8], pair_li: &[ZPair]) -> Result<u64> {
    let pair_li = unique_pairs(pair_li)?;
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let meta = self.zset_load_meta(&mut ctx, key).await?;
    let added = match &meta {
      None => {
        let added = u64::try_from(pair_li.len()).unwrap_or(u64::MAX);
        let mut stored_li = pair_li.clone();
        self
          .zset_store_txn(&mut ctx, key, None, &mut stored_li)
          .await?;
        added
      }
      Some(meta) => match meta.encoding_tag() {
        ZSET_ENC_INLINE => {
          let mut stored_li = inline_decode(&meta.ext_header)?;
          let added = merge_pairs(&mut stored_li, &pair_li);
          self
            .zset_store_txn(&mut ctx, key, Some(meta), &mut stored_li)
            .await?;
          added
        }
        ZSET_ENC_EXTERNAL => {
          self
            .zset_add_external(&mut ctx, key, meta, &pair_li)
            .await?
        }
        _ => return Err(Error::CorruptZSet),
      },
    };
    self.finish_txn(txn, mutation_li).await?;
    if added > 0 {
      self.dispatch_key(key, usize::try_from(added).unwrap_or(usize::MAX));
    }
    Ok(added)
  }

  /// `ZCARD`: number of live members.
  pub async fn zcard(&self, key: &[u8]) -> Result<u64> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let meta = self.zset_load_meta(&mut ctx, key).await?;
    let cnt = match &meta {
      None => 0,
      Some(meta) if meta.encoding_tag() == ZSET_ENC_INLINE => {
        inline_decode(&meta.ext_header)?.len()
      }
      Some(meta) => usize::try_from(meta.exact_len).map_err(|_| Error::CorruptZSet)?,
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(u64::try_from(cnt).unwrap_or(u64::MAX))
  }

  /// `ZPOPMIN`: removes and returns the lowest-scored members.
  pub async fn zpopmin(&self, key: &[u8], count: u64) -> Result<Vec<ZPair>> {
    self.zset_pop(key, count, true).await
  }

  /// `ZPOPMAX`: removes and returns the highest-scored members.
  pub async fn zpopmax(&self, key: &[u8], count: u64) -> Result<Vec<ZPair>> {
    self.zset_pop(key, count, false).await
  }

  /// `BZPOPMIN`: blocks until a member is available or the deadline elapses.
  pub async fn bzpopmin(
    &self,
    key_li: &[Vec<u8>],
    timeout: Option<Duration>,
  ) -> Result<Option<ZSetPop>> {
    self.zset_block_pop(key_li, true, 1, timeout).await
  }

  /// `BZPOPMAX`: blocks until a member is available or the deadline elapses.
  pub async fn bzpopmax(
    &self,
    key_li: &[Vec<u8>],
    timeout: Option<Duration>,
  ) -> Result<Option<ZSetPop>> {
    self.zset_block_pop(key_li, false, 1, timeout).await
  }

  /// `BZMPOP`: blocks on several keys and pops from the first available one.
  pub async fn bzmpop(
    &self,
    key_li: &[Vec<u8>],
    min: bool,
    count: u64,
    timeout: Option<Duration>,
  ) -> Result<Option<ZSetPop>> {
    if count == 0 {
      return Err(Error::BadOption);
    }
    self.zset_block_pop(key_li, min, count, timeout).await
  }

  async fn zset_block_pop(
    &self,
    key_li: &[Vec<u8>],
    min: bool,
    count: u64,
    timeout: Option<Duration>,
  ) -> Result<Option<ZSetPop>> {
    let deadline = deadline_of(timeout);
    loop {
      if let Some(pop) = self.zset_pop_any(key_li, min, count).await? {
        return Ok(Some(pop));
      }
      if deadline.is_some_and(|at| Instant::now() >= at) {
        return Ok(None);
      }
      let mut guard = self.register_guard(key_li);
      if let Some(pop) = self.zset_pop_any(key_li, min, count).await? {
        guard.mark_handled();
        return Ok(Some(pop));
      }
      let Some(mut rx) = guard.take_rx() else {
        guard.mark_handled();
        continue;
      };
      let outcome = match deadline {
        Some(at) => match rx.recv_with_timer(DeadlineWait::new(at)).await {
          Ok(()) => BlockOutcome::Woken,
          Err(_) => BlockOutcome::TimedOut,
        },
        None => match rx.await {
          Ok(()) => BlockOutcome::Woken,
          Err(_) => BlockOutcome::Closed,
        },
      };
      match outcome {
        BlockOutcome::Woken => guard.mark_handled(),
        BlockOutcome::TimedOut | BlockOutcome::Closed => return Ok(None),
      }
    }
  }

  async fn zset_pop_any(
    &self,
    key_li: &[Vec<u8>],
    min: bool,
    count: u64,
  ) -> Result<Option<ZSetPop>> {
    for key in key_li {
      let pair_li = self.zset_pop(key, count, min).await?;
      if !pair_li.is_empty() {
        return Ok(Some(ZSetPop {
          key: key.clone(),
          pair_li,
        }));
      }
    }
    Ok(None)
  }

  async fn zset_load_meta(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    key: &[u8],
  ) -> Result<Option<ValkeyMeta>> {
    let (mut meta_li, expired_li) = self.load_meta_view(ctx.view, &[key.to_vec()]).await?;
    self.drop_expired(&expired_li, ctx.mutation_li)?;
    let meta = meta_li.pop().flatten();
    if let Some(meta) = &meta {
      zset_check(meta)?;
    }
    Ok(meta)
  }

  async fn zset_add_external(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    pair_li: &[ZPair],
  ) -> Result<u64> {
    let member_key_li: Vec<Vec<u8>> = pair_li
      .iter()
      .map(|(_score, member)| self.zset_member_key(meta.version, member))
      .collect();
    let old_li = self.view_get_li(ctx.view, member_key_li).await?;
    let mut added = 0_u64;
    for ((score, member), old_raw) in pair_li.iter().zip(old_li) {
      let old_score = old_raw.as_deref().and_then(decode_score);
      ctx.mutation_li.push(MutationEntry::put(
        &self.zset_member_key(meta.version, member),
        &encode_score(*score),
      ));
      ctx.mutation_li.push(MutationEntry::put(
        &self.zset_index_key(meta.version, *score, member),
        &[],
      ));
      if let Some(old_score) = old_score {
        if old_score.to_bits() != score.to_bits() {
          ctx
            .mutation_li
            .push(MutationEntry::delete(&self.zset_index_key(
              meta.version,
              old_score,
              member,
            )));
        }
      } else {
        added += 1;
      }
    }
    let mut next = meta.clone();
    next.exact_len = next
      .exact_len
      .saturating_add(i64::try_from(added).map_err(|_| Error::BadCount)?);
    self.push_meta(key, &next, ctx.mutation_li)?;
    Ok(added)
  }

  async fn zset_pop(&self, key: &[u8], count: u64, min: bool) -> Result<Vec<ZPair>> {
    if count == 0 {
      return Ok(Vec::new());
    }
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.zset_load_meta(&mut ctx, key).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    };
    let out = match meta.encoding_tag() {
      ZSET_ENC_INLINE => {
        let mut pair_li = inline_decode(&meta.ext_header)?;
        pair_li.sort_by(score_order);
        let take = usize::try_from(count)
          .unwrap_or(usize::MAX)
          .min(pair_li.len());
        if min {
          let out = pair_li.drain(..take).collect::<Vec<_>>();
          self
            .zset_store_txn(&mut ctx, key, Some(&meta), &mut pair_li)
            .await?;
          out
        } else {
          let split = pair_li.len() - take;
          let mut out = pair_li.split_off(split);
          out.reverse();
          self
            .zset_store_txn(&mut ctx, key, Some(&meta), &mut pair_li)
            .await?;
          out
        }
      }
      ZSET_ENC_EXTERNAL => {
        self
          .zset_pop_external(&mut ctx, key, &meta, count, min)
          .await?
      }
      _ => return Err(Error::CorruptZSet),
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  async fn zset_pop_external(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    count: u64,
    min: bool,
  ) -> Result<Vec<ZPair>> {
    let begin = self.index_start(meta.version);
    let end = self.index_end(meta.version);
    let limit = u32::try_from(count).unwrap_or(u32::MAX);
    let pair_li = if min {
      self.view_scan(ctx.view, &begin, &end, limit).await?
    } else {
      self
        .view_scan_reverse(ctx.view, &begin, &end, limit)
        .await?
    };
    let prefix_len = begin.len();
    let mut out = Vec::with_capacity(pair_li.len());
    for (index_key, _) in &pair_li {
      let payload = index_key.get(prefix_len..).ok_or(Error::CorruptZSet)?;
      let score =
        decode_score(payload.get(..8).ok_or(Error::CorruptZSet)?).ok_or(Error::CorruptZSet)?;
      let member = payload.get(8..).ok_or(Error::CorruptZSet)?.to_vec();
      ctx.mutation_li.push(MutationEntry::delete(index_key));
      ctx.mutation_li.push(MutationEntry::delete(
        &self.zset_member_key(meta.version, &member),
      ));
      out.push((score, member));
    }
    let left = meta
      .exact_len
      .saturating_sub(i64::try_from(out.len()).map_err(|_| Error::CorruptZSet)?);
    if left <= 0 {
      self.push_drop(key, meta, ctx.mutation_li)?;
    } else {
      let mut next = meta.clone();
      next.exact_len = left;
      self.push_meta(key, &next, ctx.mutation_li)?;
    }
    Ok(out)
  }

  async fn zset_store_txn(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    key: &[u8],
    old: Option<&ValkeyMeta>,
    pair_li: &mut [ZPair],
  ) -> Result<()> {
    pair_li.sort_by(score_order);
    let len = pair_li.len();
    if len == 0 {
      if let Some(old) = old {
        self.push_drop(key, old, ctx.mutation_li)?;
      }
      return Ok(());
    }
    let expire_at_ms = old.map_or(0, |meta| meta.expire_at_ms);
    let inline = len <= usize::try_from(self.chunk()).unwrap_or(0)
      && zset_inline_len(pair_li) <= self.cfg.inline_max_bytes;
    if inline && old.is_none_or(|meta| meta.encoding_tag() == ZSET_ENC_INLINE) {
      let ext_header = inline_encode(pair_li)?;
      match old {
        Some(meta) => {
          let mut next = meta.clone();
          next.kind = ValkeyType::ZSet;
          next.encoding = ZSET_ENC_INLINE;
          next.len_mode = 0;
          next.exact_len = i64::try_from(len).map_err(|_| Error::BadCount)?;
          next.ext_header = ext_header;
          self.push_meta(key, &next, ctx.mutation_li)?;
        }
        None => {
          let version = self.next_version(None).await?;
          let mut meta = ValkeyMeta::new(ValkeyType::ZSet, version);
          meta.expire_at_ms = expire_at_ms;
          meta.encoding = ZSET_ENC_INLINE;
          meta.exact_len = i64::try_from(len).map_err(|_| Error::BadCount)?;
          meta.ext_header = ext_header;
          self.push_meta(key, &meta, ctx.mutation_li)?;
        }
      }
      return Ok(());
    }
    let version = self.next_version(old).await?;
    for (score, member) in pair_li.iter() {
      ctx.mutation_li.push(MutationEntry::put(
        &self.zset_member_key(version, member),
        &encode_score(*score),
      ));
      ctx.mutation_li.push(MutationEntry::put(
        &self.zset_index_key(version, *score, member),
        &[],
      ));
    }
    let mut meta = ValkeyMeta::new(ValkeyType::ZSet, version);
    meta.expire_at_ms = expire_at_ms;
    meta.encoding = ZSET_ENC_EXTERNAL;
    meta.exact_len = i64::try_from(len).map_err(|_| Error::BadCount)?;
    self.push_meta(key, &meta, ctx.mutation_li)?;
    if let Some(old) = old {
      self.push_gc(old, ctx.mutation_li)?;
    }
    Ok(())
  }

  fn zset_member_key(&self, version: u64, member: &[u8]) -> Vec<u8> {
    sub_key(self.tenant_id, self.db_id, version, SubTag::Data, member)
  }

  fn zset_index_key(&self, version: u64, score: f64, member: &[u8]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(8 + member.len());
    payload.extend_from_slice(&encode_score(score));
    payload.extend_from_slice(member);
    sub_key(self.tenant_id, self.db_id, version, SubTag::Index, &payload)
  }
}

fn unique_pairs(pair_li: &[ZPair]) -> Result<Vec<ZPair>> {
  let mut out: Vec<ZPair> = Vec::with_capacity(pair_li.len());
  for (score, member) in pair_li {
    if score.is_nan() {
      return Err(Error::BadOption);
    }
    if let Some(slot) = out.iter_mut().find(|(_, existing)| existing == member) {
      slot.0 = *score;
    } else {
      out.push((*score, member.clone()));
    }
  }
  Ok(out)
}

fn merge_pairs(stored_li: &mut Vec<ZPair>, pair_li: &[ZPair]) -> u64 {
  let mut added = 0_u64;
  for (score, member) in pair_li {
    match stored_li
      .iter_mut()
      .find(|(_, existing)| existing == member)
    {
      Some(slot) => slot.0 = *score,
      None => {
        stored_li.push((*score, member.clone()));
        added += 1;
      }
    }
  }
  added
}
