//! Lock-free AutoID queue mode for hot append-contended lists.
//!
//! Promotion rewrites the list once into versioned chunks whose sequence comes
//! from an `anydb_autoid` window: every producer owns its own chunk row, so a
//! multi-core append never contends on the shared metadata key. The length
//! lives in the same 64 counter shards used by large hashes, and a consumer
//! scans the ascending data range so head, tail and interior chunks keep their
//! logical order.

use anydb_autoid::AutoIdKind;
use anydb_kv::{KvClient, MutationEntry};
use anydb_valkey_store::{COUNTER_SHARD_CNT, ValkeyMeta, ValkeyType, key_hash8};

use crate::{
  cfg::{LIST_ENC_AUTOID, LIST_LEN_MODE_SHARDED, decode_i64, queue_head_seq_key, queue_seq_key},
  chunk::{ListChunk, decode_list_chunk},
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  list::ListSide,
};

/// Rows read by one page of an AutoID chunk sweep.
const AUTOID_SWEEP_PAGE: u32 = 1_024;
/// Number of length counter shards as a `usize`.
const SHARD_CNT: usize = COUNTER_SHARD_CNT as usize;

impl<B: KvClient + 'static> ValkeyQueue<B> {
  /// Sums the 64 length counter shards of one AutoID list.
  pub(crate) async fn auto_len(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    meta: &ValkeyMeta,
  ) -> Result<usize> {
    let value_li = self.auto_counter_li(ctx, meta.version).await?;
    Ok(
      usize::try_from(
        value_li
          .iter()
          .fold(0_u64, |acc, value| acc.saturating_add(*value)),
      )
      .unwrap_or(usize::MAX),
    )
  }

  /// Reads every live chunk of one AutoID list in logical order.
  pub(crate) async fn auto_read_all(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    meta: &ValkeyMeta,
  ) -> Result<Vec<Vec<u8>>> {
    let pair_li = self.auto_scan(ctx, meta.version).await?;
    let mut out = Vec::new();
    for (_seq, raw) in pair_li {
      let chunk = decode_list_chunk(&raw)?;
      out.extend(chunk.item_li);
    }
    Ok(out)
  }

  /// Appends or prepends a batch under one reserved AutoID window.
  pub(crate) async fn auto_push_txn(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side: ListSide,
    item_li: &[Vec<u8>],
  ) -> Result<usize> {
    if item_li.is_empty() {
      return self.auto_len(ctx, meta).await;
    }
    let meta_key = self.meta_key_of(key);
    if !ctx.mutation_li.iter().any(|entry| entry.key == meta_key) {
      // A shared lock lets concurrent appends commit together while an empty
      // pop deleting the metadata row still conflicts with every in-flight
      // append instead of dropping chunks of a replaced version.
      ctx.mutation_li.push(MutationEntry::shared_lock(&meta_key));
    }
    let width = usize::try_from(self.chunk()).map_err(|_| Error::CorruptList)?;
    let group_cnt = item_li.len().div_ceil(width);
    let queue_seq = u64::from_be_bytes(key_hash8(key));
    let seq_key = match side {
      ListSide::Right => queue_seq_key(self.tenant_id, self.db_id, queue_seq),
      ListSide::Left => queue_head_seq_key(self.tenant_id, self.db_id, queue_seq),
    };
    let range = self
      .autoid
      .alloc_batch(
        seq_key,
        AutoIdKind::Sequence,
        u64::try_from(group_cnt).map_err(|_| Error::BadCount)?,
        self.now_ms(ctx.view),
      )
      .await?;
    let start = *range.start();
    let total_before = self.auto_len(ctx, meta).await?;
    let mut delta = [0_i64; SHARD_CNT];
    for (idx, group) in item_li.chunks(width).enumerate() {
      let id = start
        .checked_add(i64::try_from(idx).map_err(|_| Error::BadCount)?)
        .ok_or(Error::BadCount)?;
      let seq = match side {
        ListSide::Right => id,
        ListSide::Left => -id,
      };
      let chunk_item_li = match side {
        ListSide::Right => group.to_vec(),
        ListSide::Left => group.iter().rev().cloned().collect(),
      };
      let chunk = ListChunk {
        start_off: 0,
        item_li: chunk_item_li,
      };
      self.list_write_chunk(ctx, meta.version, seq, &chunk)?;
      let slot =
        usize::try_from(seq.rem_euclid(SHARD_CNT as i64)).map_err(|_| Error::CorruptList)?;
      delta[slot] =
        delta[slot].saturating_add(i64::try_from(group.len()).map_err(|_| Error::BadCount)?);
    }
    self.auto_counter_apply(ctx, meta.version, &delta).await?;
    Ok(total_before.saturating_add(item_li.len()))
  }

  /// Pops up to `count` elements from one side of an AutoID list.
  pub(crate) async fn auto_pop_txn(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side: ListSide,
    count: usize,
  ) -> Result<Vec<Vec<u8>>> {
    let pair_li = self.auto_scan(ctx, meta.version).await?;
    let mut chunk_li = Vec::with_capacity(pair_li.len());
    for (seq, raw) in pair_li {
      chunk_li.push((seq, decode_list_chunk(&raw)?));
    }
    let total_before = self.auto_len(ctx, meta).await?;
    if total_before == 0 {
      self.push_drop(key, meta, ctx.mutation_li)?;
      return Ok(Vec::new());
    }
    let mut delta = [0_i64; SHARD_CNT];
    let mut out = Vec::new();
    match side {
      ListSide::Left => {
        for (seq, chunk) in &mut chunk_li {
          if out.len() >= count {
            break;
          }
          let take = (count - out.len()).min(chunk.item_li.len());
          if take == 0 {
            continue;
          }
          out.extend(chunk.item_li.drain(..take));
          let slot =
            usize::try_from(seq.rem_euclid(SHARD_CNT as i64)).map_err(|_| Error::CorruptList)?;
          delta[slot] =
            delta[slot].saturating_sub(i64::try_from(take).map_err(|_| Error::CorruptList)?);
          if chunk.item_li.is_empty() {
            self.list_delete_chunk(ctx, meta.version, *seq);
          } else {
            self.list_write_chunk(ctx, meta.version, *seq, chunk)?;
          }
        }
      }
      ListSide::Right => {
        for (seq, chunk) in &mut chunk_li.iter_mut().rev() {
          if out.len() >= count {
            break;
          }
          let take = (count - out.len()).min(chunk.item_li.len());
          if take == 0 {
            continue;
          }
          let split = chunk.item_li.len() - take;
          let mut popped = chunk.item_li.split_off(split);
          popped.reverse();
          out.extend(popped);
          let slot =
            usize::try_from(seq.rem_euclid(SHARD_CNT as i64)).map_err(|_| Error::CorruptList)?;
          delta[slot] =
            delta[slot].saturating_sub(i64::try_from(take).map_err(|_| Error::CorruptList)?);
          if chunk.item_li.is_empty() {
            self.list_delete_chunk(ctx, meta.version, *seq);
          } else {
            self.list_write_chunk(ctx, meta.version, *seq, chunk)?;
          }
        }
      }
    }
    self.auto_counter_apply(ctx, meta.version, &delta).await?;
    if !out.is_empty() && out.len() < total_before {
      // A partial pop rewrites chunk and counter rows without touching the
      // metadata row, so it must share-lock it against a concurrent DEL,
      // EXPIRE, LTRIM, LREM or LMOVE. An emptying pop replaces this same key
      // with an exclusive delete through `push_drop` instead.
      self.share_meta(key, ctx.mutation_li);
    }
    if out.len() >= total_before {
      self.push_drop(key, meta, ctx.mutation_li)?;
    }
    Ok(out)
  }

  /// Rewrites one list into AutoID mode under a fresh version.
  pub(crate) async fn auto_promote_txn(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    key: &[u8],
    old: &ValkeyMeta,
    item_li: &[Vec<u8>],
  ) -> Result<()> {
    let version = self.next_version(Some(old)).await?;
    let mut meta = ValkeyMeta::new(ValkeyType::List, version);
    meta.expire_at_ms = old.expire_at_ms;
    meta.encoding = LIST_ENC_AUTOID;
    meta.len_mode = LIST_LEN_MODE_SHARDED;
    meta.exact_len = -1;
    meta.ext_header.clear();
    self.push_meta(key, &meta, ctx.mutation_li)?;
    self.push_gc(old, ctx.mutation_li)?;
    self
      .auto_push_txn(ctx, key, &meta, ListSide::Right, item_li)
      .await?;
    self.forget_append(key);
    Ok(())
  }

  /// Reads all 64 counter shards of one version.
  async fn auto_counter_li(&self, ctx: &mut TxnCtx<'_, '_, B>, version: u64) -> Result<Vec<u64>> {
    let key_li: Vec<Vec<u8>> = (0..SHARD_CNT)
      .map(|slot| self.counter_key(version, u8::try_from(slot).unwrap_or(0)))
      .collect();
    let value_li = self.view_get_li(ctx.view, key_li).await?;
    let mut out = Vec::with_capacity(SHARD_CNT);
    for raw in value_li {
      out.push(match raw {
        Some(raw) => decode_counter(&raw)?,
        None => 0,
      });
    }
    Ok(out)
  }

  /// Applies signed shard deltas and rewrites the touched counter rows.
  async fn auto_counter_apply(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    delta: &[i64; SHARD_CNT],
  ) -> Result<()> {
    let value_li = self.auto_counter_li(ctx, version).await?;
    for (slot, cur) in value_li.into_iter().enumerate() {
      let next = shift_counter(cur, delta[slot]);
      if next == cur {
        continue;
      }
      let key = self.counter_key(version, u8::try_from(slot).unwrap_or(0));
      ctx
        .mutation_li
        .push(MutationEntry::put(&key, &next.to_be_bytes()));
    }
    Ok(())
  }

  /// Scans every data row of one AutoID version in key order.
  async fn auto_scan(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
  ) -> Result<Vec<(i64, Vec<u8>)>> {
    let prefix = self.data_start(version);
    let end = self.data_end(version);
    let mut cursor = prefix.clone();
    let mut out = Vec::new();
    loop {
      let pair_li = self
        .view_scan(ctx.view, &cursor, &end, AUTOID_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (key, value) in pair_li {
        let payload = key
          .strip_prefix(prefix.as_slice())
          .ok_or(Error::CorruptList)?;
        let seq = decode_i64(payload).ok_or(Error::CorruptList)?;
        cursor = key;
        cursor.push(0);
        out.push((seq, value));
      }
      if page_len < AUTOID_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }
}

fn decode_counter(raw: &[u8]) -> Result<u64> {
  let arr: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptList)?;
  Ok(u64::from_be_bytes(arr))
}

fn shift_counter(cur: u64, delta: i64) -> u64 {
  if delta >= 0 {
    cur.saturating_add(u64::try_from(delta).unwrap_or(u64::MAX))
  } else {
    cur.saturating_sub(delta.unsigned_abs())
  }
}
