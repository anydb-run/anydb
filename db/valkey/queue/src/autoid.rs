//! Lock-free AutoID queue mode for hot append-contended lists.
//!
//! Promotion rewrites the list once into versioned chunks whose sequence comes
//! from an `anydb_autoid` window: every producer owns its own chunk row, so a
//! multi-core append never contends on the shared metadata key. The length is
//! the shared `AdaptiveCounter` over the same 64 shards large hashes use, read
//! once per command in `i64` form, so a write never scans the shards twice.

use anydb_autoid::AutoIdKind;
use anydb_kv::KvClient;
use anydb_valkey_store::{
  ADAPTIVE_COUNTER_SHARD_CNT, AdaptiveCounter, CounterDelta, ValkeyMeta, ValkeyType, key_hash8,
};
use hio::r#trait::RemoteWake;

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
const SHARD_CNT: usize = ADAPTIVE_COUNTER_SHARD_CNT as usize;

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Sums the adaptive counter of one AutoID list.
  pub(crate) async fn auto_len(&self, ctx: &mut TxnCtx<'_, B>, meta: &ValkeyMeta) -> Result<usize> {
    let counter = AdaptiveCounter::from_meta(meta);
    if !counter.sharded() {
      return usize::try_from(counter.len()).map_err(|_| Error::CorruptList);
    }
    let shard_li = self.auto_shard_li(ctx, meta.version).await?;
    usize::try_from(AdaptiveCounter::total(&shard_li)).map_err(|_| Error::CorruptList)
  }

  /// Reads every live chunk of one AutoID list in logical order.
  pub(crate) async fn auto_read_all(
    &self,
    ctx: &mut TxnCtx<'_, B>,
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
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side: ListSide,
    item_li: &[Vec<u8>],
  ) -> Result<usize> {
    if item_li.is_empty() {
      return self.auto_len(ctx, meta).await;
    }
    // A shared lock lets concurrent appends commit together while an empty pop
    // deleting the metadata row still conflicts with every in-flight append.
    self.store.share_meta(key, ctx.mutation_li);
    let width = usize::try_from(self.chunk()).map_err(|_| Error::CorruptList)?;
    let group_cnt = item_li.len().div_ceil(width);
    let queue_seq = u64::from_be_bytes(key_hash8(key));
    let seq_key = match side {
      ListSide::Right => queue_seq_key(self.tenant_id(), self.phys_db(), queue_seq),
      ListSide::Left => queue_head_seq_key(self.tenant_id(), self.phys_db(), queue_seq),
    };
    let range = self
      .autoid
      .alloc_batch(
        seq_key,
        AutoIdKind::Sequence,
        u64::try_from(group_cnt).map_err(|_| Error::BadCount)?,
        self.store.now_ms(&ctx.view()),
      )
      .await?;
    let mut shard_li = self.auto_shard_li(ctx, meta.version).await?;
    let total_before = AdaptiveCounter::total(&shard_li);
    let start = *range.start();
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
    self.auto_counter_apply(ctx, meta, &delta, &mut shard_li)?;
    Ok(
      usize::try_from(total_before)
        .map_err(|_| Error::CorruptList)?
        .saturating_add(item_li.len()),
    )
  }

  /// Pops up to `count` elements from one side of an AutoID list.
  ///
  /// Only the boundary chunks needed to satisfy `count` are read: a forward
  /// sweep from the head or a reverse sweep from the tail stops as soon as the
  /// requested elements are collected, so one pop never materializes the list.
  pub(crate) async fn auto_pop_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side: ListSide,
    count: usize,
  ) -> Result<Vec<Vec<u8>>> {
    let mut shard_li = self.auto_shard_li(ctx, meta.version).await?;
    let total_before =
      usize::try_from(AdaptiveCounter::total(&shard_li)).map_err(|_| Error::CorruptList)?;
    if total_before == 0 {
      self.store.push_drop(key, meta, ctx.mutation_li)?;
      self.forget_append(key);
      return Ok(Vec::new());
    }
    if count == 0 {
      return Ok(Vec::new());
    }
    let prefix = self.data_start(meta.version);
    let end = self.data_end(meta.version);
    let mut cursor_front = prefix.clone();
    let mut cursor_back = end.clone();
    let mut delta = [0_i64; SHARD_CNT];
    let mut out = Vec::new();
    while out.len() < count {
      // Only the boundary chunks needed to satisfy the remaining count are
      // read, so a single pop never pulls a full sweep page.
      let limit = (count - out.len()).min(AUTOID_SWEEP_PAGE as usize);
      let page = u32::try_from(limit).map_err(|_| Error::BadCount)?;
      let pair_li = match side {
        ListSide::Left => {
          self
            .store
            .view_scan(&ctx.view(), &cursor_front, &end, page)
            .await?
        }
        ListSide::Right => {
          self
            .store
            .view_scan_reverse(&ctx.view(), &prefix, &cursor_back, page)
            .await?
        }
      };
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, raw) in pair_li {
        let seq = decode_i64(
          row_key
            .strip_prefix(prefix.as_slice())
            .ok_or(Error::CorruptList)?,
        )
        .ok_or(Error::CorruptList)?;
        match side {
          ListSide::Left => {
            cursor_front = row_key;
            cursor_front.push(0);
          }
          ListSide::Right => cursor_back = row_key,
        }
        let mut chunk = decode_list_chunk(&raw)?;
        let take = (count - out.len()).min(chunk.item_li.len());
        if take == 0 {
          continue;
        }
        match side {
          ListSide::Left => out.extend(chunk.item_li.drain(..take)),
          ListSide::Right => {
            let split = chunk.item_li.len() - take;
            let mut popped = chunk.item_li.split_off(split);
            popped.reverse();
            out.extend(popped);
          }
        }
        let slot =
          usize::try_from(seq.rem_euclid(SHARD_CNT as i64)).map_err(|_| Error::CorruptList)?;
        delta[slot] =
          delta[slot].saturating_sub(i64::try_from(take).map_err(|_| Error::CorruptList)?);
        self.auto_chunk_after_pop(ctx, meta.version, seq, &chunk)?;
        if out.len() >= count {
          break;
        }
      }
      if page_len < limit {
        break;
      }
    }
    self.auto_counter_apply(ctx, meta, &delta, &mut shard_li)?;
    if !out.is_empty() && out.len() < total_before {
      // A partial pop rewrites chunk and counter rows without touching the
      // metadata row, so it must share-lock it against a concurrent DEL,
      // EXPIRE, LTRIM, LREM or LMOVE. An emptying pop replaces this same key
      // with an exclusive delete through `push_drop` instead.
      self.store.share_meta(key, ctx.mutation_li);
    }
    if out.len() >= total_before {
      self.store.push_drop(key, meta, ctx.mutation_li)?;
      self.forget_append(key);
    }
    Ok(out)
  }

  /// Reads the element at one boundary of an AutoID list.
  pub(crate) async fn auto_peek_one(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    side: ListSide,
  ) -> Result<Option<Vec<u8>>> {
    let begin = self.data_start(meta.version);
    let end = self.data_end(meta.version);
    let pair_li = if side.is_left() {
      self.store.view_scan(&ctx.view(), &begin, &end, 1).await?
    } else {
      self
        .store
        .view_scan_reverse(&ctx.view(), &begin, &end, 1)
        .await?
    };
    let Some((_, raw)) = pair_li.into_iter().next() else {
      return Ok(None);
    };
    let chunk = decode_list_chunk(&raw)?;
    Ok(if side.is_left() {
      chunk.item_li.into_iter().next()
    } else {
      chunk.item_li.into_iter().next_back()
    })
  }

  /// Rewrites one list into AutoID mode under a fresh version.
  pub(crate) async fn auto_promote_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    old: &ValkeyMeta,
    item_li: &[Vec<u8>],
  ) -> Result<()> {
    let version = self.alloc_version(ctx, Some(old)).await?;
    let mut meta = ValkeyMeta::new(ValkeyType::List, version);
    meta.expire_at_ms = old.expire_at_ms;
    meta.encoding = LIST_ENC_AUTOID;
    meta.len_mode = LIST_LEN_MODE_SHARDED;
    meta.exact_len = -1;
    meta.ext_header.clear();
    self.store.push_meta(key, &meta, ctx.mutation_li)?;
    self.push_version_gc(old, self.gc_ms(ctx), ctx.mutation_li)?;
    self
      .auto_push_txn(ctx, key, &meta, ListSide::Right, item_li)
      .await?;
    self.forget_append(key);
    Ok(())
  }

  /// Reads all 64 counter shards of one version in `i64` form.
  async fn auto_shard_li(&self, ctx: &mut TxnCtx<'_, B>, version: u64) -> Result<Vec<i64>> {
    let key_li: Vec<Vec<u8>> = (0..SHARD_CNT)
      .map(|slot| self.counter_key(version, slot as u8))
      .collect();
    let value_li = self.store.view_get_li(&ctx.view(), key_li).await?;
    let mut out = Vec::with_capacity(SHARD_CNT);
    for raw in value_li {
      out.push(match raw {
        Some(raw) => CounterDelta::decode(&raw)?,
        None => 0,
      });
    }
    Ok(out)
  }

  /// Applies signed shard deltas onto one shard snapshot already read.
  fn auto_counter_apply(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    delta: &[i64; SHARD_CNT],
    shard_li: &mut [i64],
  ) -> Result<()> {
    let mut counter = AdaptiveCounter::from_meta(meta);
    for (slot, delta) in delta.iter().enumerate() {
      if *delta == 0 {
        continue;
      }
      let plan = counter.apply_slot(slot as u8, *delta)?;
      counter.push_mutation_li(
        (self.tenant_id(), self.phys_db(), meta.version),
        plan,
        shard_li,
        ctx.mutation_li,
      );
    }
    Ok(())
  }

  /// Deletes an emptied chunk or rewrites the surviving prefix.
  fn auto_chunk_after_pop(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    seq: i64,
    chunk: &ListChunk,
  ) -> Result<()> {
    if chunk.item_li.is_empty() {
      self.list_delete_chunk(ctx, version, seq);
      Ok(())
    } else {
      self.list_write_chunk(ctx, version, seq, chunk)
    }
  }

  /// Scans every data row of one AutoID version in key order.
  async fn auto_scan(&self, ctx: &mut TxnCtx<'_, B>, version: u64) -> Result<Vec<(i64, Vec<u8>)>> {
    let prefix = self.data_start(version);
    let end = self.data_end(version);
    let mut cursor = prefix.clone();
    let mut out = Vec::new();
    loop {
      let pair_li = self
        .store
        .view_scan(&ctx.view(), &cursor, &end, AUTOID_SWEEP_PAGE)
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
