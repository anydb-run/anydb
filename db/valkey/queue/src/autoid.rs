//! Lock-free AutoID queue mode for hot append-contended lists.
//!
//! Promotion rewrites the list once into versioned chunks whose sequence comes
//! from an `anydb_autoid` window: every producer owns its own chunk row, so a
//! multi-core append never contends on the shared metadata key. The length is
//! the shared `AdaptiveCounter` over the same 64 shards large hashes use, read
//! once per command in `i64` form, so a write never scans the shards twice.

use std::collections::VecDeque;

use anydb_autoid::AutoIdKind;
use anydb_base::xxh3_64;
use anydb_kv::KvClient;
use anydb_valkey_store::{
  ADAPTIVE_COUNTER_SHARD_CNT, AdaptiveCounter, CounterDelta, ValkeyMeta, ValkeyType,
};
use hio::r#trait::RemoteWake;

use crate::{
  cfg::{LIST_ENC_AUTOID, LIST_LEN_MODE_SHARDED, decode_i64, queue_head_seq_key, queue_seq_key},
  chunk::{ListChunk, decode_list_chunk},
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  list::{ListSide, normalize_range},
  list_ext::{chunk_width, set_autoid_width},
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

  /// Reads positions `[begin, end)` of one AutoID list by streaming chunks.
  ///
  /// The sweep stops as soon as the requested window is complete, so a range
  /// near one boundary never materializes the rest of the list.
  pub(crate) async fn auto_read_range(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    begin: usize,
    end: usize,
  ) -> Result<Vec<Vec<u8>>> {
    let prefix = self.data_start(meta.version);
    let data_end = self.data_end(meta.version);
    let mut cursor = prefix.clone();
    let mut skip = begin;
    let mut out = Vec::new();
    while cursor.as_slice() < data_end.as_slice() {
      let pair_li = self
        .store
        .view_scan(&ctx.view(), &cursor, &data_end, AUTOID_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, raw) in pair_li {
        let chunk = decode_list_chunk(&raw)?;
        let chunk_len = chunk.item_li.len();
        cursor = row_key;
        cursor.push(0);
        if skip >= chunk_len {
          skip -= chunk_len;
          continue;
        }
        let want = end - begin - out.len();
        let take = want.min(chunk_len - skip);
        out.extend(chunk.item_li.iter().skip(skip).take(take).cloned());
        skip = 0;
        if out.len() >= end - begin {
          return Ok(out);
        }
      }
      if page_len < AUTOID_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Locates the chunk row holding one absolute position.
  ///
  /// The sweep runs from the nearer boundary and stops at the chunk that
  /// covers the target, so one random access costs at most half of the list
  /// rows instead of every chunk of the whole container.
  pub(crate) async fn auto_locate_chunk(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    index: usize,
    total: usize,
  ) -> Result<(i64, ListChunk, usize)> {
    let prefix = self.data_start(meta.version);
    let data_end = self.data_end(meta.version);
    if index < total / 2 {
      let mut cursor = prefix.clone();
      let mut rest = index;
      while cursor.as_slice() < data_end.as_slice() {
        let pair_li = self
          .store
          .view_scan(&ctx.view(), &cursor, &data_end, AUTOID_SWEEP_PAGE)
          .await?;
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
          let chunk = decode_list_chunk(&raw)?;
          let chunk_len = chunk.item_li.len();
          cursor = row_key;
          cursor.push(0);
          if rest < chunk_len {
            return Ok((seq, chunk, rest));
          }
          rest -= chunk_len;
        }
        if page_len < AUTOID_SWEEP_PAGE as usize {
          break;
        }
      }
      return Err(Error::CorruptList);
    }
    let mut cursor_back = data_end.clone();
    let mut rest = total - 1 - index;
    while cursor_back.as_slice() > prefix.as_slice() {
      let pair_li = self
        .store
        .view_scan_reverse(&ctx.view(), &prefix, &cursor_back, AUTOID_SWEEP_PAGE)
        .await?;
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
        let chunk = decode_list_chunk(&raw)?;
        let chunk_len = chunk.item_li.len();
        cursor_back = row_key;
        if rest < chunk_len {
          return Ok((seq, chunk, chunk_len - 1 - rest));
        }
        rest -= chunk_len;
      }
      if page_len < AUTOID_SWEEP_PAGE as usize {
        break;
      }
    }
    Err(Error::CorruptList)
  }

  /// Spins one element between the two ends of one AutoID list in place.
  ///
  /// The pop and the push of the same-key rotation merge their counter deltas
  /// into one write, so a shard row never observes two separate mutations of
  /// one slot inside the same transaction, and the rotation never drops the
  /// container even when it holds a single element: the length stays exactly
  /// what it was, and the metadata row only takes its shared lock.
  pub(crate) async fn auto_spin_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side_from: ListSide,
    side_to: ListSide,
  ) -> Result<Vec<u8>> {
    let mut shard_li = self.auto_shard_li(ctx, meta.version).await?;
    if AdaptiveCounter::total(&shard_li) == 0 {
      return Err(Error::CorruptList);
    }
    let mut delta = [0_i64; SHARD_CNT];
    // Pop one element off the `side_from` boundary chunk.
    let prefix = self.data_start(meta.version);
    let data_end = self.data_end(meta.version);
    let pair_li = if side_from.is_left() {
      self
        .store
        .view_scan(&ctx.view(), &prefix, &data_end, 1)
        .await?
    } else {
      self
        .store
        .view_scan_reverse(&ctx.view(), &prefix, &data_end, 1)
        .await?
    };
    let Some((row_key, raw)) = pair_li.into_iter().next() else {
      return Err(Error::CorruptList);
    };
    let seq = decode_i64(
      row_key
        .strip_prefix(prefix.as_slice())
        .ok_or(Error::CorruptList)?,
    )
    .ok_or(Error::CorruptList)?;
    let mut chunk = decode_list_chunk(&raw)?;
    let item = if side_from.is_left() {
      chunk.item_li.pop_front().ok_or(Error::CorruptList)?
    } else {
      chunk.item_li.pop_back().ok_or(Error::CorruptList)?
    };
    let slot = usize::try_from(seq.rem_euclid(SHARD_CNT as i64)).map_err(|_| Error::CorruptList)?;
    delta[slot] = delta[slot].saturating_sub(1);
    self.auto_chunk_after_pop(ctx, meta.version, seq, &chunk)?;
    // Re-append the element to the `side_to` boundary under a fresh window id.
    self.store.share_meta(key, ctx.mutation_li);
    let queue_seq = xxh3_64(key);
    let seq_key = match side_to {
      ListSide::Right => queue_seq_key(self.tenant_id(), self.phys_db(), queue_seq),
      ListSide::Left => queue_head_seq_key(self.tenant_id(), self.phys_db(), queue_seq),
    };
    let range = self
      .autoid
      .alloc_batch(
        seq_key,
        AutoIdKind::Sequence,
        1,
        self.store.now_ms(&ctx.view()),
      )
      .await?;
    let id = *range.start();
    let seq_new = match side_to {
      ListSide::Right => id,
      ListSide::Left => -id,
    };
    let chunk_new = ListChunk {
      start_off: 0,
      item_li: VecDeque::from(vec![item.clone()]),
    };
    self.list_write_chunk(ctx, meta.version, seq_new, &chunk_new)?;
    let slot_new =
      usize::try_from(seq_new.rem_euclid(SHARD_CNT as i64)).map_err(|_| Error::CorruptList)?;
    delta[slot_new] = delta[slot_new].saturating_add(1);
    // One merged counter write keeps every shard row consistent.
    self.auto_counter_apply(ctx, meta, &delta, &mut shard_li)?;
    Ok(item)
  }

  /// Trims one AutoID list to the inclusive `[start, stop]` range.
  ///
  /// Whole chunks outside the keep range are deleted and only the two boundary
  /// chunks are rewritten in place, so one trim never materializes the list and
  /// the length counter receives one merged delta write.
  pub(crate) async fn auto_trim_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    start: i64,
    stop: i64,
  ) -> Result<()> {
    let len = self.auto_len(ctx, meta).await?;
    let Some((begin, end)) = normalize_range(start, stop, len) else {
      self.store.push_drop(key, meta, ctx.mutation_li).await?;
      self.forget_append(key);
      return Ok(());
    };
    if begin == 0 && end == len {
      return Ok(());
    }
    let prefix = self.data_start(meta.version);
    let data_end = self.data_end(meta.version);
    let mut delta = [0_i64; SHARD_CNT];
    // Front pass: drop every chunk that ends before the keep range and mark
    // the first chunk that straddles its start.
    let mut head: Option<(i64, ListChunk, usize)> = None;
    let mut acc = 0_usize;
    let mut cursor = prefix.clone();
    while head.is_none() && cursor.as_slice() < data_end.as_slice() {
      let pair_li = self
        .store
        .view_scan(&ctx.view(), &cursor, &data_end, AUTOID_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      let mut stop_walk = false;
      for (row_key, raw) in pair_li {
        let seq = decode_i64(
          row_key
            .strip_prefix(prefix.as_slice())
            .ok_or(Error::CorruptList)?,
        )
        .ok_or(Error::CorruptList)?;
        let chunk = decode_list_chunk(&raw)?;
        let chunk_len = chunk.item_li.len();
        cursor = row_key;
        cursor.push(0);
        if acc + chunk_len <= begin {
          self.list_delete_chunk(ctx, meta.version, seq);
          let slot = auto_slot(seq)?;
          delta[slot] = delta[slot].saturating_sub(i64::try_from(chunk_len).unwrap_or(i64::MAX));
          acc += chunk_len;
          continue;
        }
        if acc < begin {
          head = Some((seq, chunk, acc));
        }
        stop_walk = true;
        break;
      }
      if stop_walk || page_len < AUTOID_SWEEP_PAGE as usize {
        break;
      }
    }
    // Back pass: drop every chunk that starts at or after the keep range end
    // and mark the last chunk that straddles it.
    let mut tail: Option<(i64, ListChunk, usize)> = None;
    let mut back_edge = len;
    let mut cursor_back = data_end.clone();
    while tail.is_none() && cursor_back.as_slice() > prefix.as_slice() {
      let pair_li = self
        .store
        .view_scan_reverse(&ctx.view(), &prefix, &cursor_back, AUTOID_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      let mut stop_walk = false;
      for (row_key, raw) in pair_li {
        let seq = decode_i64(
          row_key
            .strip_prefix(prefix.as_slice())
            .ok_or(Error::CorruptList)?,
        )
        .ok_or(Error::CorruptList)?;
        let chunk = decode_list_chunk(&raw)?;
        let chunk_len = chunk.item_li.len();
        cursor_back = row_key;
        let c0 = back_edge - chunk_len;
        back_edge = c0;
        if c0 >= end {
          self.list_delete_chunk(ctx, meta.version, seq);
          let slot = auto_slot(seq)?;
          delta[slot] = delta[slot].saturating_sub(i64::try_from(chunk_len).unwrap_or(i64::MAX));
          continue;
        }
        if c0 + chunk_len > end {
          tail = Some((seq, chunk, c0));
        }
        stop_walk = true;
        break;
      }
      if stop_walk || page_len < AUTOID_SWEEP_PAGE as usize {
        break;
      }
    }
    match (head, tail) {
      (Some((seq, mut chunk, acc)), Some((seq_tail, _, tail_acc))) if seq == seq_tail => {
        // One chunk straddles both boundaries, so a single rewrite keeps the
        // window and drops both sides.
        let original = chunk.item_li.len();
        let keep_len = end - begin;
        chunk.item_li.drain(..begin - acc);
        chunk.item_li.truncate(keep_len);
        let slot = auto_slot(seq)?;
        delta[slot] =
          delta[slot].saturating_sub(i64::try_from(original - keep_len).unwrap_or(i64::MAX));
        self.list_write_chunk(ctx, meta.version, seq, &chunk)?;
        let _ = tail_acc;
      }
      (head, tail) => {
        if let Some((seq, mut chunk, acc)) = head {
          let drop = begin - acc;
          chunk.item_li.drain(..drop);
          let slot = auto_slot(seq)?;
          delta[slot] = delta[slot].saturating_sub(i64::try_from(drop).unwrap_or(i64::MAX));
          self.list_write_chunk(ctx, meta.version, seq, &chunk)?;
        }
        if let Some((seq, mut chunk, c0)) = tail {
          let keep = end - c0;
          let drop = chunk.item_li.len() - keep;
          chunk.item_li.truncate(keep);
          let slot = auto_slot(seq)?;
          delta[slot] = delta[slot].saturating_sub(i64::try_from(drop).unwrap_or(i64::MAX));
          self.list_write_chunk(ctx, meta.version, seq, &chunk)?;
        }
      }
    }
    // The trim rewrites chunk rows without touching the metadata row, so the
    // row only needs its shared lock against a concurrent delete.
    self.store.share_meta(key, ctx.mutation_li);
    let mut shard_li = self.auto_shard_li(ctx, meta.version).await?;
    self.auto_counter_apply(ctx, meta, &delta, &mut shard_li)?;
    Ok(())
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
    let width = usize::try_from(chunk_width(meta)?).map_err(|_| Error::CorruptList)?;
    let group_cnt = item_li.len().div_ceil(width);
    let queue_seq = xxh3_64(key);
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
        item_li: chunk_item_li.into(),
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
      self.store.push_drop(key, meta, ctx.mutation_li).await?;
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
            out.extend(chunk.item_li.drain(split..).rev());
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
      self.store.push_drop(key, meta, ctx.mutation_li).await?;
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
    set_autoid_width(&mut meta, self.chunk())?;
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

/// Shard slot of one chunk sequence.
fn auto_slot(seq: i64) -> Result<usize> {
  usize::try_from(seq.rem_euclid(SHARD_CNT as i64)).map_err(|_| Error::CorruptList)
}
