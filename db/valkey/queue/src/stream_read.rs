//! `XREAD` and `XREADGROUP` with zero-poll blocking wake-ups.
//!
//! A blocked reader registers one waiter on every requested key, rechecks once
//! to close the lost-wake window, then awaits the one-shot wake raced against
//! its absolute deadline. Producers wake the owner core through the shared key
//! inbox, so an idle stream never polls.

use std::time::Instant;

use anydb_kv::KvClient;
use ihash::{HashMap, HashMapExt};

use crate::{
  block::{BlockOutcome, await_wake, deadline_of},
  engine::{TxnCtx, ValkeyQueue, View},
  error::{Error, Result},
  stream::{
    GroupReadId, PendingMeta, StreamEntry, StreamId, StreamRead, StreamReadId, XReadCfg,
    XReadGroupCfg, add_consumer_delta, check_count,
  },
  stream_group_store::{GroupRef, shift_count},
  stream_meta::STREAM_SWEEP_PAGE,
};

/// Borrowed group and consumer pair of one group read.
#[derive(Clone, Copy)]
struct ConsumerRef<'a> {
  /// Group name.
  group: &'a [u8],
  /// Consumer name.
  consumer: &'a [u8],
}

impl<B: KvClient + 'static> ValkeyQueue<B> {
  /// `XREAD`: reads entries strictly after one identifier per key.
  ///
  /// The `$` sentinel resolves to the current stream tail exactly once, before
  /// any blocking registration, so an append that lands after the command
  /// starts is never skipped by a later re-resolution.
  pub async fn xread(
    &self,
    key_li: &[Vec<u8>],
    read_id_li: &[StreamReadId],
    cfg: &XReadCfg,
  ) -> Result<Option<Vec<StreamRead>>> {
    if key_li.is_empty() || key_li.len() != read_id_li.len() {
      return Err(Error::BadOption);
    }
    let count = check_count(cfg.count, self.cfg.max_item_cnt)?;
    if count == 0 {
      return Ok(None);
    }
    let mut last_id_li = Vec::with_capacity(read_id_li.len());
    for (key, read_id) in key_li.iter().zip(read_id_li) {
      last_id_li.push(match read_id {
        StreamReadId::Id(id) => *id,
        StreamReadId::Last => self.stream_tail_id(key).await?,
      });
    }
    let blocking = cfg.block.is_some();
    let deadline = deadline_of(cfg.block);
    loop {
      if let Some(read_li) = self.stream_read_any(key_li, &last_id_li, count).await? {
        return Ok(Some(read_li));
      }
      if !blocking || deadline.is_some_and(|at| Instant::now() >= at) {
        return Ok(None);
      }
      let mut guard = self.register_guard(key_li);
      if let Some(read_li) = self.stream_read_any(key_li, &last_id_li, count).await? {
        guard.mark_handled();
        return Ok(Some(read_li));
      }
      let Some(mut rx) = guard.take_rx() else {
        guard.mark_handled();
        continue;
      };
      match await_wake(&mut rx, deadline).await {
        BlockOutcome::Woken => guard.mark_handled(),
        BlockOutcome::TimedOut | BlockOutcome::Closed => return Ok(None),
      }
    }
  }

  /// Resolves the `$` sentinel to one stream tail in its own snapshot.
  async fn stream_tail_id(&self, key: &[u8]) -> Result<StreamId> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let last_id = match self.stream_load_meta(&mut ctx, key).await? {
      Some(meta) => self.stream_state(&meta)?.last_id,
      None => StreamId::ZERO,
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(last_id)
  }

  /// `XREADGROUP`: delivers new entries or one consumer pending history.
  pub async fn xreadgroup(
    &self,
    group: &[u8],
    consumer: &[u8],
    key_li: &[Vec<u8>],
    id_li: &[GroupReadId],
    cfg: &XReadGroupCfg,
  ) -> Result<Option<Vec<StreamRead>>> {
    if key_li.is_empty() || key_li.len() != id_li.len() {
      return Err(Error::BadOption);
    }
    let count = check_count(cfg.count, self.cfg.max_item_cnt)?;
    if count == 0 {
      return Ok(None);
    }
    let blocking = cfg.block.is_some() && id_li.iter().all(|id| matches!(id, GroupReadId::New));
    let deadline = deadline_of(cfg.block);
    loop {
      let consumer_ref = ConsumerRef { group, consumer };
      if let Some(read_li) = self
        .stream_group_read_any(consumer_ref, key_li, id_li, count, cfg.noack)
        .await?
      {
        return Ok(Some(read_li));
      }
      if !blocking || deadline.is_some_and(|at| Instant::now() >= at) {
        return Ok(None);
      }
      let mut guard = self.register_guard(key_li);
      if let Some(read_li) = self
        .stream_group_read_any(consumer_ref, key_li, id_li, count, cfg.noack)
        .await?
      {
        guard.mark_handled();
        return Ok(Some(read_li));
      }
      let Some(mut rx) = guard.take_rx() else {
        guard.mark_handled();
        continue;
      };
      match await_wake(&mut rx, deadline).await {
        BlockOutcome::Woken => guard.mark_handled(),
        BlockOutcome::TimedOut | BlockOutcome::Closed => return Ok(None),
      }
    }
  }

  async fn stream_read_any(
    &self,
    key_li: &[Vec<u8>],
    last_id_li: &[StreamId],
    count: usize,
  ) -> Result<Option<Vec<StreamRead>>> {
    let mut out = Vec::new();
    for (key, last_id) in key_li.iter().zip(last_id_li) {
      let txn = self.begin_txn().await?;
      let view = View(&txn);
      let mut mutation_li = Vec::new();
      let mut ctx = TxnCtx::new(&view, &mut mutation_li);
      let entry_li = match self.stream_load_meta(&mut ctx, key).await? {
        Some(meta) => {
          self
            .stream_read_after(&mut ctx, &meta, *last_id, count)
            .await?
        }
        None => Vec::new(),
      };
      self.finish_txn(txn, mutation_li).await?;
      if !entry_li.is_empty() {
        out.push(StreamRead {
          key: key.clone(),
          entry_li,
        });
      }
    }
    Ok(if out.is_empty() { None } else { Some(out) })
  }

  async fn stream_group_read_any(
    &self,
    consumer_ref: ConsumerRef<'_>,
    key_li: &[Vec<u8>],
    id_li: &[GroupReadId],
    count: usize,
    noack: bool,
  ) -> Result<Option<Vec<StreamRead>>> {
    let mut out = Vec::new();
    for (key, read_id) in key_li.iter().zip(id_li) {
      let entry_li = match read_id {
        GroupReadId::New => {
          self
            .stream_group_read_new(key, consumer_ref.group, consumer_ref.consumer, count, noack)
            .await?
        }
        GroupReadId::History(after) => {
          self
            .stream_group_read_history(
              key,
              consumer_ref.group,
              consumer_ref.consumer,
              *after,
              count,
            )
            .await?
        }
      };
      if !entry_li.is_empty() {
        out.push(StreamRead {
          key: key.clone(),
          entry_li,
        });
      }
    }
    Ok(if out.is_empty() { None } else { Some(out) })
  }

  async fn stream_group_read_new(
    &self,
    key: &[u8],
    group: &[u8],
    consumer: &[u8],
    count: usize,
    noack: bool,
  ) -> Result<Vec<StreamEntry>> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoGroup);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    let entry_li = self
      .stream_read_after(&mut ctx, &meta, group_meta.last_id, count)
      .await?;
    if entry_li.is_empty() {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(entry_li);
    }
    self.stream_share_meta(key, ctx.mutation_li);
    let now = self.now_ms(ctx.view);
    let Some(last) = entry_li.last() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(entry_li);
    };
    let group_ref = GroupRef {
      version: meta.version,
      group,
    };
    let mut delta: HashMap<Vec<u8>, i64> = HashMap::with_capacity(4);
    let mut added = 0_i64;
    if !noack {
      for entry in &entry_li {
        let delivery_cnt = match self
          .pel_get(&mut ctx, meta.version, group, entry.id)
          .await?
        {
          Some(pending) => {
            if pending.consumer.as_slice() != consumer {
              self.pel_delete(
                &mut ctx,
                meta.version,
                group,
                pending.consumer.as_slice(),
                entry.id,
              )?;
              add_consumer_delta(&mut delta, pending.consumer.as_slice(), -1);
              add_consumer_delta(&mut delta, consumer, 1);
            }
            pending.delivery_cnt.saturating_add(1)
          }
          None => {
            added = added.saturating_add(1);
            add_consumer_delta(&mut delta, consumer, 1);
            1
          }
        };
        let pending = PendingMeta {
          consumer: consumer.to_vec(),
          delivery_ms: now,
          delivery_cnt,
        };
        self.pel_store(&mut ctx, group_ref, consumer, entry.id, &pending)?;
      }
    }
    group_meta.last_id = last.id;
    let state = self.stream_state(&meta)?;
    let delivered = i64::try_from(entry_li.len()).unwrap_or(i64::MAX);
    group_meta.entries_read = if last.id == state.last_id {
      i64::try_from(state.entries_added).unwrap_or(i64::MAX)
    } else {
      group_meta.entries_read.saturating_add(delivered)
    };
    group_meta.pel_cnt = shift_count(group_meta.pel_cnt, added);
    let acting = delta.remove(consumer).unwrap_or(0);
    for (name, value) in &delta {
      self
        .consumer_adjust(&mut ctx, meta.version, group, name, *value)
        .await?;
    }
    let created = self
      .consumer_touch(&mut ctx, group_ref, consumer, now, acting)
      .await?;
    if created {
      group_meta.consumer_cnt = group_meta.consumer_cnt.saturating_add(1);
    }
    self.group_store(&mut ctx, meta.version, group, &group_meta)?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(entry_li)
  }

  async fn stream_group_read_history(
    &self,
    key: &[u8],
    group: &[u8],
    consumer: &[u8],
    after: StreamId,
    count: usize,
  ) -> Result<Vec<StreamEntry>> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoGroup);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    let group_ref = GroupRef {
      version: meta.version,
      group,
    };
    self.stream_share_meta(key, ctx.mutation_li);
    let page = usize::try_from(STREAM_SWEEP_PAGE).unwrap_or(usize::MAX);
    let mut cursor = after;
    let mut entry_li = Vec::new();
    loop {
      if entry_li.len() >= count {
        break;
      }
      let want = (count - entry_li.len()).min(page);
      let limit = u32::try_from(want).unwrap_or(u32::MAX);
      let id_li = self
        .consumer_pel_page(&mut ctx, group_ref, consumer, cursor, limit)
        .await?;
      if id_li.is_empty() {
        break;
      }
      let page_len = id_li.len();
      let last = *id_li.last().ok_or(Error::CorruptStream)?;
      let mut full = false;
      for id in id_li {
        let Some(pending) = self.pel_get(&mut ctx, meta.version, group, id).await? else {
          continue;
        };
        if pending.consumer.as_slice() != consumer {
          continue;
        }
        if let Some(entry) = self.stream_entry_get(&mut ctx, meta.version, id).await? {
          entry_li.push(entry);
          if entry_li.len() >= count {
            full = true;
            break;
          }
        }
      }
      if full || page_len < want {
        break;
      }
      cursor = last;
    }
    let now = self.now_ms(ctx.view);
    let created = self
      .consumer_touch(&mut ctx, group_ref, consumer, now, 0)
      .await?;
    if created {
      group_meta.consumer_cnt = group_meta.consumer_cnt.saturating_add(1);
      self.group_store(&mut ctx, meta.version, group, &group_meta)?;
    }
    self.finish_txn(txn, mutation_li).await?;
    Ok(entry_li)
  }
}
