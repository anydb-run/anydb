//! Consumer-group lifecycle, acknowledgement and `XPENDING` commands.

use anydb_kv::KvClient;
use ihash::{HashMap, HashMapExt};

use crate::{
  engine::{TxnCtx, ValkeyQueue, View},
  error::{Error, Result},
  stream::{
    ConsumerMeta, ConsumerPending, GroupMeta, GroupStart, IdBound, PendingEntry, PendingMeta,
    PendingRangeCfg, PendingSummary, StreamId, unique_id_li,
  },
  stream_group_store::GroupRef,
  stream_key::{id_of_pending_key, pel_key, pel_range},
  stream_meta::STREAM_SWEEP_PAGE,
};

impl<B: KvClient + 'static> ValkeyQueue<B> {
  /// `XGROUP CREATE`: creates one consumer group, optionally creating the key.
  pub async fn xgroup_create(
    &self,
    key: &[u8],
    group: &[u8],
    start: GroupStart,
    mkstream: bool,
    entries_read: Option<u64>,
  ) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let mut meta = match self.stream_load_meta(&mut ctx, key).await? {
      Some(meta) => meta,
      None => {
        if !mkstream {
          return Err(Error::NoStream);
        }
        let version = self.next_version(None).await?;
        self.stream_new_meta(version)
      }
    };
    if self
      .stream_group_get(&mut ctx, meta.version, group)
      .await?
      .is_some()
    {
      return Err(Error::BusyGroup);
    }
    let mut state = self.stream_state(&meta)?;
    let last_id = match start {
      GroupStart::Last => state.last_id,
      GroupStart::Id(id) => id,
    };
    let default_read = match start {
      GroupStart::Last => i64::try_from(state.entries_added).unwrap_or(i64::MAX),
      GroupStart::Id(_) => 0,
    };
    let group_meta = GroupMeta {
      last_id,
      entries_read: entries_read.map_or(default_read, |value| {
        i64::try_from(value).unwrap_or(i64::MAX)
      }),
      pel_cnt: 0,
      consumer_cnt: 0,
    };
    self.group_store(&mut ctx, meta.version, group, &group_meta)?;
    state.group_cnt = state.group_cnt.saturating_add(1);
    self.stream_set_state(&mut meta, &state);
    self.push_meta(key, &meta, ctx.mutation_li)?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `XGROUP DESTROY`: removes one group and every row it owns.
  pub async fn xgroup_destroy(&self, key: &[u8], group: &[u8]) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(mut meta) = self.stream_load_meta(&mut ctx, key).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    };
    if self
      .stream_group_get(&mut ctx, meta.version, group)
      .await?
      .is_none()
    {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    }
    self.group_purge(&mut ctx, meta.version, group).await?;
    let mut state = self.stream_state(&meta)?;
    state.group_cnt = state.group_cnt.saturating_sub(1);
    self.stream_set_state(&mut meta, &state);
    self.push_meta(key, &meta, ctx.mutation_li)?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `XGROUP SETID`: overrides one group last-delivered identifier.
  pub async fn xgroup_setid(
    &self,
    key: &[u8],
    group: &[u8],
    start: GroupStart,
    entries_read: Option<u64>,
  ) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    self.stream_share_meta(key, ctx.mutation_li);
    let state = self.stream_state(&meta)?;
    group_meta.last_id = match start {
      GroupStart::Last => {
        group_meta.entries_read = i64::try_from(state.entries_added).unwrap_or(i64::MAX);
        state.last_id
      }
      GroupStart::Id(id) => id,
    };
    if let Some(entries_read) = entries_read {
      group_meta.entries_read = i64::try_from(entries_read).unwrap_or(i64::MAX);
    }
    self.group_store(&mut ctx, meta.version, group, &group_meta)?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `XGROUP CREATECONSUMER`: registers one consumer and returns `true` when new.
  pub async fn xgroup_createconsumer(
    &self,
    key: &[u8],
    group: &[u8],
    consumer: &[u8],
  ) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    if self
      .consumer_get(&mut ctx, meta.version, group, consumer)
      .await?
      .is_some()
    {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    }
    self.stream_share_meta(key, ctx.mutation_li);
    let now = self.now_ms(ctx.view);
    let consumer_meta = ConsumerMeta {
      seen_ms: now,
      active_ms: now,
      pel_cnt: 0,
    };
    self.consumer_store(&mut ctx, meta.version, group, consumer, &consumer_meta)?;
    group_meta.consumer_cnt = group_meta.consumer_cnt.saturating_add(1);
    self.group_store(&mut ctx, meta.version, group, &group_meta)?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `XGROUP DELCONSUMER`: removes one consumer and returns its pending count.
  pub async fn xgroup_delconsumer(&self, key: &[u8], group: &[u8], consumer: &[u8]) -> Result<u64> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    if self
      .consumer_get(&mut ctx, meta.version, group, consumer)
      .await?
      .is_none()
    {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    }
    self.stream_share_meta(key, ctx.mutation_li);
    let page = usize::try_from(STREAM_SWEEP_PAGE).unwrap_or(usize::MAX);
    let group_ref = GroupRef {
      version: meta.version,
      group,
    };
    let mut cursor = StreamId::ZERO;
    let mut removed = 0_u64;
    loop {
      let id_li = self
        .consumer_pel_page(&mut ctx, group_ref, consumer, cursor, STREAM_SWEEP_PAGE)
        .await?;
      if id_li.is_empty() {
        break;
      }
      let last = *id_li.last().ok_or(Error::CorruptStream)?;
      for id in &id_li {
        self.pel_delete(&mut ctx, meta.version, group, consumer, *id)?;
        removed = removed.saturating_add(1);
      }
      if id_li.len() < page {
        break;
      }
      cursor = last;
    }
    self.consumer_delete(&mut ctx, meta.version, group, consumer)?;
    group_meta.consumer_cnt = group_meta.consumer_cnt.saturating_sub(1);
    group_meta.pel_cnt = group_meta.pel_cnt.saturating_sub(removed);
    self.group_store(&mut ctx, meta.version, group, &group_meta)?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(removed)
  }

  /// `XACK`: removes identifiers from one group pending list.
  pub async fn xack(&self, key: &[u8], group: &[u8], id_li: &[StreamId]) -> Result<u64> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    self.stream_share_meta(key, ctx.mutation_li);
    let mut delta_by_consumer: HashMap<Vec<u8>, i64> = HashMap::with_capacity(4);
    let mut removed = 0_u64;
    for id in unique_id_li(id_li) {
      let Some(pending) = self.pel_get(&mut ctx, meta.version, group, id).await? else {
        continue;
      };
      self.pel_delete(
        &mut ctx,
        meta.version,
        group,
        pending.consumer.as_slice(),
        id,
      )?;
      let delta = delta_by_consumer.entry(pending.consumer).or_insert(0);
      *delta = delta.saturating_sub(1);
      removed = removed.saturating_add(1);
    }
    for (consumer, delta) in &delta_by_consumer {
      self
        .consumer_adjust(&mut ctx, meta.version, group, consumer, *delta)
        .await?;
    }
    group_meta.pel_cnt = group_meta.pel_cnt.saturating_sub(removed);
    self.group_store(&mut ctx, meta.version, group, &group_meta)?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(removed)
  }

  /// `XPENDING`: summary of one group pending list.
  pub async fn xpending(&self, key: &[u8], group: &[u8]) -> Result<PendingSummary> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    if group_meta.pel_cnt == 0 {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(PendingSummary {
        cnt: 0,
        min_id: None,
        max_id: None,
        consumer_pending_li: Vec::new(),
      });
    }
    let min_id = self
      .stream_pel_edge(&mut ctx, meta.version, group, false)
      .await?;
    let max_id = self
      .stream_pel_edge(&mut ctx, meta.version, group, true)
      .await?;
    let consumer_li = self.consumer_scan(&mut ctx, meta.version, group).await?;
    self.finish_txn(txn, mutation_li).await?;
    let consumer_pending_li = consumer_li
      .into_iter()
      .filter(|(_, consumer)| consumer.pel_cnt > 0)
      .map(|(name, consumer)| ConsumerPending {
        name,
        cnt: consumer.pel_cnt,
      })
      .collect();
    Ok(PendingSummary {
      cnt: group_meta.pel_cnt,
      min_id,
      max_id,
      consumer_pending_li,
    })
  }

  /// Extended `XPENDING`: pending rows under one identifier range and filters.
  pub async fn xpending_range(
    &self,
    key: &[u8],
    group: &[u8],
    cfg: &PendingRangeCfg,
  ) -> Result<Vec<PendingEntry>> {
    if cfg.count > self.cfg.max_item_cnt {
      return Err(Error::BadCount);
    }
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    if self
      .stream_group_get(&mut ctx, meta.version, group)
      .await?
      .is_none()
    {
      return Err(Error::NoGroup);
    }
    if cfg.count == 0 {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    }
    let begin = self.pel_low(meta.version, group, cfg.start)?;
    let end = self.pel_high(meta.version, group, cfg.end)?;
    let now = self.now_ms(ctx.view);
    let mut out = Vec::new();
    let mut cursor = begin;
    while out.len() < cfg.count && cursor < end {
      let pair_li = self
        .view_scan(ctx.view, &cursor, &end, STREAM_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let last = pair_li.last().map(|(key, _)| key.clone());
      for (key, raw) in pair_li {
        let id = id_of_pending_key(&key)?;
        let pending = PendingMeta::decode(&raw)?;
        let idle_ms = now.saturating_sub(pending.delivery_ms);
        if cfg.idle_ms.is_some_and(|min_idle| idle_ms < min_idle) {
          continue;
        }
        if let Some(filter) = &cfg.consumer
          && filter.as_slice() != pending.consumer.as_slice()
        {
          continue;
        }
        out.push(PendingEntry {
          id,
          consumer: pending.consumer,
          idle_ms,
          delivery_cnt: pending.delivery_cnt,
        });
        if out.len() >= cfg.count {
          break;
        }
      }
      let Some(last) = last else {
        break;
      };
      cursor = last;
      cursor.push(0);
    }
    self.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  fn pel_low(&self, version: u64, group: &[u8], bound: IdBound) -> Result<Vec<u8>> {
    let (begin, end) = pel_range(self.tenant_id, self.db_id, version, group)?;
    match bound {
      IdBound::Minus => Ok(begin),
      IdBound::Plus => Ok(end),
      IdBound::Included(id) => pel_key(self.tenant_id, self.db_id, version, group, id),
      IdBound::Excluded(id) => match id.succ() {
        Some(next) => pel_key(self.tenant_id, self.db_id, version, group, next),
        None => Ok(end),
      },
    }
  }

  fn pel_high(&self, version: u64, group: &[u8], bound: IdBound) -> Result<Vec<u8>> {
    let (begin, end) = pel_range(self.tenant_id, self.db_id, version, group)?;
    match bound {
      IdBound::Minus => Ok(begin),
      IdBound::Plus => Ok(end),
      IdBound::Included(id) => match id.succ() {
        Some(next) => pel_key(self.tenant_id, self.db_id, version, group, next),
        None => Ok(end),
      },
      IdBound::Excluded(id) => pel_key(self.tenant_id, self.db_id, version, group, id),
    }
  }
}
