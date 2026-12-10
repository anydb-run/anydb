//! Consumer-group, consumer and pending-entry row access.
//!
//! A group owns one metadata row, one metadata row per consumer, one pending
//! row per identifier ordered by that identifier, and one consumer-scoped
//! pending index row. The ordered rows let `XPENDING` and `XAUTOCLAIM` stream
//! through a group's pending list without materializing it in memory.

use anydb_kv::{KvClient, MutationEntry};

use crate::{
  engine::{TxnCtx, ValkeyQueue},
  error::Result,
  stream::{ConsumerMeta, GroupMeta, PendingMeta, StreamId},
  stream_key::{
    consumer_key, consumer_name_of_key, consumer_pel_key, consumer_pel_range_for, consumer_range,
    group_meta_key, group_meta_range, group_name_of_meta_key, id_of_pending_key, pel_key,
  },
  stream_meta::STREAM_SWEEP_PAGE,
};

/// Borrowed identity of one group inside one stream version.
#[derive(Debug, Clone, Copy)]
pub(crate) struct GroupRef<'a> {
  /// Stream version owning the group rows.
  pub version: u64,
  /// Group name.
  pub group: &'a [u8],
}

/// One consumer interaction recorded by a group command.
pub(crate) struct ConsumerTouch<'a> {
  /// Group owning the consumer row.
  pub group: GroupRef<'a>,
  /// Consumer name.
  pub consumer: &'a [u8],
  /// Command timestamp.
  pub now_ms: u64,
  /// Pending count delta.
  pub delta: i64,
  /// Whether the interaction delivered or claimed an entry.
  pub active: bool,
}

impl<B: KvClient + 'static> ValkeyQueue<B> {
  /// Writes one group metadata row.
  pub(crate) fn group_store(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    group: &[u8],
    meta: &GroupMeta,
  ) -> Result<()> {
    let key = group_meta_key(self.tenant_id(), self.db_id(), version, group)?;
    ctx
      .mutation_li
      .push(MutationEntry::put(&key, &meta.encode()));
    Ok(())
  }

  /// Deletes one group metadata row.
  pub(crate) fn group_delete(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    group: &[u8],
  ) -> Result<()> {
    let key = group_meta_key(self.tenant_id(), self.db_id(), version, group)?;
    ctx.mutation_li.push(MutationEntry::delete(&key));
    Ok(())
  }

  /// Reads every group metadata row in identifier order.
  pub(crate) async fn group_scan(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
  ) -> Result<Vec<(Vec<u8>, GroupMeta)>> {
    let (begin, end) = group_meta_range(self.tenant_id(), self.db_id(), version);
    let prefix_len = begin.len().saturating_sub(1);
    let mut cursor = begin;
    let mut out = Vec::new();
    loop {
      let pair_li = self
        .store
        .view_scan(&ctx.view(), &cursor, &end, STREAM_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let last = pair_li.last().map(|(key, _)| key.clone());
      for (key, raw) in pair_li {
        out.push((
          group_name_of_meta_key(&key, prefix_len)?,
          GroupMeta::decode(&raw)?,
        ));
      }
      let Some(last) = last else {
        break;
      };
      cursor = last;
      cursor.push(0);
    }
    Ok(out)
  }

  /// Reads one consumer metadata row.
  pub(crate) async fn consumer_get(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    group: &[u8],
    consumer: &[u8],
  ) -> Result<Option<ConsumerMeta>> {
    let key = consumer_key(self.tenant_id(), self.db_id(), version, group, consumer)?;
    let mut value_li = self.store.view_get_li(&ctx.view(), vec![key]).await?;
    match value_li.pop().flatten() {
      Some(raw) => Ok(Some(ConsumerMeta::decode(&raw)?)),
      None => Ok(None),
    }
  }

  /// Reads a batch of consumer metadata rows in one `BatchGet`.
  pub(crate) async fn consumer_li(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    group: &[u8],
    name_li: &[Vec<u8>],
  ) -> Result<Vec<Option<ConsumerMeta>>> {
    if name_li.is_empty() {
      return Ok(Vec::new());
    }
    let mut key_li = Vec::with_capacity(name_li.len());
    for name in name_li {
      key_li.push(consumer_key(
        self.tenant_id(),
        self.db_id(),
        version,
        group,
        name,
      )?);
    }
    let value_li = self.store.view_get_li(&ctx.view(), key_li).await?;
    value_li
      .into_iter()
      .map(|raw| match raw {
        Some(raw) => Ok(Some(ConsumerMeta::decode(&raw)?)),
        None => Ok(None),
      })
      .collect()
  }

  /// Writes one consumer metadata row.
  pub(crate) fn consumer_store(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    group: &[u8],
    consumer: &[u8],
    meta: &ConsumerMeta,
  ) -> Result<()> {
    let key = consumer_key(self.tenant_id(), self.db_id(), version, group, consumer)?;
    ctx
      .mutation_li
      .push(MutationEntry::put(&key, &meta.encode()));
    Ok(())
  }

  /// Deletes one consumer metadata row.
  pub(crate) fn consumer_delete(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    group: &[u8],
    consumer: &[u8],
  ) -> Result<()> {
    let key = consumer_key(self.tenant_id(), self.db_id(), version, group, consumer)?;
    ctx.mutation_li.push(MutationEntry::delete(&key));
    Ok(())
  }

  /// Updates one consumer interaction time and pending count.
  ///
  /// Returns `true` when the consumer row did not exist yet, so the caller can
  /// keep the group consumer counter in sync.
  pub(crate) async fn consumer_touch(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    touch: ConsumerTouch<'_>,
  ) -> Result<bool> {
    let ConsumerTouch {
      group: group_ref,
      consumer,
      now_ms,
      delta,
      active,
    } = touch;
    let existing = self
      .consumer_get(ctx, group_ref.version, group_ref.group, consumer)
      .await?;
    let created = existing.is_none();
    let mut meta = existing.unwrap_or(ConsumerMeta {
      seen_ms: now_ms,
      active_ms: 0,
      pel_cnt: 0,
    });
    meta.seen_ms = now_ms;
    if active {
      meta.active_ms = now_ms;
    }
    meta.pel_cnt = shift_count(meta.pel_cnt, delta);
    self.consumer_store(ctx, group_ref.version, group_ref.group, consumer, &meta)?;
    Ok(created)
  }

  /// Adjusts pending counts of several consumers in one `BatchGet`.
  pub(crate) async fn consumer_adjust_li(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    group: &[u8],
    delta_li: &[(Vec<u8>, i64)],
  ) -> Result<()> {
    if delta_li.is_empty() {
      return Ok(());
    }
    let name_li: Vec<Vec<u8>> = delta_li.iter().map(|(name, _)| name.clone()).collect();
    let meta_li = self.consumer_li(ctx, version, group, &name_li).await?;
    for ((name, delta), existing) in delta_li.iter().zip(meta_li) {
      let Some(mut meta) = existing else {
        continue;
      };
      meta.pel_cnt = shift_count(meta.pel_cnt, *delta);
      self.consumer_store(ctx, version, group, name, &meta)?;
    }
    Ok(())
  }

  /// Reads every consumer metadata row of one group.
  pub(crate) async fn consumer_scan(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    group: &[u8],
  ) -> Result<Vec<(Vec<u8>, ConsumerMeta)>> {
    let (begin, end) = consumer_range(self.tenant_id(), self.db_id(), version, group)?;
    let prefix_len = begin.len();
    let mut cursor = begin;
    let mut out = Vec::new();
    loop {
      let pair_li = self
        .store
        .view_scan(&ctx.view(), &cursor, &end, STREAM_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let last = pair_li.last().map(|(key, _)| key.clone());
      for (key, raw) in pair_li {
        out.push((
          consumer_name_of_key(&key, prefix_len)?,
          ConsumerMeta::decode(&raw)?,
        ));
      }
      let Some(last) = last else {
        break;
      };
      cursor = last;
      cursor.push(0);
    }
    Ok(out)
  }

  /// Reads a batch of pending rows in one `BatchGet`.
  pub(crate) async fn pel_li(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    group: &[u8],
    id_li: &[StreamId],
  ) -> Result<Vec<Option<PendingMeta>>> {
    if id_li.is_empty() {
      return Ok(Vec::new());
    }
    let mut key_li = Vec::with_capacity(id_li.len());
    for id in id_li {
      key_li.push(pel_key(
        self.tenant_id(),
        self.db_id(),
        version,
        group,
        *id,
      )?);
    }
    let value_li = self.store.view_get_li(&ctx.view(), key_li).await?;
    value_li
      .into_iter()
      .map(|raw| match raw {
        Some(raw) => Ok(Some(PendingMeta::decode(&raw)?)),
        None => Ok(None),
      })
      .collect()
  }

  /// Writes one group-wide pending row together with its consumer index.
  pub(crate) fn pel_store(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    group_ref: GroupRef<'_>,
    consumer: &[u8],
    id: StreamId,
    meta: &PendingMeta,
  ) -> Result<()> {
    let key = pel_key(
      self.tenant_id(),
      self.db_id(),
      group_ref.version,
      group_ref.group,
      id,
    )?;
    ctx
      .mutation_li
      .push(MutationEntry::put(&key, &meta.encode()?));
    let index = consumer_pel_key(
      self.tenant_id(),
      self.db_id(),
      group_ref.version,
      group_ref.group,
      consumer,
      id,
    )?;
    ctx.mutation_li.push(MutationEntry::put(&index, b""));
    Ok(())
  }

  /// Deletes one group-wide pending row and its consumer index.
  pub(crate) fn pel_delete(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    group: &[u8],
    consumer: &[u8],
    id: StreamId,
  ) -> Result<()> {
    let key = pel_key(self.tenant_id(), self.db_id(), version, group, id)?;
    ctx.mutation_li.push(MutationEntry::delete(&key));
    let index = consumer_pel_key(self.tenant_id(), self.db_id(), version, group, consumer, id)?;
    ctx.mutation_li.push(MutationEntry::delete(&index));
    Ok(())
  }

  /// Reads one page of one consumer pending index after `after`.
  pub(crate) async fn consumer_pel_page(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    group_ref: GroupRef<'_>,
    consumer: &[u8],
    after: StreamId,
    limit: u32,
  ) -> Result<Vec<StreamId>> {
    let (begin, end) = consumer_pel_range_for(
      self.tenant_id(),
      self.db_id(),
      group_ref.version,
      group_ref.group,
      Some((consumer, after)),
    )?;
    if begin >= end {
      return Ok(Vec::new());
    }
    let pair_li = self
      .store
      .view_scan(&ctx.view(), &begin, &end, limit)
      .await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (key, _) in pair_li {
      out.push(id_of_pending_key(&key)?);
    }
    Ok(out)
  }
}

/// Applies one signed delta to an unsigned counter.
pub(crate) fn shift_count(current: u64, delta: i64) -> u64 {
  if delta >= 0 {
    current.saturating_add(u64::try_from(delta).unwrap_or(u64::MAX))
  } else {
    current.saturating_sub(delta.unsigned_abs())
  }
}
