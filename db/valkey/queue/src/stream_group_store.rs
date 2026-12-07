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
    consumer_key, consumer_name_of_key, consumer_pel_key, consumer_pel_range,
    consumer_pel_range_for, consumer_prefix, consumer_range, group_meta_key, group_meta_range,
    group_name_of_meta_key, id_of_pending_key, pel_key, pel_range, prefix_end,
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

impl<B: KvClient + 'static> ValkeyQueue<B> {
  /// Writes one group metadata row.
  pub(crate) fn group_store(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    group: &[u8],
    meta: &GroupMeta,
  ) -> Result<()> {
    let key = group_meta_key(self.tenant_id, self.db_id, version, group)?;
    ctx
      .mutation_li
      .push(MutationEntry::put(&key, &meta.encode()));
    Ok(())
  }

  /// Deletes one group metadata row.
  pub(crate) fn group_delete(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    group: &[u8],
  ) -> Result<()> {
    let key = group_meta_key(self.tenant_id, self.db_id, version, group)?;
    ctx.mutation_li.push(MutationEntry::delete(&key));
    Ok(())
  }

  /// Reads every group metadata row in identifier order.
  pub(crate) async fn group_scan(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
  ) -> Result<Vec<(Vec<u8>, GroupMeta)>> {
    let (begin, end) = group_meta_range(self.tenant_id, self.db_id, version);
    let prefix_len = begin.len().saturating_sub(1);
    let mut cursor = begin;
    let mut out = Vec::new();
    loop {
      let pair_li = self
        .view_scan(ctx.view, &cursor, &end, STREAM_SWEEP_PAGE)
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
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    group: &[u8],
    consumer: &[u8],
  ) -> Result<Option<ConsumerMeta>> {
    let key = consumer_key(self.tenant_id, self.db_id, version, group, consumer)?;
    let mut value_li = self.view_get_li(ctx.view, vec![key]).await?;
    match value_li.pop().flatten() {
      Some(raw) => Ok(Some(ConsumerMeta::decode(&raw)?)),
      None => Ok(None),
    }
  }

  /// Writes one consumer metadata row.
  pub(crate) fn consumer_store(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    group: &[u8],
    consumer: &[u8],
    meta: &ConsumerMeta,
  ) -> Result<()> {
    let key = consumer_key(self.tenant_id, self.db_id, version, group, consumer)?;
    ctx
      .mutation_li
      .push(MutationEntry::put(&key, &meta.encode()));
    Ok(())
  }

  /// Deletes one consumer metadata row.
  pub(crate) fn consumer_delete(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    group: &[u8],
    consumer: &[u8],
  ) -> Result<()> {
    let key = consumer_key(self.tenant_id, self.db_id, version, group, consumer)?;
    ctx.mutation_li.push(MutationEntry::delete(&key));
    Ok(())
  }

  /// Updates one consumer interaction time and pending count.
  ///
  /// Returns `true` when the consumer row did not exist yet, so the caller can
  /// keep the group consumer counter in sync.
  pub(crate) async fn consumer_touch(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    group_ref: GroupRef<'_>,
    consumer: &[u8],
    now_ms: u64,
    delta: i64,
  ) -> Result<bool> {
    let existing = self
      .consumer_get(ctx, group_ref.version, group_ref.group, consumer)
      .await?;
    let created = existing.is_none();
    let mut meta = existing.unwrap_or(ConsumerMeta {
      seen_ms: now_ms,
      active_ms: now_ms,
      pel_cnt: 0,
    });
    meta.seen_ms = now_ms;
    meta.active_ms = now_ms;
    meta.pel_cnt = shift_count(meta.pel_cnt, delta);
    self.consumer_store(ctx, group_ref.version, group_ref.group, consumer, &meta)?;
    Ok(created)
  }

  /// Adjusts the pending count of one consumer without touching its times.
  pub(crate) async fn consumer_adjust(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    group: &[u8],
    consumer: &[u8],
    delta: i64,
  ) -> Result<()> {
    let Some(mut meta) = self.consumer_get(ctx, version, group, consumer).await? else {
      return Ok(());
    };
    meta.pel_cnt = shift_count(meta.pel_cnt, delta);
    self.consumer_store(ctx, version, group, consumer, &meta)
  }

  /// Reads every consumer metadata row of one group.
  pub(crate) async fn consumer_scan(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    group: &[u8],
  ) -> Result<Vec<(Vec<u8>, ConsumerMeta)>> {
    let (begin, end) = consumer_range(self.tenant_id, self.db_id, version, group)?;
    let prefix_len = begin.len();
    let mut cursor = begin;
    let mut out = Vec::new();
    loop {
      let pair_li = self
        .view_scan(ctx.view, &cursor, &end, STREAM_SWEEP_PAGE)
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

  /// Reads one pending row.
  pub(crate) async fn pel_get(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    group: &[u8],
    id: StreamId,
  ) -> Result<Option<PendingMeta>> {
    let key = pel_key(self.tenant_id, self.db_id, version, group, id)?;
    let mut value_li = self.view_get_li(ctx.view, vec![key]).await?;
    match value_li.pop().flatten() {
      Some(raw) => Ok(Some(PendingMeta::decode(&raw)?)),
      None => Ok(None),
    }
  }

  /// Writes one group-wide pending row together with its consumer index.
  pub(crate) fn pel_store(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    group_ref: GroupRef<'_>,
    consumer: &[u8],
    id: StreamId,
    meta: &PendingMeta,
  ) -> Result<()> {
    let key = pel_key(
      self.tenant_id,
      self.db_id,
      group_ref.version,
      group_ref.group,
      id,
    )?;
    ctx
      .mutation_li
      .push(MutationEntry::put(&key, &meta.encode()?));
    let index = consumer_pel_key(
      self.tenant_id,
      self.db_id,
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
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    group: &[u8],
    consumer: &[u8],
    id: StreamId,
  ) -> Result<()> {
    let key = pel_key(self.tenant_id, self.db_id, version, group, id)?;
    ctx.mutation_li.push(MutationEntry::delete(&key));
    let index = consumer_pel_key(self.tenant_id, self.db_id, version, group, consumer, id)?;
    ctx.mutation_li.push(MutationEntry::delete(&index));
    Ok(())
  }

  /// Reads one page of one consumer pending index after `after`.
  pub(crate) async fn consumer_pel_page(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    group_ref: GroupRef<'_>,
    consumer: &[u8],
    after: StreamId,
    limit: u32,
  ) -> Result<Vec<StreamId>> {
    let (begin, end) = consumer_pel_range_for(
      self.tenant_id,
      self.db_id,
      group_ref.version,
      group_ref.group,
      Some((consumer, after)),
    )?;
    if begin >= end {
      return Ok(Vec::new());
    }
    let pair_li = self.view_scan(ctx.view, &begin, &end, limit).await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (key, _) in pair_li {
      out.push(id_of_pending_key(&key)?);
    }
    Ok(out)
  }

  /// Deletes every row owned by one group.
  pub(crate) async fn group_purge(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    group: &[u8],
  ) -> Result<()> {
    let (begin, end) = consumer_pel_range(self.tenant_id, self.db_id, version, group)?;
    self.delete_page_li(ctx, begin, end).await?;
    let (begin, end) = pel_range(self.tenant_id, self.db_id, version, group)?;
    self.delete_page_li(ctx, begin, end).await?;
    let begin = consumer_prefix(self.tenant_id, self.db_id, version, group)?;
    let end = prefix_end(&begin);
    self.delete_page_li(ctx, begin, end).await?;
    self.group_delete(ctx, version, group)
  }

  /// Deletes every key of one half-open range page by page.
  async fn delete_page_li(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    begin: Vec<u8>,
    end: Vec<u8>,
  ) -> Result<()> {
    let mut cursor = begin;
    loop {
      if cursor >= end {
        break;
      }
      let pair_li = self
        .view_scan(ctx.view, &cursor, &end, STREAM_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let last = pair_li.last().map(|(key, _)| key.clone());
      for (key, _) in pair_li {
        ctx.mutation_li.push(MutationEntry::delete(&key));
      }
      let Some(last) = last else {
        break;
      };
      cursor = last;
      cursor.push(0);
    }
    Ok(())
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
