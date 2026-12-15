//! Consumer-group, consumer and pending-entry row access.
//!
//! A group owns one metadata row under the stream version and one pending row
//! per identifier under its own group version. A consumer additionally owns an
//! independent version for its pending index, so deleting a consumer only
//! removes its metadata row and hands that version to the shared GC queue
//! instead of walking the pending list. Group-wide pending rows stay under the
//! group version and are skipped lazily once their consumer is gone.

use anydb_kv::{KvClient, MutationEntry};
use hio::r#trait::RemoteWake;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  engine::{TxnCtx, ValkeyQueue},
  error::Result,
  stream::{CONSUMER_INACTIVE_NONE, ConsumerMeta, GroupMeta, PendingMeta, StreamId},
  stream_key::{
    consumer_key, consumer_name_of_key, consumer_pel_key, consumer_pel_range_for, consumer_range,
    group_meta_key, group_meta_range, group_name_of_meta_key, id_of_pending_key, pel_key,
  },
  stream_meta::{STREAM_SWEEP_PAGE, STREAM_SWEEP_PAGE_USIZE},
};

/// Maximum pending rows fetched in one `BatchGet`.
pub(crate) const PEL_BATCH_ROW: usize = STREAM_SWEEP_PAGE_USIZE;
/// Soft byte budget of one pending `BatchGet`.
pub(crate) const PEL_BATCH_BYTE: usize = 1 << 20;

/// Adaptive batching cursor for `BatchGet` over group pending rows.
pub(crate) struct PelBatch<'a> {
  group_version: u64,
  group: &'a [u8],
  id_li: &'a [StreamId],
  offset: usize,
  val_hint: usize,
  seen_row: usize,
  seen_byte: usize,
}

impl<'a> PelBatch<'a> {
  /// Starts one row-and-byte bounded batch reader over `id_li`.
  pub(crate) fn new(
    group_version: u64,
    group: &'a [u8],
    id_li: &'a [StreamId],
    val_hint: usize,
  ) -> Self {
    Self {
      group_version,
      group,
      id_li,
      offset: 0,
      val_hint,
      seen_row: 0,
      seen_byte: 0,
    }
  }
}

/// Borrowed identity of one group inside one stream version.
#[derive(Debug, Clone, Copy)]
pub(crate) struct GroupRef<'a> {
  /// Stream version owning the group rows.
  pub version: u64,
  /// Group name.
  pub group: &'a [u8],
}

/// Borrowed identity of one consumer and its PEL index version.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ConsumerRef<'a> {
  /// Version owning the consumer PEL index rows.
  pub version: u64,
  /// Consumer name.
  pub consumer: &'a [u8],
}

/// One consumer row read before a command writes its pending index.
pub(crate) struct ConsumerSlot {
  /// Current row, with the interaction time already advanced.
  pub meta: ConsumerMeta,
  /// Whether this command has to insert the row.
  pub created: bool,
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Writes one group metadata row.
  pub(crate) fn group_store(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    group: &[u8],
    meta: &GroupMeta,
  ) -> Result<()> {
    let key = group_meta_key(self.tenant_id(), self.phys_db(), version, group)?;
    ctx
      .mutation_li
      .push(MutationEntry::put(&key, &meta.encode()?));
    Ok(())
  }

  /// Deletes one group metadata row.
  pub(crate) fn group_delete(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    group: &[u8],
  ) -> Result<()> {
    let key = group_meta_key(self.tenant_id(), self.phys_db(), version, group)?;
    ctx.mutation_li.push(MutationEntry::delete(&key));
    Ok(())
  }

  /// Reads every group metadata row in identifier order.
  pub(crate) async fn group_scan(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
  ) -> Result<Vec<(Vec<u8>, GroupMeta)>> {
    let (begin, end) = group_meta_range(self.tenant_id(), self.phys_db(), version);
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
    let key = consumer_key(self.tenant_id(), self.phys_db(), version, group, consumer)?;
    let mut value_li = self.store.view_get_li(&ctx.view(), vec![key]).await?;
    match value_li.pop().flatten() {
      Some(raw) => Ok(Some(ConsumerMeta::decode(&raw)?)),
      None => Ok(None),
    }
  }

  /// Reads one consumer row.
  ///
  /// A missing row yields a created slot whose PEL index version is still zero:
  /// the caller allocates it through [`Self::consumer_slot_version`] only when
  /// the command really writes a pending row or the consumer row itself, so a
  /// claim that transfers nothing never spends a TSO round trip.
  pub(crate) async fn consumer_slot(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    group_ref: GroupRef<'_>,
    consumer: &[u8],
    now_ms: u64,
    active: bool,
  ) -> Result<ConsumerSlot> {
    if let Some(mut meta) = self
      .consumer_get(ctx, group_ref.version, group_ref.group, consumer)
      .await?
    {
      meta.seen_ms = now_ms;
      if active {
        meta.active_ms = now_ms;
      }
      return Ok(ConsumerSlot {
        meta,
        created: false,
      });
    }
    Ok(ConsumerSlot {
      meta: ConsumerMeta {
        version: 0,
        seen_ms: now_ms,
        active_ms: if active {
          now_ms
        } else {
          CONSUMER_INACTIVE_NONE
        },
        pel_cnt: 0,
      },
      created: true,
    })
  }

  /// Allocates the PEL index version of a created consumer on first use.
  pub(crate) async fn consumer_slot_version(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    slot: &mut ConsumerSlot,
  ) -> Result<u64> {
    if slot.meta.version == 0 {
      slot.meta.version = self.alloc_version(ctx, None).await?;
    }
    Ok(slot.meta.version)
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
        self.phys_db(),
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

  /// Maps the live consumers of one group to their PEL index versions.
  ///
  /// A name missing from the result belongs to a consumer whose metadata row
  /// was already deleted, so its group-wide pending rows are stale.
  pub(crate) async fn consumer_version_map(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    group: &[u8],
    name_li: &[Vec<u8>],
  ) -> Result<HashMap<Vec<u8>, u64>> {
    let mut out = HashMap::with_capacity(name_li.len());
    if name_li.is_empty() {
      return Ok(out);
    }
    let mut seen = HashSet::with_capacity(name_li.len());
    let mut unique_li = Vec::with_capacity(name_li.len());
    for name in name_li {
      if seen.insert(name.as_slice()) {
        unique_li.push(name.clone());
      }
    }
    let meta_li = self.consumer_li(ctx, version, group, &unique_li).await?;
    for (name, meta) in unique_li.into_iter().zip(meta_li) {
      if let Some(meta) = meta {
        out.insert(name, meta.version);
      }
    }
    Ok(out)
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
    let key = consumer_key(self.tenant_id(), self.phys_db(), version, group, consumer)?;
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
    let key = consumer_key(self.tenant_id(), self.phys_db(), version, group, consumer)?;
    ctx.mutation_li.push(MutationEntry::delete(&key));
    Ok(())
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
    let (begin, end) = consumer_range(self.tenant_id(), self.phys_db(), version, group)?;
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

  /// Reads a batch of pending rows in row-and-byte bounded `BatchGet` calls.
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
    let mut batch = PelBatch::new(version, group, id_li, 64);
    let mut out = Vec::with_capacity(id_li.len());
    while let Some((_, value_li)) = self.pel_batch_next(ctx, &mut batch).await? {
      for raw in value_li {
        out.push(match raw {
          Some(raw) => Some(PendingMeta::decode(&raw)?),
          None => None,
        });
      }
    }
    Ok(out)
  }

  /// Fetches the next row-and-byte bounded batch of raw group pending rows.
  pub(crate) async fn pel_batch_next(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    batch: &mut PelBatch<'_>,
  ) -> Result<Option<(Vec<StreamId>, Vec<Option<Vec<u8>>>)>> {
    if batch.offset >= batch.id_li.len() {
      return Ok(None);
    }
    let row_cap = batch
      .seen_byte
      .checked_div(batch.seen_row)
      .map_or(PEL_BATCH_ROW, |avg| {
        (PEL_BATCH_BYTE / avg.max(1)).clamp(1, PEL_BATCH_ROW)
      });
    let cap = (batch.id_li.len() - batch.offset).min(row_cap);
    let mut id_chunk = Vec::with_capacity(cap);
    let mut key_li = Vec::with_capacity(cap);
    let mut req_byte = 0_usize;
    while batch.offset < batch.id_li.len() && key_li.len() < row_cap {
      let id = batch.id_li[batch.offset];
      let key = pel_key(
        self.tenant_id(),
        self.phys_db(),
        batch.group_version,
        batch.group,
        id,
      )?;
      let est = key.len().saturating_add(batch.val_hint);
      if !key_li.is_empty() && req_byte.saturating_add(est) > PEL_BATCH_BYTE {
        break;
      }
      req_byte = req_byte.saturating_add(est);
      key_li.push(key);
      id_chunk.push(id);
      batch.offset += 1;
    }
    let key_len = key_li.first().map_or(0, Vec::len);
    let value_li = self.store.view_get_li(&ctx.view(), key_li).await?;
    for raw in &value_li {
      batch.seen_row = batch.seen_row.saturating_add(1);
      batch.seen_byte = batch
        .seen_byte
        .saturating_add(key_len)
        .saturating_add(raw.as_ref().map_or(0, Vec::len));
    }
    Ok(Some((id_chunk, value_li)))
  }

  /// Writes one group-wide pending row together with its consumer index.
  pub(crate) fn pel_store(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    group_ref: GroupRef<'_>,
    consumer_ref: ConsumerRef<'_>,
    id: StreamId,
    meta: &PendingMeta,
  ) -> Result<()> {
    let key = pel_key(
      self.tenant_id(),
      self.phys_db(),
      group_ref.version,
      group_ref.group,
      id,
    )?;
    ctx
      .mutation_li
      .push(MutationEntry::put(&key, &meta.encode()?));
    let index = consumer_pel_key(
      self.tenant_id(),
      self.phys_db(),
      consumer_ref.version,
      group_ref.group,
      consumer_ref.consumer,
      id,
    )?;
    ctx.mutation_li.push(MutationEntry::put(&index, b""));
    Ok(())
  }

  /// Deletes one group-wide pending row and its consumer index.
  pub(crate) fn pel_delete(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    group_ref: GroupRef<'_>,
    consumer_ref: ConsumerRef<'_>,
    id: StreamId,
  ) -> Result<()> {
    let key = pel_key(
      self.tenant_id(),
      self.phys_db(),
      group_ref.version,
      group_ref.group,
      id,
    )?;
    ctx.mutation_li.push(MutationEntry::delete(&key));
    let index = consumer_pel_key(
      self.tenant_id(),
      self.phys_db(),
      consumer_ref.version,
      group_ref.group,
      consumer_ref.consumer,
      id,
    )?;
    ctx.mutation_li.push(MutationEntry::delete(&index));
    Ok(())
  }

  /// Deletes a group-wide pending row whose consumer index is already gone.
  pub(crate) fn pel_delete_group(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    group_version: u64,
    group: &[u8],
    id: StreamId,
  ) -> Result<()> {
    let key = pel_key(self.tenant_id(), self.phys_db(), group_version, group, id)?;
    ctx.mutation_li.push(MutationEntry::delete(&key));
    Ok(())
  }

  /// Reads one page of one consumer pending index after `after`.
  pub(crate) async fn consumer_pel_page(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    group: &[u8],
    consumer_ref: ConsumerRef<'_>,
    after: StreamId,
    limit: u32,
  ) -> Result<Vec<StreamId>> {
    let (begin, end) = consumer_pel_range_for(
      self.tenant_id(),
      self.phys_db(),
      consumer_ref.version,
      group,
      Some((consumer_ref.consumer, after)),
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

/// Resolves the live PEL index version owning one group-wide pending row.
///
/// A row whose recorded version no longer matches the current consumer row
/// belongs to a deleted consumer and must be treated as a tombstone.
pub(crate) fn pending_owner_version(
  version_by_owner: &HashMap<Vec<u8>, u64>,
  pending: &PendingMeta,
) -> Option<u64> {
  version_by_owner
    .get(&pending.consumer)
    .copied()
    .filter(|version| *version == pending.consumer_version)
}

/// Applies one signed delta to an unsigned counter.
pub(crate) fn shift_count(current: u64, delta: i64) -> u64 {
  if delta >= 0 {
    current.saturating_add(u64::try_from(delta).unwrap_or(u64::MAX))
  } else {
    current.saturating_sub(delta.unsigned_abs())
  }
}
