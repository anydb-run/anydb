//! Discovery, ready-scanning, and transactional `TriggerOutbox` operations for `KvTriggerOutbox`.

use std::collections::BinaryHeap;

use anydb_rel_sys::{OutboxEntry, OutboxEntryKey, TriggerErrorRecord, scan_colocated_tenant};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_rel::{
  RelKey, RelRow, RelScan, RelStaticTable, RelTable, RelTxn, RowBatch, RowBuilder, RowKeyAad,
  RowRange, ShardKey, static_row_aad_key,
};
use anydb_spi_type::{DatabaseId, KeyspaceId, RowScratch, SchemaId, TenantId};
use anydb_spi_worker::ErrorRecord;
use anydb_store::{DecodedKey, KvRelTxn, decode_kv_key};

use crate::{
  error::{TriggerErr, TriggerResult},
  outbox::{KvTriggerOutbox, OUTBOX_TABLE, OutboxClaim, OutboxItem, TriggerOutbox},
  sink::{
    ReadyCandidate, ReadyScanState, decode_outbox_row, entry_to_item, is_txn_conflict,
    item_to_entry, resolve_unique_error_row,
  },
};

const PAGE_SIZE: usize = 4096;

// Decodes the earliest pending delivery timestamp of one physical outbox row key.
fn head_ms(key: &[u8]) -> TriggerResult<u64> {
  let row = decode_kv_key(key).map_err(|e| TriggerErr::Store(e.to_string().into()))?;
  let Some(DecodedKey::Row { handle, .. }) = row else {
    return Err(TriggerErr::Codec(Box::from("outbox key is not a row")));
  };
  OutboxEntryKey::decode(handle)
    .map(|entry| entry.next_attempt_ms)
    .map_err(|e| TriggerErr::Codec(e.to_string().into()))
}

impl<S: KvStore + Clone> KvTriggerOutbox<S> {
  async fn begin_outbox(&self, tenant_id: TenantId) -> TriggerResult<KvRelTxn<S>> {
    self
      .rel
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        OUTBOX_TABLE,
      )
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))
  }

  fn mark_due_dirty(&self, tenant_id: TenantId) {
    self.hub.due_hints().invalidate(&tenant_id);
  }

  // Returns the tenant's earliest pending delivery time, refreshing dirty hints with a LATEST probe.
  async fn tenant_earliest_ms(&self, tenant_id: TenantId) -> TriggerResult<Option<u64>> {
    let tenant_raw = tenant_id.get();
    if let Some(earliest_ms) = self.hub.due_hints().get(&tenant_id) {
      return Ok(earliest_ms);
    }
    let shard = ShardKey::from_u64(tenant_raw);
    let mut range = self
      .rel
      .table_handle(OUTBOX_TABLE)
      .and_then(|table| table.row_range(&shard))
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    range.limit = 1;
    let pair_li = self
      .rel
      .kv()
      .scan(&range, None, None)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    let earliest_ms = pair_li.first().map(|pair| head_ms(&pair.key)).transpose()?;
    self.hub.due_hints().put(tenant_id, earliest_ms);
    Ok(earliest_ms)
  }

  fn collect_owned_active_tenants(&self) -> TriggerResult<Vec<TenantId>> {
    let active = self.hub.active_tenant_li();
    let mut owned_li = Vec::with_capacity(active.len());
    for tid in active {
      if self.tenant_owned(tid)? {
        owned_li.push(tid);
      }
    }
    Ok(owned_li)
  }

  async fn target_tenant_li(&self) -> TriggerResult<Vec<TenantId>> {
    if !self.configured_tenant_li.is_empty() {
      let mut owned_li = Vec::with_capacity(self.configured_tenant_li.len());
      for &tid in self.configured_tenant_li.iter() {
        if self.tenant_owned(tid)? {
          owned_li.push(tid);
        }
      }
      return Ok(owned_li);
    }
    let cur_epoch = self.rel.kv().epoch().get();
    if self.hub.needs_discovery(cur_epoch) {
      self.hub.begin_discovery(cur_epoch);
      self
        .full_discovery_cnt
        .set(self.full_discovery_cnt.get().saturating_add(1));
      let hit_li = scan_colocated_tenant(self.rel.kv(), OUTBOX_TABLE, OUTBOX_TABLE)
        .await
        .map_err(|err| TriggerErr::Store(err.to_string().into()))?;
      let tenant_li: Vec<TenantId> = hit_li.into_iter().map(|hit| hit.tenant_id).collect();
      self.hub.finish_discovery(cur_epoch, &tenant_li);
    }
    self.collect_owned_active_tenants()
  }

  fn scan_upper_bound(
    tenant_id: TenantId,
    now_ms: u64,
    limit: usize,
    heap: &BinaryHeap<ReadyCandidate>,
  ) -> Vec<u8> {
    if heap.len() >= limit
      && let Some(top) = heap.peek()
      && top.next_attempt_ms <= now_ms
    {
      if tenant_id.get() < top.tenant_id.get() {
        if let Some(next_id) = top.event_id.checked_add(1) {
          return OutboxEntryKey {
            tenant_id: tenant_id.get(),
            next_attempt_ms: top.next_attempt_ms,
            event_id: next_id,
          }
          .to_handle()
          .into_vec();
        }
        if let Some(next_ms) = top.next_attempt_ms.checked_add(1) {
          return OutboxEntryKey {
            tenant_id: tenant_id.get(),
            next_attempt_ms: next_ms,
            event_id: 0,
          }
          .to_handle()
          .into_vec();
        }
        return Vec::new();
      }
      return OutboxEntryKey {
        tenant_id: tenant_id.get(),
        next_attempt_ms: top.next_attempt_ms,
        event_id: top.event_id,
      }
      .to_handle()
      .into_vec();
    }
    match now_ms.checked_add(1) {
      Some(next_ms) => OutboxEntryKey {
        tenant_id: tenant_id.get(),
        next_attempt_ms: next_ms,
        event_id: 0,
      }
      .to_handle()
      .into_vec(),
      None => Vec::new(),
    }
  }

  async fn scan_tenant_ready(
    &self,
    tenant_id: TenantId,
    now_ms: u64,
    limit: usize,
    state: &mut ReadyScanState,
  ) -> TriggerResult<()> {
    // A transaction-free LATEST probe skips the write-txn read guard for idle tenants.
    let earliest_ms = self.tenant_earliest_ms(tenant_id).await?;
    if earliest_ms.is_none_or(|due_ms| due_ms > now_ms) {
      return Ok(());
    }
    let txn = self.begin_outbox(tenant_id).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = Vec::new();
    let mut collected = 0usize;
    while collected < limit {
      let end = Self::scan_upper_bound(tenant_id, now_ms, limit, &state.heap);
      let page_limit = (limit - collected).min(PAGE_SIZE);
      let range = RowRange::forward(shard.clone(), start.clone(), end, page_limit);
      let mut scan = txn
        .scan(OUTBOX_TABLE, &range)
        .await
        .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
      let mut last_handle: Option<Vec<u8>> = None;
      let mut fetched = 0usize;
      let mut stopped_early = false;
      while scan
        .next_batch(&mut state.batch, page_limit)
        .await
        .map_err(|e| TriggerErr::Store(e.to_string().into()))?
        > 0
      {
        for row_bytes in state.batch.iter() {
          last_handle = Some(row_bytes.handle.to_vec());
          let aad_key = static_row_aad_key(OUTBOX_TABLE, row_bytes.shard, row_bytes.handle)
            .map_err(|e| TriggerErr::Codec(e.to_string().into()))?;
          let (next_attempt_ms, event_id) = match OutboxEntryKey::decode(row_bytes.handle) {
            Ok(key) => (key.next_attempt_ms, key.event_id),
            Err(_) => {
              let entry = decode_outbox_row(&aad_key, row_bytes.val, &mut state.scratch)?;
              (entry.next_attempt_ms, entry.event_id)
            }
          };
          if next_attempt_ms > now_ms {
            stopped_early = true;
            break;
          }
          let cand_sort = (next_attempt_ms, event_id, tenant_id.get());
          if state.heap.len() >= limit
            && let Some(top) = state.heap.peek()
            && cand_sort >= (top.next_attempt_ms, top.event_id, top.tenant_id.get())
          {
            stopped_early = true;
            break;
          }
          let cand = ReadyCandidate {
            next_attempt_ms,
            event_id,
            tenant_id,
            aad_key,
            raw_val: row_bytes.val.to_vec(),
          };
          if state.heap.len() < limit {
            state.heap.push(cand);
          } else {
            let _ = state.heap.pop();
            state.heap.push(cand);
          }
          collected += 1;
          fetched += 1;
        }
        if stopped_early {
          break;
        }
      }
      if stopped_early || fetched < page_limit {
        break;
      }
      let Some(mut next_start) = last_handle else {
        break;
      };
      next_start.push(0);
      start = next_start;
    }
    txn
      .rollback()
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    // Handed-out candidates may be claimed or externally rewritten before the next probe.
    self.mark_due_dirty(tenant_id);
    Ok(())
  }
}

impl<S: KvStore + Clone> TriggerOutbox for KvTriggerOutbox<S> {
  fn enqueue_in_txn<T: KvTxn>(&self, txn: &mut T, item: &OutboxItem) -> TriggerResult<()> {
    let entry = item_to_entry(item, 0, 0)?;
    let key_parts = entry.key();
    let shard = key_parts.shard_key();
    let handle = key_parts.to_handle();
    let aad_key = static_row_aad_key(OUTBOX_TABLE, shard.as_slice(), handle.as_slice())
      .map_err(|e| TriggerErr::Codec(e.to_string().into()))?;
    let mut encoded = Vec::new();
    let mut builder = RowBuilder::new_with_aad(
      &mut encoded,
      RowKeyAad::new(KeyspaceId::default(), &aad_key),
    );
    entry
      .encode(&mut builder)
      .map_err(|e| TriggerErr::Codec(e.to_string().into()))?;
    let table = self
      .rel
      .table_handle(OUTBOX_TABLE)
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    let key = table
      .row_key(&shard, &handle)
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    txn
      .put(key.into_vec(), encoded)
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    Ok(())
  }

  async fn poll_ready(&self, now_ms: u64, limit: usize) -> TriggerResult<Vec<OutboxItem>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let tenant_li = self.target_tenant_li().await?;
    let mut state = ReadyScanState {
      heap: BinaryHeap::with_capacity(limit.min(PAGE_SIZE)),
      batch: RowBatch::new(),
      scratch: RowScratch::new(),
    };
    for tenant_id in tenant_li {
      self
        .scan_tenant_ready(tenant_id, now_ms, limit, &mut state)
        .await?;
    }
    let mut selected = state.heap.into_vec();
    selected.sort_by_key(|cand| (cand.next_attempt_ms, cand.event_id, cand.tenant_id.get()));
    let mut out = Vec::with_capacity(selected.len());
    for cand in selected {
      let entry = decode_outbox_row(&cand.aad_key, &cand.raw_val, &mut state.scratch)?;
      out.push(entry_to_item(cand.tenant_id, &entry)?);
      self
        .decoded_payload_cnt
        .set(self.decoded_payload_cnt.get().saturating_add(1));
    }
    Ok(out)
  }

  async fn claim(
    &self,
    item: &OutboxItem,
    now_ms: u64,
    lease_ms: u64,
  ) -> TriggerResult<Option<OutboxClaim>> {
    let origin = item.event.origin_tenant_id;
    if !self.tenant_owned(origin)? {
      return Ok(None);
    }
    let event_id = item.event.event_id;
    let claim_owner = self.owner_id()?;

    let mut txn = self.begin_outbox(origin).await?;
    let old_key = OutboxEntryKey {
      tenant_id: origin.get(),
      next_attempt_ms: item.next_attempt_ms,
      event_id,
    };
    let existing = match OutboxEntry::get(&txn, &old_key).await {
      Ok(entry) => entry,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(TriggerErr::Store(err.to_string().into()));
      }
    };
    let Some(mut entry) = existing else {
      let _ = txn.rollback().await;
      return Ok(None);
    };
    if entry.next_attempt_ms > now_ms {
      let _ = txn.rollback().await;
      return Ok(None);
    }

    let lease_until_ms = now_ms
      .saturating_add(lease_ms.max(1))
      .max(entry.next_attempt_ms.saturating_add(1));
    let next_gen = entry.claim_gen.saturating_add(1);
    entry.next_attempt_ms = lease_until_ms;
    entry.claim_owner = claim_owner;
    entry.claim_gen = next_gen;

    if let Err(err) = OutboxEntry::remove(&mut txn, &old_key).await {
      let _ = txn.rollback().await;
      return Err(TriggerErr::Store(err.to_string().into()));
    }
    if let Err(err) = OutboxEntry::put(&mut txn, &entry).await {
      let _ = txn.rollback().await;
      return Err(TriggerErr::Store(err.to_string().into()));
    }
    match txn.commit().await {
      Ok(_) => {
        self.mark_due_dirty(origin);
        Ok(Some(OutboxClaim {
          origin_tenant_id: origin,
          event_id,
          next_attempt_ms: lease_until_ms,
          claim_owner,
          claim_gen: next_gen,
        }))
      }
      Err(err) if is_txn_conflict(&err) => Ok(None),
      Err(err) => Err(TriggerErr::Store(err.to_string().into())),
    }
  }

  async fn next_due_ms(&self) -> TriggerResult<Option<u64>> {
    let tenant_li = self.target_tenant_li().await?;
    let mut min_due: Option<u64> = None;
    for tenant_id in tenant_li {
      if let Some(earliest_ms) = self.tenant_earliest_ms(tenant_id).await? {
        min_due = Some(min_due.map_or(earliest_ms, |cur| cur.min(earliest_ms)));
      }
    }
    Ok(min_due)
  }

  async fn ack(&self, claim: &OutboxClaim) -> TriggerResult<()> {
    let origin = claim.origin_tenant_id;
    let mut txn = self.begin_outbox(origin).await?;
    let key = OutboxEntryKey {
      tenant_id: origin.get(),
      next_attempt_ms: claim.next_attempt_ms,
      event_id: claim.event_id,
    };
    let Some(entry) = OutboxEntry::get(&txn, &key)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?
    else {
      let _ = txn.rollback().await;
      return Err(TriggerErr::ClaimFenced);
    };
    if entry.claim_owner != claim.claim_owner || entry.claim_gen != claim.claim_gen {
      let _ = txn.rollback().await;
      return Err(TriggerErr::ClaimFenced);
    }
    OutboxEntry::remove(&mut txn, &key)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    match txn.commit().await {
      Ok(_) => {
        self.mark_due_dirty(origin);
        Ok(())
      }
      Err(err) if is_txn_conflict(&err) => Err(TriggerErr::ClaimFenced),
      Err(err) => Err(TriggerErr::Store(err.to_string().into())),
    }
  }

  async fn reschedule(
    &self,
    claim: &OutboxClaim,
    next_attempt_ms: u64,
    next_attempt: u32,
  ) -> TriggerResult<()> {
    let origin = claim.origin_tenant_id;
    let mut txn = self.begin_outbox(origin).await?;
    let old_key = OutboxEntryKey {
      tenant_id: origin.get(),
      next_attempt_ms: claim.next_attempt_ms,
      event_id: claim.event_id,
    };
    let Some(mut entry) = OutboxEntry::get(&txn, &old_key)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?
    else {
      let _ = txn.rollback().await;
      return Err(TriggerErr::ClaimFenced);
    };
    if entry.claim_owner != claim.claim_owner || entry.claim_gen != claim.claim_gen {
      let _ = txn.rollback().await;
      return Err(TriggerErr::ClaimFenced);
    }
    // Preserve rule_id, hop_depth, truncated, enqueued_ms, claim_gen, and encoded envelope bytes.
    entry.next_attempt_ms = next_attempt_ms;
    entry.attempt = next_attempt.max(1);
    entry.claim_owner = 0;
    OutboxEntry::remove(&mut txn, &old_key)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    OutboxEntry::put(&mut txn, &entry)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    match txn.commit().await {
      Ok(_) => {
        self.mark_due_dirty(origin);
        Ok(())
      }
      Err(err) if is_txn_conflict(&err) => Err(TriggerErr::ClaimFenced),
      Err(err) => Err(TriggerErr::Store(err.to_string().into())),
    }
  }

  async fn complete_terminal(&self, claim: &OutboxClaim, rec: &ErrorRecord) -> TriggerResult<bool> {
    self.complete_terminal_with_hop(claim, rec, 0).await
  }

  async fn complete_terminal_with_hop(
    &self,
    claim: &OutboxClaim,
    rec: &ErrorRecord,
    hop_depth: u8,
  ) -> TriggerResult<bool> {
    let origin = claim.origin_tenant_id;
    let mut txn = self.begin_outbox(origin).await?;
    let key = OutboxEntryKey {
      tenant_id: origin.get(),
      next_attempt_ms: claim.next_attempt_ms,
      event_id: claim.event_id,
    };
    let Some(entry) = OutboxEntry::get(&txn, &key)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?
    else {
      let _ = txn.rollback().await;
      return Err(TriggerErr::ClaimFenced);
    };
    if entry.claim_owner != claim.claim_owner || entry.claim_gen != claim.claim_gen {
      let _ = txn.rollback().await;
      return Err(TriggerErr::ClaimFenced);
    }
    if !self.atomic_terminal {
      let _ = txn.rollback().await;
      return Ok(false);
    }
    let err_row = resolve_unique_error_row(&txn, rec, entry.rule_id, hop_depth)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    OutboxEntry::remove(&mut txn, &key)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    TriggerErrorRecord::put(&mut txn, &err_row)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    match txn.commit().await {
      Ok(_) => {
        self.mark_due_dirty(origin);
        Ok(true)
      }
      Err(err) if is_txn_conflict(&err) => Err(TriggerErr::ClaimFenced),
      Err(err) => Err(TriggerErr::Store(err.to_string().into())),
    }
  }
}
