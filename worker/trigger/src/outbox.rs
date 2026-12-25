//! Tenant-sharded transactional trigger outbox over R03 `outbox` (99) and
//! `trigger_error` (8) static relational tables.

use std::{
  cell::{Cell, RefCell},
  collections::BinaryHeap,
  future::Future,
  rc::Rc,
};

use anydb_rel_sys::{OutboxEntry, OutboxEntryKey, TriggerErrorRecord};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_rel::{
  RelKey, RelRow, RelScan, RelStaticTable, RelTable, RelTxn, RowBatch, RowBuilder, RowRange,
  ShardKey,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, NodeId, RowScratch, SchemaId, TableId, TenantId};
use anydb_spi_worker::{ErrorRecord, FnPath, TriggerEvent};
use anydb_store::KvRelEngine;
use ihash::{HashSet, HashSetExt};

use crate::{
  error::{TriggerErr, TriggerResult},
  sink::{
    ReadyCandidate, ReadyScanState, build_rel_engine, decode_outbox_row, discover_outbox_tenants,
    entry_to_item, error_row_from_record_with_hop, is_txn_conflict, item_to_entry,
    local_enqueue_seq, outbox_shard_probe, publish_local_enqueued_tenant,
    sync_local_enqueued_tenants,
  },
};

const OUTBOX_TABLE: TableId = sys_table_id::OUTBOX;
const PAGE_SIZE: usize = 4096;

thread_local! {
  static NEXT_OWNER_ID: Cell<u64> = const { Cell::new(1) };
}

fn next_owner_id() -> u64 {
  NEXT_OWNER_ID.with(|cell| {
    let id = cell.get().max(1);
    cell.set(id.wrapping_add(1).max(1));
    id
  })
}

/// Durable trigger delivery item staged inside the originating transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxItem {
  /// Committed trigger event envelope.
  pub event: TriggerEvent,
  /// Owning runner tenant identifier.
  pub tenant_id: TenantId,
  /// Target worker function path.
  pub target_path: FnPath,
  /// Suppresses `ErrorSink` recursion when `true`.
  pub is_alert_rule: bool,
  /// Earliest Unix millisecond timestamp eligible for delivery.
  pub next_attempt_ms: u64,
  /// Maximum delivery attempts before terminal failure.
  pub max_attempts: u32,
  /// Base exponential backoff delay in milliseconds.
  pub base_backoff_ms: u64,
}

/// Lease token proving atomic sharded-transaction ownership of a claimed outbox row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutboxClaim {
  /// Origin tenant shard owning the outbox row.
  pub origin_tenant_id: TenantId,
  /// Unique event sequence identifier.
  pub event_id: u64,
  /// Primary-key `next_attempt_ms` written when this claim was acquired (lease deadline).
  pub next_attempt_ms: u64,
  /// Identifier of the worker/core holding this claim.
  pub claim_owner: u64,
  /// Monotonic claim generation fenced on ack, reschedule, and terminal failure.
  pub claim_gen: u64,
}

/// `!Send` transactional trigger outbox contract.
pub trait TriggerOutbox {
  /// Stages an outbox item inside the caller's active transaction.
  fn enqueue_in_txn<T: KvTxn>(&self, txn: &mut T, item: &OutboxItem) -> TriggerResult<()>;

  /// Polls items with `next_attempt_ms <= now_ms` ordered by schedule time.
  fn poll_ready(
    &self,
    now_ms: u64,
    limit: usize,
  ) -> impl Future<Output = TriggerResult<Vec<OutboxItem>>>;

  /// Atomically claims an outbox item inside a sharded transaction, advancing `next_attempt_ms`
  /// to the lease deadline and incrementing `claim_gen`.
  fn claim(
    &self,
    item: &OutboxItem,
    now_ms: u64,
    lease_ms: u64,
  ) -> impl Future<Output = TriggerResult<Option<OutboxClaim>>>;

  /// Returns the earliest scheduled delivery timestamp still pending, if any.
  fn next_due_ms(&self) -> impl Future<Output = TriggerResult<Option<u64>>>;

  /// Deletes a completed or terminally failed outbox item fenced by `claim`.
  fn ack(&self, claim: &OutboxClaim) -> impl Future<Output = TriggerResult<()>>;

  /// Atomically moves a retryable item to its next backoff slot, fenced by `claim`.
  fn reschedule(
    &self,
    claim: &OutboxClaim,
    item: &OutboxItem,
    next_attempt_ms: u64,
    next_attempt: u32,
  ) -> impl Future<Output = TriggerResult<()>>;

  /// Writes one terminal error to R03 table 8 and deletes the outbox row in one atomic transaction,
  /// fenced by `claim`.
  fn complete_terminal(
    &self,
    claim: &OutboxClaim,
    rec: &ErrorRecord,
  ) -> impl Future<Output = TriggerResult<bool>>;

  /// Writes one terminal error carrying explicit event `hop_depth` into R03 table 8 and deletes
  /// the outbox row atomically.
  fn complete_terminal_with_hop(
    &self,
    claim: &OutboxClaim,
    rec: &ErrorRecord,
    _hop_depth: u8,
  ) -> impl Future<Output = TriggerResult<bool>> {
    self.complete_terminal(claim, rec)
  }
}

type PendingExternalLi = Rc<RefCell<Vec<(TenantId, u8)>>>;

/// R03 tenant-sharded transactional trigger outbox over [`KvRelEngine`].
#[derive(Clone)]
pub struct KvTriggerOutbox<S> {
  rel: KvRelEngine<S>,
  owner_id: u64,
  owner_node: Option<NodeId>,
  configured_tenant_li: Rc<Vec<TenantId>>,
  active_tenants: Rc<RefCell<HashSet<TenantId>>>,
  discovered_once: Rc<Cell<bool>>,
  discovered_epoch: Rc<Cell<u64>>,
  seen_enqueue_seq: Rc<Cell<u64>>,
  pending_external: PendingExternalLi,
  atomic_terminal: bool,
  full_discovery_cnt: Rc<Cell<u64>>,
  decoded_payload_cnt: Rc<Cell<u64>>,
}

impl<S: KvStore + Clone> KvTriggerOutbox<S> {
  /// Wraps a KV store handle and discovers tenant outbox shards via bounded O(T) shard seeks.
  pub fn new(store: S) -> Self {
    Self {
      rel: build_rel_engine(store),
      owner_id: next_owner_id(),
      owner_node: None,
      configured_tenant_li: Rc::new(Vec::new()),
      active_tenants: Rc::new(RefCell::new(HashSet::new())),
      discovered_once: Rc::new(Cell::new(false)),
      discovered_epoch: Rc::new(Cell::new(0)),
      seen_enqueue_seq: Rc::new(Cell::new(0)),
      pending_external: Rc::new(RefCell::new(Vec::new())),
      atomic_terminal: true,
      full_discovery_cnt: Rc::new(Cell::new(0)),
      decoded_payload_cnt: Rc::new(Cell::new(0)),
    }
  }

  /// Restricts scans to an explicit tenant shard list instead of discovering colocated shards.
  pub fn with_tenants(store: S, tenant_li: Vec<TenantId>) -> Self {
    let epoch = store.epoch().get();
    Self {
      rel: build_rel_engine(store),
      owner_id: next_owner_id(),
      owner_node: None,
      configured_tenant_li: Rc::new(tenant_li),
      active_tenants: Rc::new(RefCell::new(HashSet::new())),
      discovered_once: Rc::new(Cell::new(true)),
      discovered_epoch: Rc::new(Cell::new(epoch)),
      seen_enqueue_seq: Rc::new(Cell::new(0)),
      pending_external: Rc::new(RefCell::new(Vec::new())),
      atomic_terminal: true,
      full_discovery_cnt: Rc::new(Cell::new(0)),
      decoded_payload_cnt: Rc::new(Cell::new(0)),
    }
  }

  /// Assigns an explicit worker/node owner identifier recorded on claimed outbox entries.
  #[must_use]
  pub const fn with_owner(mut self, owner_id: u64) -> Self {
    self.owner_id = owner_id;
    self
  }

  /// Restricts polling and claiming to outbox shards whose authoritative `ShardFence` owner equals `owner_node`.
  #[must_use]
  pub const fn with_owner_node(mut self, owner_node: NodeId) -> Self {
    self.owner_node = Some(owner_node);
    self
  }

  /// Delegates terminal errors to the configured `ErrorSink` before a separate fenced ack.
  #[must_use]
  pub const fn with_external_error_sink(mut self) -> Self {
    self.atomic_terminal = false;
    self
  }

  /// Returns the owner identifier carried on claims created by this handle.
  #[inline]
  pub const fn owner_id(&self) -> u64 {
    self.owner_id
  }

  /// Returns the number of full-tenant discovery passes executed by this outbox handle.
  #[inline]
  pub fn full_discovery_cnt(&self) -> u64 {
    self.full_discovery_cnt.get()
  }

  /// Returns the number of full outbox envelopes decoded by `poll_ready`.
  #[inline]
  pub fn decoded_payload_cnt(&self) -> u64 {
    self.decoded_payload_cnt.get()
  }

  fn tenant_owned(&self, tenant_id: TenantId) -> TriggerResult<bool> {
    let Some(owner) = self.owner_node else {
      return Ok(true);
    };
    let probe = outbox_shard_probe(OUTBOX_TABLE, tenant_id)?;
    let fence = self
      .rel
      .kv()
      .shard_fence(&probe)
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    Ok(fence.owner == owner)
  }

  /// Clears the cached tenant discovery state so the next probe refreshes active outbox shards.
  pub fn refresh_tenants(&self) {
    self.active_tenants.borrow_mut().clear();
    self.pending_external.borrow_mut().clear();
    self.discovered_once.set(false);
  }

  fn collect_owned_active_tenants(&self) -> TriggerResult<Vec<TenantId>> {
    let mut active: Vec<TenantId> = self.active_tenants.borrow().iter().copied().collect();
    active.sort_unstable_by_key(|tid| tid.get());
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
    if self.discovered_once.get() && self.discovered_epoch.get() == cur_epoch {
      let synced = sync_local_enqueued_tenants(
        self.rel.kv(),
        OUTBOX_TABLE,
        &self.active_tenants,
        &self.pending_external,
        &self.seen_enqueue_seq,
      )
      .await?;
      if synced {
        return self.collect_owned_active_tenants();
      }
      self.active_tenants.borrow_mut().clear();
      self.pending_external.borrow_mut().clear();
      self.discovered_once.set(false);
    } else if self.discovered_once.get() && self.discovered_epoch.get() != cur_epoch {
      self.active_tenants.borrow_mut().clear();
      self.pending_external.borrow_mut().clear();
      self.discovered_once.set(false);
    }
    let seq_before = local_enqueue_seq();
    self
      .full_discovery_cnt
      .set(self.full_discovery_cnt.get().saturating_add(1));
    let tenant_li = discover_outbox_tenants(self.rel.kv(), OUTBOX_TABLE).await?;
    {
      let mut set = self.active_tenants.borrow_mut();
      for tid in &tenant_li {
        set.insert(*tid);
      }
    }
    self.discovered_epoch.set(cur_epoch);
    self.discovered_once.set(true);
    self.seen_enqueue_seq.set(seq_before);
    let synced = sync_local_enqueued_tenants(
      self.rel.kv(),
      OUTBOX_TABLE,
      &self.active_tenants,
      &self.pending_external,
      &self.seen_enqueue_seq,
    )
    .await?;
    if !synced {
      self.seen_enqueue_seq.set(local_enqueue_seq());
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
    let txn = self
      .rel
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        OUTBOX_TABLE,
      )
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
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
          let (next_attempt_ms, event_id) = match OutboxEntryKey::decode(row_bytes.handle) {
            Ok(key) => (key.next_attempt_ms, key.event_id),
            Err(_) => {
              let entry = decode_outbox_row(row_bytes.val, &mut state.scratch)?;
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
    Ok(())
  }
}

impl<S: KvStore + Clone> TriggerOutbox for KvTriggerOutbox<S> {
  fn enqueue_in_txn<T: KvTxn>(&self, txn: &mut T, item: &OutboxItem) -> TriggerResult<()> {
    let entry = item_to_entry(item, 0, 0)?;
    let key_parts = entry.key();
    let shard = key_parts.shard_key();
    let handle = key_parts.to_handle();
    let mut encoded = Vec::new();
    let mut builder = RowBuilder::new(&mut encoded);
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
    if self
      .active_tenants
      .borrow_mut()
      .insert(item.event.origin_tenant_id)
    {
      publish_local_enqueued_tenant(item.event.origin_tenant_id);
    }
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
      let entry = decode_outbox_row(&cand.raw_val, &mut state.scratch)?;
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

    let mut txn = self
      .rel
      .begin(origin, DatabaseId::new(0), SchemaId::new(0), OUTBOX_TABLE)
      .await
      .map_err(|err| TriggerErr::Store(err.to_string().into()))?;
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
    entry.claim_owner = self.owner_id;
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
      Ok(_) => Ok(Some(OutboxClaim {
        origin_tenant_id: origin,
        event_id,
        next_attempt_ms: lease_until_ms,
        claim_owner: self.owner_id,
        claim_gen: next_gen,
      })),
      Err(err) if is_txn_conflict(&err) => Ok(None),
      Err(err) => Err(TriggerErr::Store(err.to_string().into())),
    }
  }

  async fn next_due_ms(&self) -> TriggerResult<Option<u64>> {
    let tenant_li = self.target_tenant_li().await?;
    let mut min_due: Option<u64> = None;
    let mut batch = RowBatch::new();
    for tenant_id in tenant_li {
      let txn = self
        .rel
        .begin(
          tenant_id,
          DatabaseId::new(0),
          SchemaId::new(0),
          OUTBOX_TABLE,
        )
        .await
        .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
      let shard = ShardKey::from_u64(tenant_id.get());
      let range = RowRange::forward(shard, Vec::new(), Vec::new(), 1);
      let mut scan = txn
        .scan(OUTBOX_TABLE, &range)
        .await
        .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
      if scan
        .next_batch(&mut batch, 1)
        .await
        .map_err(|e| TriggerErr::Store(e.to_string().into()))?
        > 0
        && let Some(row_bytes) = batch.iter().next()
      {
        let key = OutboxEntryKey::decode(row_bytes.handle)
          .map_err(|e| TriggerErr::Codec(e.to_string().into()))?;
        min_due = Some(match min_due {
          Some(cur) => cur.min(key.next_attempt_ms),
          None => key.next_attempt_ms,
        });
      }
      txn
        .rollback()
        .await
        .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    }
    Ok(min_due)
  }

  async fn ack(&self, claim: &OutboxClaim) -> TriggerResult<()> {
    let origin = claim.origin_tenant_id;
    let mut txn = self
      .rel
      .begin(origin, DatabaseId::new(0), SchemaId::new(0), OUTBOX_TABLE)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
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
      Ok(_) => Ok(()),
      Err(err) if is_txn_conflict(&err) => Err(TriggerErr::ClaimFenced),
      Err(err) => Err(TriggerErr::Store(err.to_string().into())),
    }
  }

  async fn reschedule(
    &self,
    claim: &OutboxClaim,
    item: &OutboxItem,
    next_attempt_ms: u64,
    next_attempt: u32,
  ) -> TriggerResult<()> {
    let origin = claim.origin_tenant_id;
    let mut txn = self
      .rel
      .begin(origin, DatabaseId::new(0), SchemaId::new(0), OUTBOX_TABLE)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    let old_key = OutboxEntryKey {
      tenant_id: origin.get(),
      next_attempt_ms: claim.next_attempt_ms,
      event_id: claim.event_id,
    };
    let Some(entry) = OutboxEntry::get(&txn, &old_key)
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
    let mut next = item.clone();
    next.next_attempt_ms = next_attempt_ms;
    next.event.attempt = next_attempt;
    let next_entry = item_to_entry(&next, 0, claim.claim_gen)?;
    OutboxEntry::remove(&mut txn, &old_key)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    OutboxEntry::put(&mut txn, &next_entry)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    match txn.commit().await {
      Ok(_) => Ok(()),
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
    let mut txn = self
      .rel
      .begin(origin, DatabaseId::new(0), SchemaId::new(0), OUTBOX_TABLE)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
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
    let err_row = error_row_from_record_with_hop(rec, hop_depth);
    OutboxEntry::remove(&mut txn, &key)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    TriggerErrorRecord::put(&mut txn, &err_row)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    match txn.commit().await {
      Ok(_) => Ok(true),
      Err(err) if is_txn_conflict(&err) => Err(TriggerErr::ClaimFenced),
      Err(err) => Err(TriggerErr::Store(err.to_string().into())),
    }
  }
}
