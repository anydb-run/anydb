//! Tenant-sharded transactional trigger outbox over R03 `outbox` (99) and
//! `trigger_error` (8) static relational tables.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  rc::Rc,
};

use anydb_rel_sys::{OutboxEntry, OutboxEntryKey, TriggerErrorRecord};
use anydb_spi_kv::{KeyRange, KvErr, KvStore, KvTxn};
use anydb_spi_rel::{
  RelErr, RelKey, RelRow, RelScan, RelStaticTable, RelTable, RelTxn, RowBatch, RowBuilder,
  RowRange, ShardKey,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, SchemaId, TableId, TenantId};
use anydb_spi_worker::{ErrorRecord, FnPath, TriggerEvent};
use anydb_store::KvRelEngine;
use ihash::{HashSet, HashSetExt};

use crate::{
  error::{TriggerErr, TriggerResult},
  sink::{
    build_rel_engine, decode_outbox_row, entry_to_item, error_row_from_record, item_to_entry,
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
  pub max_retry: u32,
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

fn is_txn_conflict(err: &RelErr) -> bool {
  matches!(
    err,
    RelErr::Kv(kv_err) if matches!(kv_err.as_ref(), KvErr::Conflict | KvErr::KeyLocked)
  )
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

  /// Releases the intra-core reentrancy guard for a claim after an aborted or failed step.
  fn release(&self, claim: &OutboxClaim);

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
}

struct ClaimSet {
  inner: HashSet<(TenantId, u64)>,
}

impl ClaimSet {
  fn new() -> Self {
    Self {
      inner: HashSet::new(),
    }
  }

  fn insert(&mut self, tenant_id: TenantId, event_id: u64) -> bool {
    self.inner.insert((tenant_id, event_id))
  }

  fn remove(&mut self, tenant_id: TenantId, event_id: u64) {
    self.inner.remove(&(tenant_id, event_id));
  }
}

/// R03 tenant-sharded transactional trigger outbox over [`KvRelEngine`].
#[derive(Clone)]
pub struct KvTriggerOutbox<S> {
  rel: KvRelEngine<S>,
  owner_id: u64,
  claimed: Rc<RefCell<ClaimSet>>,
  configured_tenant_li: Rc<Vec<TenantId>>,
  atomic_terminal: bool,
}

impl<S: KvStore + Clone> KvTriggerOutbox<S> {
  /// Wraps a KV store handle and discovers tenant outbox shards via bounded O(T) shard seeks.
  pub fn new(store: S) -> Self {
    Self {
      rel: build_rel_engine(store),
      owner_id: next_owner_id(),
      claimed: Rc::new(RefCell::new(ClaimSet::new())),
      configured_tenant_li: Rc::new(Vec::new()),
      atomic_terminal: true,
    }
  }

  /// Restricts scans to an explicit tenant shard list instead of discovering colocated shards.
  pub fn with_tenants(store: S, tenant_li: Vec<TenantId>) -> Self {
    Self {
      rel: build_rel_engine(store),
      owner_id: next_owner_id(),
      claimed: Rc::new(RefCell::new(ClaimSet::new())),
      configured_tenant_li: Rc::new(tenant_li),
      atomic_terminal: true,
    }
  }

  /// Assigns an explicit worker/node owner identifier recorded on claimed outbox entries.
  #[must_use]
  pub const fn with_owner(mut self, owner_id: u64) -> Self {
    self.owner_id = owner_id;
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

  /// Discovers distinct colocated tenant shards in `O(T)` without scanning table rows.
  async fn target_tenant_li(&self) -> TriggerResult<Vec<TenantId>> {
    if !self.configured_tenant_li.is_empty() {
      return Ok((*self.configured_tenant_li).clone());
    }
    let mut tenant_li = Vec::new();
    let mut cursor = vec![b's', 8];
    let end = vec![b's', 9];
    loop {
      let range = KeyRange::forward(cursor, end.clone(), 1);
      let pair_li = self
        .rel
        .kv()
        .scan(&range, None, None)
        .await
        .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
      let Some(pair) = pair_li.into_iter().next() else {
        break;
      };
      if pair.key.len() < 10 || pair.key[0] != b's' || pair.key[1] != 8 {
        let mut next = pair.key;
        next.push(0);
        cursor = next;
        continue;
      }
      let Ok(raw_bytes) = <[u8; 8]>::try_from(&pair.key[2..10]) else {
        break;
      };
      let raw_tenant = u64::from_be_bytes(raw_bytes);
      if let Some(tid) = TenantId::new(raw_tenant) {
        tenant_li.push(tid);
      }
      let Some(next_tenant) = raw_tenant.checked_add(1) else {
        break;
      };
      cursor = Vec::with_capacity(10);
      cursor.push(b's');
      cursor.push(8);
      cursor.extend_from_slice(&next_tenant.to_be_bytes());
    }
    Ok(tenant_li)
  }

  async fn scan_tenant_ready(
    &self,
    tenant_id: TenantId,
    now_ms: u64,
    limit: usize,
    out: &mut Vec<(TenantId, OutboxItem)>,
  ) -> TriggerResult<()> {
    let txn = self
      .rel
      .begin(tenant_id, DatabaseId::new(0), SchemaId::new(0), OUTBOX_TABLE)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let end = match now_ms.checked_add(1) {
      Some(next_ms) => OutboxEntryKey {
        tenant_id: tenant_id.get(),
        next_attempt_ms: next_ms,
        event_id: 0,
      }
      .to_handle()
      .into_vec(),
      None => Vec::new(),
    };
    let mut start = Vec::new();
    let mut collected = 0usize;
    while collected < limit {
      let page_limit = (limit - collected).min(PAGE_SIZE);
      let range = RowRange::forward(shard.clone(), start.clone(), end.clone(), page_limit);
      let mut scan = txn
        .scan(OUTBOX_TABLE, &range)
        .await
        .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
      let mut batch = RowBatch::new();
      let mut last_handle: Option<Vec<u8>> = None;
      let mut fetched = 0usize;
      while scan
        .next_batch(&mut batch, page_limit)
        .await
        .map_err(|e| TriggerErr::Store(e.to_string().into()))?
        > 0
      {
        for row_bytes in batch.iter() {
          last_handle = Some(row_bytes.handle.to_vec());
          let entry = decode_outbox_row(row_bytes.val)?;
          if entry.next_attempt_ms <= now_ms {
            out.push((tenant_id, entry_to_item(&entry)?));
            collected += 1;
          }
          fetched += 1;
        }
      }
      if fetched < page_limit {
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
    let entry = item_to_entry(item, 0, 0);
    let key_parts = entry.key();
    let shard = key_parts.shard_key();
    let handle = key_parts.to_handle();
    let mut encoded = Vec::new();
    let mut builder = RowBuilder::new(&mut encoded);
    entry.encode(&mut builder);
    let table = self
      .rel
      .table_handle(OUTBOX_TABLE)
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    let key = table.row_key(&shard, &handle);
    txn
      .put(key.into_vec(), encoded)
      .map_err(|e| TriggerErr::Store(e.to_string().into()))
  }

  async fn poll_ready(&self, now_ms: u64, limit: usize) -> TriggerResult<Vec<OutboxItem>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let tenant_li = self.target_tenant_li().await?;
    let mut due_li = Vec::new();
    for tenant_id in tenant_li {
      self
        .scan_tenant_ready(tenant_id, now_ms, limit, &mut due_li)
        .await?;
    }
    due_li.sort_by_key(|(tenant_id, item)| {
      (item.next_attempt_ms, item.event.event_id, tenant_id.get())
    });
    due_li.truncate(limit);
    Ok(due_li.into_iter().map(|(_, item)| item).collect())
  }

  async fn claim(
    &self,
    item: &OutboxItem,
    now_ms: u64,
    lease_ms: u64,
  ) -> TriggerResult<Option<OutboxClaim>> {
    let origin = item.event.origin_tenant_id;
    let event_id = item.event.event_id;
    if !self.claimed.borrow_mut().insert(origin, event_id) {
      return Ok(None);
    }

    let mut txn = match self
      .rel
      .begin(origin, DatabaseId::new(0), SchemaId::new(0), OUTBOX_TABLE)
      .await
    {
      Ok(txn) => txn,
      Err(err) => {
        self.claimed.borrow_mut().remove(origin, event_id);
        return Err(TriggerErr::Store(err.to_string().into()));
      }
    };
    let old_key = OutboxEntryKey {
      tenant_id: origin.get(),
      next_attempt_ms: item.next_attempt_ms,
      event_id,
    };
    let existing = match OutboxEntry::get(&txn, &old_key).await {
      Ok(entry) => entry,
      Err(err) => {
        let _ = txn.rollback().await;
        self.claimed.borrow_mut().remove(origin, event_id);
        return Err(TriggerErr::Store(err.to_string().into()));
      }
    };
    let Some(mut entry) = existing else {
      let _ = txn.rollback().await;
      self.claimed.borrow_mut().remove(origin, event_id);
      return Ok(None);
    };
    if entry.next_attempt_ms > now_ms {
      let _ = txn.rollback().await;
      self.claimed.borrow_mut().remove(origin, event_id);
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
      self.claimed.borrow_mut().remove(origin, event_id);
      return Err(TriggerErr::Store(err.to_string().into()));
    }
    if let Err(err) = OutboxEntry::put(&mut txn, &entry).await {
      let _ = txn.rollback().await;
      self.claimed.borrow_mut().remove(origin, event_id);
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
      Err(err) if is_txn_conflict(&err) => {
        self.claimed.borrow_mut().remove(origin, event_id);
        Ok(None)
      }
      Err(err) => {
        self.claimed.borrow_mut().remove(origin, event_id);
        Err(TriggerErr::Store(err.to_string().into()))
      }
    }
  }

  fn release(&self, claim: &OutboxClaim) {
    self
      .claimed
      .borrow_mut()
      .remove(claim.origin_tenant_id, claim.event_id);
  }

  async fn next_due_ms(&self) -> TriggerResult<Option<u64>> {
    let tenant_li = self.target_tenant_li().await?;
    let mut min_due: Option<u64> = None;
    for tenant_id in tenant_li {
      let txn = self
        .rel
        .begin(tenant_id, DatabaseId::new(0), SchemaId::new(0), OUTBOX_TABLE)
        .await
        .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
      let shard = ShardKey::from_u64(tenant_id.get());
      let range = RowRange::forward(shard, Vec::new(), Vec::new(), 1);
      let mut scan = txn
        .scan(OUTBOX_TABLE, &range)
        .await
        .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
      let mut batch = RowBatch::new();
      if scan
        .next_batch(&mut batch, 1)
        .await
        .map_err(|e| TriggerErr::Store(e.to_string().into()))?
        > 0
        && let Some(row_bytes) = batch.iter().next()
      {
        let entry = decode_outbox_row(row_bytes.val)?;
        min_due = Some(match min_due {
          Some(cur) => cur.min(entry.next_attempt_ms),
          None => entry.next_attempt_ms,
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
      self.release(claim);
      return Err(TriggerErr::ClaimFenced);
    };
    if entry.claim_owner != claim.claim_owner || entry.claim_gen != claim.claim_gen {
      let _ = txn.rollback().await;
      self.release(claim);
      return Err(TriggerErr::ClaimFenced);
    }
    OutboxEntry::remove(&mut txn, &key)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    match txn.commit().await {
      Ok(_) => {
        self.release(claim);
        Ok(())
      }
      Err(err) if is_txn_conflict(&err) => {
        self.release(claim);
        Err(TriggerErr::ClaimFenced)
      }
      Err(err) => {
        self.release(claim);
        Err(TriggerErr::Store(err.to_string().into()))
      }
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
      self.release(claim);
      return Err(TriggerErr::ClaimFenced);
    };
    if entry.claim_owner != claim.claim_owner || entry.claim_gen != claim.claim_gen {
      let _ = txn.rollback().await;
      self.release(claim);
      return Err(TriggerErr::ClaimFenced);
    }
    let mut next = item.clone();
    next.next_attempt_ms = next_attempt_ms;
    next.event.attempt = next_attempt;
    let next_entry = item_to_entry(&next, 0, claim.claim_gen);
    OutboxEntry::remove(&mut txn, &old_key)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    OutboxEntry::put(&mut txn, &next_entry)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    match txn.commit().await {
      Ok(_) => {
        self.release(claim);
        Ok(())
      }
      Err(err) if is_txn_conflict(&err) => {
        self.release(claim);
        Err(TriggerErr::ClaimFenced)
      }
      Err(err) => {
        self.release(claim);
        Err(TriggerErr::Store(err.to_string().into()))
      }
    }
  }

  async fn complete_terminal(&self, claim: &OutboxClaim, rec: &ErrorRecord) -> TriggerResult<bool> {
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
      self.release(claim);
      return Err(TriggerErr::ClaimFenced);
    };
    if entry.claim_owner != claim.claim_owner || entry.claim_gen != claim.claim_gen {
      let _ = txn.rollback().await;
      self.release(claim);
      return Err(TriggerErr::ClaimFenced);
    }
    if !self.atomic_terminal {
      let _ = txn.rollback().await;
      return Ok(false);
    }
    let err_row = error_row_from_record(rec);
    OutboxEntry::remove(&mut txn, &key)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    TriggerErrorRecord::put(&mut txn, &err_row)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    match txn.commit().await {
      Ok(_) => {
        self.release(claim);
        Ok(true)
      }
      Err(err) if is_txn_conflict(&err) => {
        self.release(claim);
        Err(TriggerErr::ClaimFenced)
      }
      Err(err) => {
        self.release(claim);
        Err(TriggerErr::Store(err.to_string().into()))
      }
    }
  }
}
