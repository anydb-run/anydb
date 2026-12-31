//! Tenant-sharded transactional trigger outbox contract and handle over R03 `outbox` (99) and
//! `trigger_error` (8) static relational tables.

use std::{cell::Cell, future::Future, rc::Rc};

use anydb_base::crypto::random_fill;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{NodeId, TableId, TenantId};
use anydb_spi_worker::{ErrorRecord, FnPath, TriggerEvent};
use anydb_store::KvRelEngine;

pub use crate::sink::OutboxTenantHub;
use crate::{
  error::{TriggerErr, TriggerResult},
  sink::{build_rel_engine, outbox_shard_probe},
};

pub(crate) const OUTBOX_TABLE: TableId = sys_table_id::OUTBOX;

// Draws a non-zero lease owner identifier from the operating-system CSPRNG.
fn draw_owner_id() -> TriggerResult<u64> {
  let mut raw = [0_u8; 8];
  random_fill(&mut raw).map_err(|err| TriggerErr::CsprngUnavailable(err.to_string().into()))?;
  match u64::from_le_bytes(raw) {
    0 => Err(TriggerErr::CsprngUnavailable(Box::from("zero draw"))),
    drawn => Ok(drawn),
  }
}

// Composes the CSPRNG-drawn instance owner with the worker node namespace when configured.
fn compose_node_owner_id(instance_owner_id: u64, owner_node: Option<NodeId>) -> u64 {
  let Some(node) = owner_node else {
    return instance_owner_id;
  };
  let mut seed = [0u8; 16];
  seed[..8].copy_from_slice(&node.get().to_le_bytes());
  seed[8..].copy_from_slice(&instance_owner_id.to_le_bytes());
  // A zero hash is normalized because zero marks an unowned outbox row.
  ihash::hash64(&seed).max(1)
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
  ///
  /// Hint invalidation happens only after the transaction commits, through the owning
  /// handle's commit notification or the periodic refresh fallback.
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

  /// Writes one terminal error carrying explicit event `hop_depth` and deletes the row atomically.
  fn complete_terminal_with_hop(
    &self,
    claim: &OutboxClaim,
    rec: &ErrorRecord,
    _hop_depth: u8,
  ) -> impl Future<Output = TriggerResult<bool>> {
    self.complete_terminal(claim, rec)
  }
}

/// R03 tenant-sharded transactional trigger outbox over [`KvRelEngine`].
#[derive(Clone)]
pub struct KvTriggerOutbox<S> {
  pub(crate) rel: KvRelEngine<S>,
  owner_override: Option<u64>,
  worker_node: Option<NodeId>,
  // Shared by cloned handles so one outbox instance keeps a single lease owner.
  resolved_owner: Rc<Cell<Option<u64>>>,
  owner_node: Option<NodeId>,
  pub(crate) configured_tenant_li: Rc<Vec<TenantId>>,
  pub(crate) hub: OutboxTenantHub,
  pub(crate) atomic_terminal: bool,
  pub(crate) full_discovery_cnt: Rc<Cell<u64>>,
  pub(crate) decoded_payload_cnt: Rc<Cell<u64>>,
}

impl<S: KvStore + Clone> KvTriggerOutbox<S> {
  /// Wraps a KV store handle and discovers tenant outbox shards via bounded O(T) shard seeks.
  pub fn new(store: S) -> Self {
    let hub = OutboxTenantHub::new();
    Self {
      rel: build_rel_engine(store),
      owner_override: None,
      worker_node: None,
      resolved_owner: Rc::new(Cell::new(None)),
      owner_node: None,
      configured_tenant_li: Rc::new(Vec::new()),
      hub,
      atomic_terminal: true,
      full_discovery_cnt: Rc::new(Cell::new(0)),
      decoded_payload_cnt: Rc::new(Cell::new(0)),
    }
  }

  /// Restricts scans to an explicit tenant shard list instead of discovering colocated shards.
  pub fn with_tenants(store: S, tenant_li: Vec<TenantId>) -> Self {
    let epoch = store.epoch().get();
    let hub = OutboxTenantHub::new();
    hub.finish_discovery(epoch, &[]);
    Self {
      rel: build_rel_engine(store),
      owner_override: None,
      worker_node: None,
      resolved_owner: Rc::new(Cell::new(None)),
      owner_node: None,
      configured_tenant_li: Rc::new(tenant_li),
      hub,
      atomic_terminal: true,
      full_discovery_cnt: Rc::new(Cell::new(0)),
      decoded_payload_cnt: Rc::new(Cell::new(0)),
    }
  }

  /// Returns a clone of this handle's per-store [`OutboxTenantHub`] for sharing with sibling handles.
  #[must_use]
  pub fn hub(&self) -> OutboxTenantHub {
    self.hub.clone()
  }

  /// Binds this handle to an explicit per-store [`OutboxTenantHub`] shared across sibling handles.
  #[must_use]
  pub fn with_hub(mut self, hub: OutboxTenantHub) -> Self {
    self.hub = hub;
    self
  }

  /// Registers a committed tenant directly into this handle's authoritative active-tenant cache.
  pub fn notify_tenant_committed(&self, tenant_id: TenantId) {
    self.hub.notify_tenant_committed(tenant_id);
  }

  /// Registers multiple committed tenants directly into this handle's authoritative cache.
  pub fn notify_tenants_committed(&self, tenant_li: &[TenantId]) {
    self.hub.notify_tenants_committed(tenant_li);
  }

  /// Returns whether `tenant_id` is currently registered in this handle's committed cache.
  #[must_use]
  pub fn is_tenant_cached(&self, tenant_id: TenantId) -> bool {
    self.hub.is_tenant_cached(tenant_id)
  }

  /// Assigns an explicit worker/node owner identifier recorded on claimed outbox entries.
  #[must_use]
  pub fn with_owner(mut self, owner_id: u64) -> Self {
    self.owner_override = Some(owner_id);
    self.resolved_owner = Rc::new(Cell::new(None));
    self
  }

  /// Restricts polling and claiming to outbox shards whose authoritative `ShardFence` owner equals `owner_node`.
  #[must_use]
  pub fn with_owner_node(mut self, owner_node: NodeId) -> Self {
    self.owner_node = Some(owner_node);
    self.with_worker_node(owner_node)
  }

  /// Namespaces a compute worker's claim token; remote claims still commit through the fence.
  #[must_use]
  pub fn with_worker_node(mut self, owner_node: NodeId) -> Self {
    self.worker_node = Some(owner_node);
    self.resolved_owner = Rc::new(Cell::new(None));
    self
  }

  /// Delegates terminal errors to the configured `ErrorSink` before a separate fenced ack.
  #[must_use]
  pub const fn with_external_error_sink(mut self) -> Self {
    self.atomic_terminal = false;
    self
  }

  /// Returns the lease owner identifier carried on claims created by this handle.
  ///
  /// Unless `with_owner` pins an explicit identifier, the value comes from the operating-system
  /// CSPRNG on first use, so neither a recycled heap address nor a process restart can
  /// reproduce another instance's lease owner. It fails with [`TriggerErr::CsprngUnavailable`]
  /// when the operating-system CSPRNG is unavailable.
  pub fn owner_id(&self) -> TriggerResult<u64> {
    if let Some(resolved) = self.resolved_owner.get() {
      return Ok(resolved);
    }
    let owner_id = match self.owner_override {
      Some(explicit) => explicit,
      None => compose_node_owner_id(draw_owner_id()?, self.worker_node),
    };
    self.resolved_owner.set(Some(owner_id));
    Ok(owner_id)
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

  pub(crate) fn tenant_owned(&self, tenant_id: TenantId) -> TriggerResult<bool> {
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
    self.hub.refresh();
  }
}
