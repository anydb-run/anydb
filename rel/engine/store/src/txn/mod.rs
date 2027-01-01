//! SQL transaction router: pessimistic locks, pipelined DML, `SAVEPOINT`,
//! statement-level `READ COMMITTED` snapshots and distributed serializable
//! validation.
//!
//! The router owns the local mutation overlay, the savepoint stack and the
//! read/predicate sets. The KV store only sees a lock or a write when the SQL
//! layer is actually ready for it, so an `EXCEPTION` block can roll back a
//! subtransaction without issuing a single range-lock release for outer keys.
//! Every savepoint depth keeps an undo log of the keys it touched, so a
//! `ROLLBACK TO` or `RELEASE` costs O(K) in the subtransaction's own work.

mod batch_lock;
mod commit;
mod commit_util;
mod fence;
mod handle;
mod lock_savepoint;
mod lock_util;
mod merge;
mod overlay;
mod read;
mod sidecar;
mod ssi;
pub(crate) mod types;
mod usage;
mod xid;

use std::{rc::Rc, time::Instant};

use anydb_base::{
  RawUsageDelta, TimeoutBudget, TimeoutKind, hlc_to_tso_u64, now_instant, tso_to_hlc_u64,
};
use anydb_catalog::{SchemaFence, SchemaValidator};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::KeyspaceId;
pub use handle::{SqlTxnHandle, SqlTxnLease, SqlTxnOwner};
use hlc_clock::HlcTs;
use overlay::{SavepointLog, TxnShardFences, TxnWriteState};
use smallvec::SmallVec;
pub use ssi::SsiRelScanReq;
use types::{
  IsolationLevel, Notice, STAGED_WRITE_FORBIDDEN, SqlTxnCfg, TsoClock, TxnLifecycle, TxnMode,
  TxnStateTag,
};

use crate::error::{Error, Result, undetermined_err};

/// One inline savepoint usage entry: depth and raw usage delta.
type UsageEntry = (u32, RawUsageDelta);

/// One SQL transaction over a static KV store.
pub struct SqlTxn<B: KvStore> {
  txn: Option<B::Txn>,
  /// Separate system snapshot for an explicitly split deployment. Only one side writes.
  system: Option<Box<Self>>,
  backend: B,
  keyspace_id: KeyspaceId,
  mode: TxnMode,
  start_ts: u64,
  read_hlc: Option<HlcTs>,
  commit_ts: Option<u64>,
  snapshot_ts: Option<u64>,
  isolation: IsolationLevel,
  txn_source: u64,
  lifecycle: TxnLifecycle,
  budget: TimeoutBudget,
  idle_deadline: Option<Instant>,
  lock_wait_ms: u64,
  enable_rc_check_ts: bool,
  schema_validator: Option<Rc<SchemaValidator>>,
  ssi_snapshot: Option<ssi::SsiSnapshotProof>,
  schema_fence_li: Vec<SchemaFence>,
  stmt_ts: Option<u64>,
  /// Live probe transaction backing the pinned `READ COMMITTED` statement snapshot.
  stmt_txn: Option<B::Txn>,
  /// Physical-millisecond projection anchored at the newest observed TSO.
  clock: TsoClock,
  depth: u16,
  write: Option<Box<TxnWriteState>>,
  shard_fences: TxnShardFences,
  savepoint_log: Option<Box<SavepointLog>>,
  notice_li: Vec<Notice>,
  /// Savepoint-tagged scalar storage/row usage: (depth, bytes, rows).
  usage_stack: SmallVec<[UsageEntry; 4]>,
  /// Running sum of `usage_stack`, so commit emits its delta in O(1).
  usage_total: RawUsageDelta,
  /// Only explicit user-data probes participate in read accounting.
  meter_read: bool,
  owner: Option<u64>,
  write_xid: Option<u64>,
  outer_lock_lost: bool,
}

impl<B: KvStore> SqlTxn<B> {
  /// Starts a transaction over one KV backend.
  pub async fn begin(backend: B, cfg: SqlTxnCfg) -> Result<Self> {
    Self::begin_with_start_ts(backend, cfg, 0).await
  }

  /// Starts a transaction over one KV backend using an optional explicit `start_ts`.
  pub async fn begin_with_start_ts(backend: B, cfg: SqlTxnCfg, start_ts: u64) -> Result<Self> {
    let deadline = cfg.budget.effective_deadline_checked()?;
    let mut txn = backend.begin(deadline).await?;
    txn.set_txn_source(cfg.txn_source & 0xFF);
    let raw_ts = match hlc_to_tso_u64(txn.start_ts()) {
      Ok(ts) => ts,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let override_ts = if start_ts != 0 {
      Some(start_ts)
    } else {
      cfg.snapshot_ts.filter(|&ts| ts != 0)
    };
    let effective_ts = override_ts.unwrap_or(raw_ts);
    let read_hlc = override_ts.map(tso_to_hlc_u64);
    Ok(Self::new(txn, backend, cfg, effective_ts, read_hlc))
  }

  /// Wraps a started transaction.
  fn new(txn: B::Txn, backend: B, cfg: SqlTxnCfg, start_ts: u64, read_hlc: Option<HlcTs>) -> Self {
    let clock = TsoClock::new(start_ts, now_instant());
    Self {
      txn: Some(txn),
      system: None,
      backend,
      keyspace_id: cfg.keyspace_id,
      mode: cfg.mode,
      start_ts,
      read_hlc,
      commit_ts: None,
      snapshot_ts: cfg.snapshot_ts,
      isolation: cfg.isolation,
      txn_source: cfg.txn_source,
      lifecycle: TxnLifecycle::Active,
      budget: cfg.budget,
      idle_deadline: cfg.idle_deadline,
      lock_wait_ms: cfg.lock_wait_ms,
      enable_rc_check_ts: cfg.enable_rc_check_ts,
      schema_validator: None,
      ssi_snapshot: None,
      schema_fence_li: cfg.schema_fence.into_iter().collect(),
      stmt_ts: None,
      stmt_txn: None,
      clock,
      depth: 0,
      write: None,
      shard_fences: TxnShardFences::default(),
      savepoint_log: None,
      notice_li: Vec::new(),
      usage_stack: SmallVec::new(),
      usage_total: RawUsageDelta::default(),
      meter_read: false,
      owner: cfg.owner,
      write_xid: None,
      outer_lock_lost: false,
    }
  }

  /// Allocates a fresh monotonic timestamp and keeps its probe transaction alive.
  pub(super) async fn fresh_ts_txn(&self) -> Result<(u64, B::Txn)> {
    let deadline = self.budget.effective_deadline_checked()?;
    let probe = self.backend.begin(deadline).await?;
    match hlc_to_tso_u64(probe.start_ts()) {
      Ok(ts) => Ok((ts, probe)),
      Err(err) => {
        let _ = probe.rollback().await;
        Err(err.into())
      }
    }
  }

  /// Allocates a fresh monotonic timestamp from the backend clock.
  pub(super) async fn fresh_ts(&self) -> Result<u64> {
    let (ts, probe) = self.fresh_ts_txn().await?;
    let _ = probe.rollback().await;
    Ok(ts)
  }

  /// Mutable reference to the active KV transaction handle.
  pub(super) fn active_txn_mut(&mut self) -> Result<&mut B::Txn> {
    self.txn.as_mut().ok_or_else(undetermined_err)
  }

  /// Shared reference to the active KV transaction handle.
  pub(super) fn active_txn(&self) -> Result<&B::Txn> {
    self.txn.as_ref().ok_or_else(undetermined_err)
  }

  /// Current PostgreSQL status marker.
  #[inline]
  pub const fn state_tag(&self) -> TxnStateTag {
    self.lifecycle.tag()
  }

  /// Selected isolation level.
  #[inline]
  pub const fn isolation(&self) -> IsolationLevel {
    self.isolation
  }

  /// Current savepoint depth.
  #[inline]
  pub const fn depth(&self) -> u16 {
    self.depth
  }

  /// Logical keyspace identifier bound to this transaction.
  #[inline]
  pub const fn keyspace_id(&self) -> KeyspaceId {
    self.keyspace_id
  }

  /// Transaction start timestamp.
  #[inline]
  pub const fn start_ts(&self) -> u64 {
    self.start_ts
  }

  /// Authoritative snapshot HLC observed by reads and SSI validation in this transaction.
  #[inline]
  pub(super) fn read_snapshot_hlc(&self) -> HlcTs {
    self
      .read_hlc
      .or_else(|| self.txn.as_ref().map(KvTxn::start_ts))
      .unwrap_or_else(|| tso_to_hlc_u64(self.start_ts))
  }

  /// Resolved deadline budget.
  #[inline]
  pub const fn budget(&self) -> TimeoutBudget {
    self.budget
  }

  /// Replaces the deadline budget, typically for a new statement.
  #[inline]
  pub fn set_budget(&mut self, budget: TimeoutBudget) {
    self.budget = budget;
    if let Some(system) = &mut self.system {
      system.budget = budget;
    }
  }

  /// Advances the schema-lease projection clock with a caller-observed TSO.
  ///
  /// The transaction already folds in every timestamp it allocates; a caller
  /// that learned a newer timestamp elsewhere can add it here so the commit-time
  /// lease check never runs behind that timestamp. The projection is monotonic,
  /// so an older timestamp is ignored.
  #[inline]
  pub fn observe_clock_ts(&mut self, ts: u64) {
    self.clock.observe(ts, now_instant());
  }

  /// Updates the lock-wait timeout in milliseconds for subsequent lock acquisitions.
  #[inline]
  pub const fn set_lock_wait_ms(&mut self, ms: u64) {
    self.lock_wait_ms = ms;
  }

  /// Buffered notifications that commit will publish.
  #[inline]
  pub fn notice_li(&self) -> &[Notice] {
    &self.notice_li
  }

  /// Shallowest depth at which `key` acquired a pessimistic lock.
  #[inline]
  pub fn first_locked_depth(&self, key: &[u8]) -> Option<u16> {
    self
      .write_ref()
      .and_then(|state| state.first_locked_depth.get(key).copied())
  }

  /// Whether a pipelined chunk already flushed into the KV write buffer.
  #[inline]
  pub fn is_flushed(&self) -> bool {
    self
      .write_ref()
      .is_some_and(|state| !state.flushed.is_empty())
  }

  /// Marks the transaction aborted after a statement failure.
  #[inline]
  pub fn mark_failed(&mut self) {
    if self.lifecycle == TxnLifecycle::Active {
      self.lifecycle = TxnLifecycle::Failed;
    }
  }

  /// Buffers one `NOTIFY` payload at the current depth.
  pub fn notify(&mut self, payload: Vec<u8>) -> Result<()> {
    self.guard()?;
    self.notice_li.push(Notice {
      depth: self.depth,
      payload,
    });
    Ok(())
  }

  /// Syncs a staged transaction whose KV commit attempt already ran.
  pub(super) fn sync_undetermined(&mut self) {
    if self
      .system
      .as_ref()
      .is_some_and(|system| system.lifecycle == TxnLifecycle::Undetermined)
      || (matches!(self.lifecycle, TxnLifecycle::Staged { .. })
        && self.txn.is_none()
        && self.commit_ts.is_none())
    {
      self.lifecycle = TxnLifecycle::Undetermined;
    }
  }

  /// Guard against inactive/failed transactions or expired budgets.
  fn guard(&mut self) -> Result<()> {
    self.sync_undetermined();
    match self.lifecycle {
      TxnLifecycle::Failed => return Err(Error::InFailedTransaction),
      TxnLifecycle::Idle => return Err(Error::NotActive),
      TxnLifecycle::Staged { .. } => return Err(Error::Unsupported(STAGED_WRITE_FORBIDDEN)),
      TxnLifecycle::Undetermined => return Err(undetermined_err()),
      TxnLifecycle::Active => {}
    }
    self.check_deadline()
  }

  /// Checks idle and statement/transaction deadlines, marking failed on expiry.
  fn check_deadline(&mut self) -> Result<()> {
    if self.idle_deadline.is_none() && self.budget.effective_deadline().is_none() {
      return Ok(());
    }
    let now = now_instant();
    if self.idle_deadline.is_some_and(|d| d <= now) {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(Error::Timeout(TimeoutKind::IdleInTransaction));
    }
    if let Some(kind) = self.budget.expired_kind(now) {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(Error::Timeout(kind));
    }
    Ok(())
  }

  /// Marks the transaction failed when an operation returns an error.
  fn settle<T>(&mut self, result: Result<T>) -> Result<T> {
    if result.is_err() && self.lifecycle == TxnLifecycle::Active {
      self.lifecycle = TxnLifecycle::Failed;
    }
    result
  }

  /// Drops every local savepoint and read-set artefact after rolling back
  /// any pinned statement or split-system snapshot handles.
  pub(super) async fn clear_local(&mut self) {
    self.end_stmt_snapshot().await;
    if let Some(mut system) = self.system.take() {
      system.end_stmt_snapshot().await;
      if let Some(sys_txn) = system.txn.take() {
        let _ = sys_txn.rollback().await;
      }
      system.clear_local_fields();
    }
    self.clear_local_fields();
  }

  /// Resets synchronous local overlay, fence, and usage state without KV handles.
  fn clear_local_fields(&mut self) {
    self.write = None;
    self.shard_fences.clear();
    self.savepoint_log = None;
    self.notice_li.clear();
    // Restarted txns bind fresh descriptors; discard old fences.
    self.schema_fence_li.clear();
    self.usage_stack.clear();
    self.usage_total = RawUsageDelta::default();
    self.depth = 0;
    self.outer_lock_lost = false;
    self.stmt_ts = None;
    self.write_xid = None;
  }
}
