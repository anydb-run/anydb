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
mod commit_util;
mod lock_savepoint;
mod lock_util;
mod merge;
mod overlay;
mod read;
mod sidecar;
mod ssi;
pub(crate) mod types;
mod xid;

use std::{mem::take, rc::Rc, time::Instant};

use anydb_base::{
  KeyspaceId, LeaseOwnerId, RawUsageDelta, TableId, TimeoutBudget, TimeoutKind, cold_stack,
};
use anydb_catalog::{SchemaFence, SchemaValidator, TxIdAllocator};
use anydb_kv_spi::{KvErr, KvStore, KvTxn};
use anydb_tuple::KeyBuf;
use commit_util::{CommitAttemptGuard, check_schema_fence_batch, commit_error};
use hlc_clock::HlcTs;
use ihash::{HashSet, HashSetExt};
use overlay::{SavepointLog, TxnWriteState};
use smallvec::SmallVec;
use types::{
  IsolationLevel, Notice, STAGED_WRITE_FORBIDDEN, SqlTxnCfg, TsoClock, TxnDdlPolicy, TxnLifecycle,
  TxnMode, TxnOutcome, TxnStateTag,
};

use crate::error::{
  Error, Result, budget_deadline, hlc_to_tso_u64, tso_to_hlc_u64, undetermined_err,
};

/// One inline savepoint usage entry: depth and raw usage delta.
type UsageEntry = (u32, RawUsageDelta);

/// One SQL transaction over a static KV store.
pub struct SqlTxn<B: KvStore> {
  txn: Option<B::Txn>,
  backend: B,
  keyspace_id: KeyspaceId,
  mode: TxnMode,
  start_ts: u64,
  read_hlc: Option<HlcTs>,
  commit_ts: Option<u64>,
  snapshot_ts: Option<u64>,
  isolation: IsolationLevel,
  lifecycle: TxnLifecycle,
  budget: TimeoutBudget,
  idle_deadline: Option<Instant>,
  lock_wait_ms: u64,
  enable_rc_check_ts: bool,
  schema_validator: Option<Rc<SchemaValidator>>,
  ssi_snapshot: Option<ssi::SsiSnapshotProof>,
  schema_fence_li: Vec<SchemaFence>,
  stmt_ts: Option<u64>,
  /// Physical-millisecond projection anchored at the newest observed TSO.
  clock: TsoClock,
  depth: u16,
  write: Option<Box<TxnWriteState>>,
  savepoint_log: Option<Box<SavepointLog>>,
  notice_li: Vec<Notice>,
  /// Savepoint-tagged scalar storage/row usage: (depth, bytes, rows).
  usage_stack: SmallVec<[UsageEntry; 4]>,
  /// Running sum of `usage_stack`, so commit emits its delta in O(1).
  usage_total: RawUsageDelta,
  owner: Option<u64>,
  txid_alloc: Option<Rc<TxIdAllocator<B>>>,
  write_xid: Option<u32>,
  outer_lock_lost: bool,
}

impl<B: KvStore> SqlTxn<B> {
  /// Starts a transaction over one KV backend.
  pub async fn begin(backend: B, cfg: SqlTxnCfg) -> Result<Self> {
    Self::begin_with_start_ts(backend, cfg, 0).await
  }

  /// Starts a transaction over one KV backend using an optional explicit `start_ts`.
  pub async fn begin_with_start_ts(backend: B, cfg: SqlTxnCfg, start_ts: u64) -> Result<Self> {
    let deadline = budget_deadline(cfg.budget)?;
    let txn = backend.begin(deadline).await?;
    let raw_ts = hlc_to_tso_u64(txn.start_ts())?;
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
  fn new(
    txn: B::Txn,
    backend: B,
    cfg: SqlTxnCfg,
    start_ts: u64,
    read_hlc: Option<HlcTs>,
  ) -> Self {
    let clock = TsoClock::new(start_ts, Instant::now());
    Self {
      txn: Some(txn),
      backend,
      keyspace_id: cfg.keyspace_id,
      mode: cfg.mode,
      start_ts,
      read_hlc,
      commit_ts: None,
      snapshot_ts: cfg.snapshot_ts,
      isolation: cfg.isolation,
      lifecycle: TxnLifecycle::Active,
      budget: cfg.budget,
      idle_deadline: cfg.idle_deadline,
      lock_wait_ms: cfg.lock_wait_ms,
      enable_rc_check_ts: cfg.enable_rc_check_ts,
      schema_validator: None,
      ssi_snapshot: None,
      schema_fence_li: cfg.schema_fence.into_iter().collect(),
      stmt_ts: None,
      clock,
      depth: 0,
      write: None,
      savepoint_log: None,
      notice_li: Vec::new(),
      usage_stack: SmallVec::new(),
      usage_total: RawUsageDelta::default(),
      owner: cfg.owner,
      txid_alloc: None,
      write_xid: None,
      outer_lock_lost: false,
    }
  }

  /// Allocates a fresh monotonic timestamp from the backend clock.
  pub(super) async fn fresh_ts(&self) -> Result<u64> {
    let deadline = budget_deadline(self.budget)?;
    let probe = self.backend.begin(deadline).await?;
    let ts = hlc_to_tso_u64(probe.start_ts())?;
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

  /// Resolved deadline budget.
  #[inline]
  pub const fn budget(&self) -> TimeoutBudget {
    self.budget
  }

  /// Replaces the deadline budget, typically for a new statement.
  #[inline]
  pub fn set_budget(&mut self, budget: TimeoutBudget) {
    self.budget = budget;
  }

  /// Advances the schema-lease projection clock with a caller-observed TSO.
  ///
  /// The transaction already folds in every timestamp it allocates; a caller
  /// that learned a newer timestamp elsewhere can add it here so the commit-time
  /// lease check never runs behind that timestamp. The projection is monotonic,
  /// so an older timestamp is ignored.
  #[inline]
  pub fn observe_clock_ts(&mut self, ts: u64) {
    self.clock.observe(ts, Instant::now());
  }

  /// Updates the lock-wait timeout in milliseconds for subsequent lock acquisitions.
  #[inline]
  pub const fn set_lock_wait_ms(&mut self, ms: u64) {
    self.lock_wait_ms = ms;
  }

  /// Pins one descriptor version validated before this transaction commits.
  ///
  /// The statement layer adds the fence of every DML target, so a multi-table
  /// transaction validates all of them: a plan bound against an older
  /// `table_version` cannot commit after an online DDL changed the descriptor.
  /// Adding the same fence twice is a no-op.
  #[inline]
  pub fn set_schema_fence(&mut self, fence: SchemaFence) {
    if self.schema_fence_li.contains(&fence) {
      return;
    }
    self.schema_fence_li.push(fence);
  }

  /// Attaches the node-local lease-backed descriptor proof.
  ///
  /// A live local proof lets commit skip the catalog round trip; an expired
  /// lease or a version mismatch falls back to the authoritative fence check.
  #[inline]
  pub fn attach_schema_validator(&mut self, validator: Rc<SchemaValidator>) {
    self.schema_validator = Some(validator);
  }

  /// Attaches the node registration proof protecting this serializable
  /// snapshot from SSI epoch reclamation.
  pub fn attach_ssi_snapshot_reg(
    &mut self,
    node: (u64, u64, u64),
    snapshot: (u64, LeaseOwnerId, u64),
    release: fn(u64, u64, u64),
  ) {
    let (node_id, core_id, reg_id) = node;
    let (generation, owner_id, start_ts) = snapshot;
    self.ssi_snapshot = Some(ssi::SsiSnapshotProof {
      node_id,
      generation,
      owner_id,
      start_ts,
      core_id,
      reg_id,
      release,
    });
  }

  /// Drops every fence of a table this transaction itself removed.
  ///
  /// The embedded DDL path publishes catalog deletion immediately, so a DO
  /// block that creates, writes and drops a table in one transaction would
  /// otherwise fence its own commit against a descriptor it already deleted.
  #[inline]
  pub fn clear_schema_fence(&mut self, table_id: TableId) {
    self
      .schema_fence_li
      .retain(|fence| fence.table_id != table_id);
  }

  /// Buffered notifications that commit will publish.
  #[inline]
  pub fn notice_li(&self) -> &[Notice] {
    &self.notice_li
  }

  /// Records one scalar storage and write-row change at the current depth.
  ///
  /// Consecutive changes at the same savepoint depth fold into one inline
  /// entry, so each DML row costs one scalar addition and no allocation.
  #[inline]
  pub fn record_usage_delta(&mut self, storage_byte_delta: i64, write_row_cnt: u64) {
    self.record_usage(RawUsageDelta::new(0, write_row_cnt, storage_byte_delta));
  }

  /// Records one raw scalar delta at the current savepoint depth.
  #[inline]
  pub fn record_usage(&mut self, delta: RawUsageDelta) {
    if delta.is_zero() {
      return;
    }
    self.usage_total.add(delta);
    let depth = u32::from(self.depth);
    if let Some(last) = self.usage_stack.last_mut()
      && last.0 == depth
    {
      last.1.add(delta);
      return;
    }
    self.usage_stack.push((depth, delta));
  }

  /// Uncommitted scalar usage of the whole transaction.
  #[inline]
  pub const fn usage_pending(&self) -> RawUsageDelta {
    self.usage_total
  }

  /// Rebuilds the running total after a savepoint truncation.
  fn recompute_usage_total(&mut self) {
    let mut total = RawUsageDelta::default();
    for &(_, delta) in &self.usage_stack {
      total.add(delta);
    }
    self.usage_total = total;
  }

  /// Retags usage entries of `depth` and below to `parent` after `RELEASE`.
  pub(super) fn release_usage_to(&mut self, depth: u16, parent: u16) {
    let depth = u32::from(depth);
    let parent = u32::from(parent);
    for entry in &mut self.usage_stack {
      if entry.0 >= depth {
        entry.0 = parent;
      }
    }
    let mut index = 1;
    while index < self.usage_stack.len() {
      if self.usage_stack[index - 1].0 == self.usage_stack[index].0 {
        let (_, delta) = self.usage_stack.remove(index);
        if let Some(prev) = self.usage_stack.get_mut(index - 1) {
          prev.1.add(delta);
        }
      } else {
        index += 1;
      }
    }
    self.recompute_usage_total();
  }

  /// Drops usage entries reversed by `ROLLBACK TO`.
  pub(super) fn discard_usage_from(&mut self, depth: u16) {
    let depth = u32::from(depth);
    self.usage_stack.retain(|entry| entry.0 < depth);
    self.recompute_usage_total();
  }

  /// Drains all uncommitted scalar usage into a commit delta in O(1).
  fn take_usage(&mut self) -> RawUsageDelta {
    self.usage_stack.clear();
    take(&mut self.usage_total)
  }

  /// Durable owner identifier charged for newly created rows.
  #[inline]
  pub const fn owner(&self) -> Option<u64> {
    self.owner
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

  /// Applies the pre-DDL half of an implicit-commit policy.
  ///
  /// PostgreSQL keeps the transaction open. MariaDB and Oracle commit the
  /// pending work before executing the DDL statement, then start a fresh
  /// transaction so the DDL write and [`Self::ddl_post_commit`] have a live
  /// handle. The committed outcome is returned so the caller can publish the
  /// buffered notifications and billing delta.
  pub async fn ddl_pre_commit(&mut self, policy: TxnDdlPolicy) -> Result<Option<TxnOutcome>> {
    if !policy.implicit_commit() {
      return Ok(None);
    }
    self.sync_undetermined();
    match self.lifecycle {
      TxnLifecycle::Failed => return Err(Error::InFailedTransaction),
      TxnLifecycle::Undetermined => return Err(undetermined_err()),
      TxnLifecycle::Idle => {
        self.restart().await?;
        return Ok(None);
      }
      TxnLifecycle::Active | TxnLifecycle::Staged { .. } => {}
    }
    let outcome = self.commit().await?;
    self.restart().await?;
    Ok(Some(outcome))
  }

  /// Applies the post-DDL half of an implicit-commit policy.
  ///
  /// The DDL statement has already written its catalog changes, so a second
  /// commit publishes them immediately instead of waiting for the session. An
  /// idle transaction is a no-op. The committed outcome is returned so the
  /// caller can publish its notifications and billing delta.
  pub async fn ddl_post_commit(&mut self, policy: TxnDdlPolicy) -> Result<Option<TxnOutcome>> {
    if !policy.implicit_commit() {
      return Ok(None);
    }
    self.sync_undetermined();
    match self.lifecycle {
      TxnLifecycle::Failed => Err(Error::InFailedTransaction),
      TxnLifecycle::Undetermined => Err(undetermined_err()),
      TxnLifecycle::Idle => Ok(None),
      TxnLifecycle::Active | TxnLifecycle::Staged { .. } => self.commit().await.map(Some),
    }
  }

  /// Commits the transaction, validating the serializable read set first.
  pub async fn commit(&mut self) -> Result<TxnOutcome> {
    self.sync_undetermined();
    match self.lifecycle {
      TxnLifecycle::Idle => return Err(Error::NotActive),
      TxnLifecycle::Failed => return Err(Error::InFailedTransaction),
      TxnLifecycle::Undetermined => return Err(undetermined_err()),
      TxnLifecycle::Active => {
        if let Some(outcome) = self.stage_before_commit().await? {
          return Ok(outcome);
        }
      }
      TxnLifecycle::Staged { ssi_done } => {
        if let Some(outcome) = self.resume_staged_before_commit(ssi_done).await? {
          return Ok(outcome);
        }
      }
    }
    self.commit_staged().await
  }

  /// Validates the read set and stages every local write.
  ///
  /// Returns a finished outcome for a read-only transaction, or `None` when the
  /// caller must still commit the staged mutations.
  async fn stage_before_commit(&mut self) -> Result<Option<TxnOutcome>> {
    self.check_deadline()?;
    self.validate_schema_fence_li().await?;
    let start_ts = self.start_ts();
    if let Err(err) = self.validate_ssi_snapshot_proof().await {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(err);
    }
    if self.isolation.is_serializable()
      && self.has_read_set()
      && let Err(err) = self.validate_ssi(start_ts).await
    {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(err);
    }
    let written_li = self.collect_staged_written_li();
    let write_n = match self.stage_overlay() {
      Ok(cnt) => cnt,
      Err(err) => {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err);
      }
    };
    let has_flushed = self.is_flushed();
    let has_kv_write = self.write_ref().is_some_and(|state| state.has_kv_write);
    if write_n == 0 && !has_flushed && !has_kv_write {
      return Ok(Some(self.finish_read_only(start_ts).await?));
    }
    // Handoff succeeded: keep the transaction out of `Active` and never fall
    // back to `finish_read_only` even if a later await is cancelled.
    self.lifecycle = TxnLifecycle::Staged {
      ssi_done: !self.isolation.is_serializable(),
    };
    self.finish_ssi_staging(&written_li).await?;
    Ok(None)
  }

  /// Resumes a commit whose overlay writes were already staged into KV.
  async fn resume_staged_before_commit(&mut self, ssi_done: bool) -> Result<Option<TxnOutcome>> {
    if let Some(commit_ts) = self.commit_ts {
      return Ok(Some(self.finish_committed(commit_ts)));
    }
    if self.txn.is_none() {
      self.lifecycle = TxnLifecycle::Undetermined;
      return Err(undetermined_err());
    }
    self.check_deadline()?;
    self.validate_schema_fence_li().await?;
    let start_ts = self.start_ts();
    if let Err(err) = self.validate_ssi_snapshot_proof().await {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(err);
    }
    if !ssi_done {
      if self.isolation.is_serializable()
        && self.has_read_set()
        && let Err(err) = self.validate_ssi(start_ts).await
      {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err);
      }
      let written_li = self.collect_staged_written_li();
      self.finish_ssi_staging(&written_li).await?;
    }
    Ok(None)
  }

  /// Validates every pinned descriptor fence at the current TSO projection.
  async fn validate_schema_fence_li(&mut self) -> Result<()> {
    // Lease liveness must be judged at commit time, never at the transaction
    // start: a long transaction can outlive the lease it started under, and a
    // descriptor proof taken then would let this commit bypass the fence the
    // DDL applied while the node was considered dead. The projection clock is
    // anchored at the newest TSO this transaction observed and advanced with
    // the local monotonic elapsed time, so a node wall-clock rollback can never
    // make the lease look live.
    let now = self.clock.now_ms(Instant::now());
    let mut pending_li: SmallVec<[SchemaFence; 4]> = SmallVec::new();
    for &fence in &self.schema_fence_li {
      if let Some(validator) = &self.schema_validator
        && validator.check(&fence, now).is_ok()
      {
        continue;
      }
      pending_li.push(fence);
    }
    if pending_li.is_empty() {
      return Ok(());
    }
    let result = check_schema_fence_batch(&self.backend, &pending_li, self.budget).await;
    if let Err(err) = result {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(Error::from(err));
    }
    Ok(())
  }

  /// Returns whether any serializable point or predicate read was recorded.
  #[inline]
  fn has_read_set(&self) -> bool {
    self
      .write_ref()
      .is_some_and(|state| !state.read_key_li.is_empty() || !state.range_epoch_li.is_empty())
  }

  /// Collects every written or flushed key that must stay out of read-set locks.
  fn collect_staged_written_li(&self) -> HashSet<KeyBuf> {
    if !self.isolation.is_serializable() {
      return HashSet::new();
    }
    let Some(state) = self.write_ref() else {
      return HashSet::new();
    };
    let mut out: HashSet<KeyBuf> = state.overlay.keys().cloned().collect();
    out.extend(state.staged_key_li.iter().cloned());
    out.extend(state.flushed.keys().cloned());
    out
  }

  /// Stages serializable epoch bumps and read-set locks after overlay handoff.
  async fn finish_ssi_staging(&mut self, written_li: &HashSet<KeyBuf>) -> Result<()> {
    if self.isolation.is_serializable() {
      if let Err(err) = self.stage_ssi_write().await {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err);
      }
      if let Err(err) = self.lock_read_set(written_li).await {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err);
      }
    }
    self.lifecycle = TxnLifecycle::Staged { ssi_done: true };
    Ok(())
  }

  /// Drives `KvTxn::commit` while guarding against cancelled commit attempts.
  async fn commit_staged(&mut self) -> Result<TxnOutcome> {
    let range_check = self.isolation.is_serializable()
      && self
        .write_ref()
        .is_some_and(|state| !state.range_epoch_li.is_empty());
    let start_ts = self.start_ts();
    if range_check
      && let Some(state) = self.write.as_deref()
      && let Err(err) =
        ssi::validate_range_epochs(&self.backend, &state.range_epoch_li, start_ts, self.budget)
          .await
    {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(err);
    }
    let deadline = match budget_deadline(self.budget) {
      Ok(deadline) => deadline,
      Err(err) => {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err);
      }
    };
    let Some(txn) = self.txn.take() else {
      self.lifecycle = TxnLifecycle::Undetermined;
      return Err(undetermined_err());
    };
    let mut guard = CommitAttemptGuard::arm(&mut self.lifecycle);
    let result = cold_stack(txn.commit(deadline)).await;
    guard.disarm();
    drop(guard);
    match result {
      Ok(outcome) => {
        let commit_ts = hlc_to_tso_u64(outcome.commit_ts)?;
        self.commit_ts = Some(commit_ts);
        Ok(self.finish_committed(commit_ts))
      }
      Err(err) => {
        if matches!(err, KvErr::Unavailable(_) | KvErr::Internal(_)) {
          self.lifecycle = TxnLifecycle::Undetermined;
        } else {
          self.lifecycle = TxnLifecycle::Failed;
        }
        Err(commit_error(err))
      }
    }
  }

  /// Finishes a transaction that wrote nothing.
  async fn finish_read_only(&mut self, start_ts: u64) -> Result<TxnOutcome> {
    if let Some(txn) = self.txn.take()
      && let Err(err) = txn.rollback().await
    {
      self.lifecycle = TxnLifecycle::Failed;
      return Err(err.into());
    }
    Ok(self.finish_committed(start_ts))
  }

  /// Drains notices and usage and returns the session to idle.
  fn finish_committed(&mut self, commit_ts: u64) -> TxnOutcome {
    let notice_li = take(&mut self.notice_li);
    let usage = self.take_usage();
    self.clear_local();
    self.lifecycle = TxnLifecycle::Idle;
    TxnOutcome {
      commit_ts,
      notice_li,
      usage,
    }
  }

  /// Rolls the transaction back and releases every held lock immediately.
  pub async fn rollback(&mut self) -> Result<()> {
    if self.lifecycle == TxnLifecycle::Idle {
      self.clear_local();
      return Ok(());
    }
    if self.lifecycle == TxnLifecycle::Undetermined {
      self.clear_local();
      self.lifecycle = TxnLifecycle::Idle;
      return Err(undetermined_err());
    }
    if self.commit_ts.is_some() {
      self.clear_local();
      self.lifecycle = TxnLifecycle::Idle;
      return Err(Error::Kv(KvErr::Unavailable(
        "transaction is already committed".into(),
      )));
    }
    if let Some(txn) = self.txn.take()
      && let Err(err) = txn.rollback().await
    {
      if self.lifecycle == TxnLifecycle::Active {
        self.lifecycle = TxnLifecycle::Failed;
      }
      return Err(err.into());
    }
    self.clear_local();
    self.lifecycle = TxnLifecycle::Idle;
    Ok(())
  }

  /// Restarts a fresh transaction after an implicit commit.
  async fn restart(&mut self) -> Result<()> {
    let deadline = budget_deadline(self.budget)?;
    let txn = self.backend.begin(deadline).await?;
    let raw_ts = hlc_to_tso_u64(txn.start_ts())?;
    let override_ts = self.snapshot_ts.filter(|&ts| ts != 0);
    let effective_ts = override_ts.unwrap_or(raw_ts);
    let clock = TsoClock::new(effective_ts, Instant::now());
    self.txn = Some(txn);
    self.start_ts = effective_ts;
    self.read_hlc = override_ts.map(tso_to_hlc_u64);
    self.commit_ts = None;
    self.clock = clock;
    self.lifecycle = TxnLifecycle::Active;
    self.stmt_ts = None;
    self.depth = 0;
    self.clear_local();
    Ok(())
  }

  /// Syncs a staged transaction whose KV commit attempt already ran.
  pub(super) fn sync_undetermined(&mut self) {
    if matches!(self.lifecycle, TxnLifecycle::Staged { .. })
      && self.txn.is_none()
      && self.commit_ts.is_none()
    {
      self.lifecycle = TxnLifecycle::Undetermined;
    }
  }

  /// Rejects statements once the transaction failed, staged, or a deadline expired.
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
    let now = Instant::now();
    if self.idle_deadline.is_some_and(|deadline| deadline <= now) {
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

  /// Drops every local savepoint and read-set artefact.
  fn clear_local(&mut self) {
    self.write = None;
    self.savepoint_log = None;
    self.notice_li.clear();
    // Fences guard the descriptor versions the finished transaction read. A
    // restarted transaction binds fresh descriptors, so the old fences must not
    // re-validate the post-DDL commit against a stale version.
    self.schema_fence_li.clear();
    self.usage_stack.clear();
    self.usage_total = RawUsageDelta::default();
    self.depth = 0;
    self.outer_lock_lost = false;
    self.stmt_ts = None;
    self.write_xid = None;
  }
}
