//! SQL transaction router: pessimistic locks, pipelined DML, `SAVEPOINT`,
//! statement-level `READ COMMITTED` snapshots and distributed serializable
//! validation.
//!
//! The router owns the local mutation overlay, the savepoint stack and the
//! read/predicate sets. TiKV only sees a lock or a prewrite when the SQL layer
//! is actually ready for it, so an `EXCEPTION` block can roll back a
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
use anydb_kv::{CommitCheckErr, KvClient, KvError, ReadMode, TiKvClient, TiKvTxn, TxnCfg};
use anydb_tuple::KeyBuf;
use commit_util::{CommitAttemptGuard, check_schema_fence_batch, commit_error};
use hipstr::LocalHipStr;
use ihash::{HashSet, HashSetExt};
use overlay::{SavepointLog, TxnWriteState};
use smallvec::SmallVec;
use types::{
  IsolationLevel, Notice, STAGED_WRITE_FORBIDDEN, SqlTxnCfg, TsoClock, TxnDdlPolicy, TxnLifecycle,
  TxnOutcome, TxnStateTag, UNDETERMINED_COMMIT_MSG,
};

use crate::error::{Error, Result};

/// One inline savepoint usage entry: depth, storage byte delta and write rows.
type UsageEntry = (u32, i64, u64);

/// One SQL transaction over a static KV client.
///
/// The client defaults to the production TiKV client; every method works for
/// any [`KvClient`].
pub struct SqlTxn<B: KvClient = TiKvClient> {
  txn: TiKvTxn<B>,
  backend: B,
  kv_cfg: TxnCfg,
  snapshot_ts: Option<u64>,
  isolation: IsolationLevel,
  lifecycle: TxnLifecycle,
  budget: TimeoutBudget,
  idle_deadline: Option<Instant>,
  lock_wait_ms: u64,
  enable_rc_check_ts: bool,
  request_source: Option<LocalHipStr<'static>>,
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
  /// Physical sidecar key prefixes whose writes were registered by the caller.
  sidecar_prefix_li: Vec<Vec<u8>>,
  outer_lock_lost: bool,
}

impl<B: KvClient> SqlTxn<B> {
  /// Starts a transaction over one KV backend.
  ///
  /// The backend already carries its keyspace, so an injected simulator and a
  /// real TiKV cluster share this single entry point.
  pub async fn begin(backend: B, cfg: SqlTxnCfg) -> Result<Self> {
    Self::begin_with_start_ts(backend, cfg, 0).await
  }

  /// Starts a transaction over one KV backend using a prefetched `start_ts`.
  ///
  /// Reuses [`TiKvTxn::begin_at`] and unified initialization while skipping a
  /// duplicate `tso()` RPC when `start_ts` is non-zero.
  pub async fn begin_with_start_ts(backend: B, mut cfg: SqlTxnCfg, start_ts: u64) -> Result<Self> {
    if cfg.isolation == IsolationLevel::ReadCommitted && cfg.enable_rc_check_ts {
      cfg.kv.read_mode = ReadMode::RcCheckTs;
    }
    let effective_ts = if start_ts != 0 {
      start_ts
    } else {
      cfg.snapshot_ts.unwrap_or(0)
    };
    let txn = TiKvTxn::begin_at(backend.clone(), cfg.kv, cfg.budget, effective_ts).await?;
    Ok(Self::new(txn, backend, cfg))
  }

  /// Wraps a started transaction.
  fn new(txn: TiKvTxn<B>, backend: B, cfg: SqlTxnCfg) -> Self {
    let request_source = cfg.request_source.clone();
    let txn = match request_source.clone() {
      Some(source) => txn.with_request_source(source),
      None => txn,
    };
    let clock = TsoClock::new(txn.start_ts(), Instant::now());
    Self {
      txn,
      backend,
      kv_cfg: cfg.kv,
      snapshot_ts: cfg.snapshot_ts,
      isolation: cfg.isolation,
      lifecycle: TxnLifecycle::Active,
      budget: cfg.budget,
      idle_deadline: cfg.idle_deadline,
      lock_wait_ms: cfg.lock_wait_ms,
      enable_rc_check_ts: cfg.enable_rc_check_ts,
      request_source,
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
      sidecar_prefix_li: Vec::new(),
      outer_lock_lost: false,
    }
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

  /// API v2 keyspace identifier backing this transaction.
  #[inline]
  pub fn keyspace_id(&self) -> KeyspaceId {
    self.backend.keyspace().id()
  }

  /// Transaction start timestamp.
  #[inline]
  pub fn start_ts(&self) -> u64 {
    self.txn.start_ts()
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
    self.txn.set_budget(budget);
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
    if storage_byte_delta == 0 && write_row_cnt == 0 {
      return;
    }
    self.usage_total.storage_byte_delta = self
      .usage_total
      .storage_byte_delta
      .saturating_add(storage_byte_delta);
    self.usage_total.write_row_cnt = self.usage_total.write_row_cnt.saturating_add(write_row_cnt);
    let depth = u32::from(self.depth);
    if let Some(last) = self.usage_stack.last_mut()
      && last.0 == depth
    {
      last.1 = last.1.saturating_add(storage_byte_delta);
      last.2 = last.2.saturating_add(write_row_cnt);
      return;
    }
    self
      .usage_stack
      .push((depth, storage_byte_delta, write_row_cnt));
  }

  /// Records one raw scalar delta at the current savepoint depth.
  #[inline]
  pub fn record_usage(&mut self, delta: RawUsageDelta) {
    self.record_usage_delta(delta.storage_byte_delta, delta.write_row_cnt);
  }

  /// Uncommitted scalar usage of the whole transaction.
  #[inline]
  pub const fn usage_pending(&self) -> RawUsageDelta {
    self.usage_total
  }

  /// Rebuilds the running total after a savepoint truncation.
  fn recompute_usage_total(&mut self) {
    let mut total = RawUsageDelta::default();
    for &(_, storage_byte_delta, write_row_cnt) in &self.usage_stack {
      total.storage_byte_delta = total.storage_byte_delta.saturating_add(storage_byte_delta);
      total.write_row_cnt = total.write_row_cnt.saturating_add(write_row_cnt);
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
        let (_, storage, rows) = self.usage_stack.remove(index);
        if let Some(prev) = self.usage_stack.get_mut(index - 1) {
          prev.1 = prev.1.saturating_add(storage);
          prev.2 = prev.2.saturating_add(rows);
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

  /// Whether a pipelined chunk already reached TiKV.
  #[inline]
  pub fn is_flushed(&self) -> bool {
    self.txn.state().is_flushed()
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
      TxnLifecycle::Undetermined => {
        return Err(Error::Kv(KvError::RegionError(UNDETERMINED_COMMIT_MSG)));
      }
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
      TxnLifecycle::Undetermined => Err(Error::Kv(KvError::RegionError(UNDETERMINED_COMMIT_MSG))),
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
      TxnLifecycle::Undetermined => {
        return Err(Error::Kv(KvError::RegionError(UNDETERMINED_COMMIT_MSG)));
      }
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
    let has_flushed = self.txn.state().is_flushed();
    let has_kv_write = !self.txn.state().mutation_li().is_empty();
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
    if let Some(commit_ts) = self.txn.state().commit_ts() {
      return Ok(Some(self.finish_committed(commit_ts)));
    }
    if !self.txn.state().is_active() {
      self.lifecycle = TxnLifecycle::Undetermined;
      return Err(Error::Kv(KvError::RegionError(UNDETERMINED_COMMIT_MSG)));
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
    let mut out: HashSet<KeyBuf> = self
      .write_ref()
      .map(|state| state.overlay.keys().cloned().collect())
      .unwrap_or_default();
    out.extend(
      self
        .txn
        .state()
        .mutation_li()
        .iter()
        .map(|entry| KeyBuf::from_slice(&entry.key)),
    );
    out.extend(
      self
        .txn
        .state()
        .flushed_key_li()
        .iter()
        .map(|key| KeyBuf::from_slice(key)),
    );
    out
  }

  /// Stages serializable epoch bumps and read-set locks after overlay handoff.
  async fn finish_ssi_staging(&mut self, written_li: &HashSet<KeyBuf>) -> Result<()> {
    if self.isolation.is_serializable() {
      if let Err(err) = self.stage_ssi_write().await {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err);
      }
      if let Err(err) = self.lock_read_set(written_li) {
        self.lifecycle = TxnLifecycle::Failed;
        return Err(err);
      }
    }
    self.lifecycle = TxnLifecycle::Staged { ssi_done: true };
    Ok(())
  }

  /// Drives `commit_in_place` while guarding against cancelled commit attempts.
  async fn commit_staged(&mut self) -> Result<TxnOutcome> {
    let range_check = self.isolation.is_serializable()
      && self
        .write_ref()
        .is_some_and(|state| !state.range_epoch_li.is_empty());
    let start_ts = self.start_ts();
    let budget = self.budget;
    let mut guard = CommitAttemptGuard::arm(&mut self.txn, &mut self.lifecycle);
    let result = if range_check {
      let backend = &self.backend;
      let write = self.write.as_deref();
      let request_source = &self.request_source;
      cold_stack(guard.txn.commit_in_place_checked(true, || async move {
        if let Some(state) = write {
          ssi::validate_range_epochs(
            backend,
            &state.range_epoch_li,
            start_ts,
            budget,
            request_source,
          )
          .await?;
        }
        Ok(())
      }))
      .await
    } else {
      cold_stack(guard.txn.commit_in_place())
        .await
        .map_err(CommitCheckErr::Kv)
    };
    guard.disarm();
    drop(guard);
    match result {
      Ok(outcome) => Ok(self.finish_committed(outcome.commit_ts)),
      Err(CommitCheckErr::Check(err)) => {
        self.lifecycle = TxnLifecycle::Failed;
        Err(err)
      }
      Err(CommitCheckErr::Kv(err)) => {
        if !self.txn.state().is_active()
          && self.txn.state().commit_ts().is_none()
          && !matches!(err, KvError::TxnNotFound | KvError::TxnLockNotFound)
        {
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
    if let Err(err) = self.txn.rollback_in_place().await {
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
    let result = if self.txn.state().commit_ts().is_some() {
      Err(KvError::RegionError("transaction is already committed"))
    } else {
      self.txn.rollback_in_place().await
    };
    if let Err(err) = result {
      if self.txn.state().is_active() {
        // Keep local state and stay non-idle so rollback can be retried.
        if self.lifecycle == TxnLifecycle::Active {
          self.lifecycle = TxnLifecycle::Failed;
        }
      } else {
        self.clear_local();
        self.lifecycle = TxnLifecycle::Idle;
      }
      return Err(err.into());
    }
    self.clear_local();
    self.lifecycle = TxnLifecycle::Idle;
    Ok(())
  }

  /// Restarts a fresh transaction after an implicit commit.
  async fn restart(&mut self) -> Result<()> {
    let start_ts = self.snapshot_ts.unwrap_or(0);
    let mut txn =
      TiKvTxn::begin_at(self.backend.clone(), self.kv_cfg, self.budget, start_ts).await?;
    if let Some(source) = self.request_source.clone() {
      txn = txn.with_request_source(source);
    }
    let clock = TsoClock::new(txn.start_ts(), Instant::now());
    self.txn = txn;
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
      && !self.txn.state().is_active()
      && self.txn.state().commit_ts().is_none()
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
      TxnLifecycle::Undetermined => {
        return Err(Error::Kv(KvError::RegionError(UNDETERMINED_COMMIT_MSG)));
      }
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
    self.sidecar_prefix_li.clear();
    self.depth = 0;
    self.outer_lock_lost = false;
    self.stmt_ts = None;
    self.write_xid = None;
  }
}
