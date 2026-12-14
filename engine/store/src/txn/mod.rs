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
mod lock_savepoint;
mod lock_util;
mod merge;
mod overlay;
mod read;
mod ssi;
pub(crate) mod types;

use std::{mem::take, rc::Rc, time::Instant};

use anydb_base::{TableId, TimeoutBudget, TimeoutKind, cold_stack};
use anydb_catalog::{SchemaFence, SchemaValidator, check_schema_fence};
use anydb_kv::{KvClient, KvError, ReadMode, TiKvClient, TiKvTxn, TxnCfg};
use anydb_tuple::KeyBuf;
use hipstr::LocalHipStr;
use ihash::{HashSet, HashSetExt};
use overlay::{SavepointLog, TxnWriteState};
use types::{
  IsolationLevel, Notice, SqlTxnCfg, TsoClock, TxnDdlPolicy, TxnOutcome, TxnStateTag, TxnUsageBuf,
  UsageDelta,
};

use crate::error::{Error, Result};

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
  state: TxnStateTag,
  budget: TimeoutBudget,
  idle_deadline: Option<Instant>,
  lock_wait_ms: u64,
  enable_rc_check_ts: bool,
  request_source: Option<LocalHipStr<'static>>,
  schema_validator: Option<Rc<SchemaValidator>>,
  schema_fence_li: Vec<SchemaFence>,
  stmt_ts: Option<u64>,
  /// Physical-millisecond projection anchored at the newest observed TSO.
  clock: TsoClock,
  depth: u16,
  write: Option<Box<TxnWriteState>>,
  savepoint_log: Option<Box<SavepointLog>>,
  notice_li: Vec<Notice>,
  usage: TxnUsageBuf,
  outer_lock_lost: bool,
}

impl<B: KvClient> SqlTxn<B> {
  /// Starts a transaction over one KV backend.
  ///
  /// The backend already carries its keyspace, so an injected simulator and a
  /// real TiKV cluster share this single entry point.
  pub async fn begin(backend: B, mut cfg: SqlTxnCfg) -> Result<Self> {
    if cfg.isolation == IsolationLevel::ReadCommitted && cfg.enable_rc_check_ts {
      cfg.kv.read_mode = ReadMode::RcCheckTs;
    }
    let txn = TiKvTxn::begin_at(
      backend.clone(),
      cfg.kv,
      cfg.budget,
      cfg.snapshot_ts.unwrap_or(0),
    )
    .await?;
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
      state: TxnStateTag::Active,
      budget: cfg.budget,
      idle_deadline: cfg.idle_deadline,
      lock_wait_ms: cfg.lock_wait_ms,
      enable_rc_check_ts: cfg.enable_rc_check_ts,
      request_source,
      schema_validator: None,
      schema_fence_li: cfg.schema_fence.into_iter().collect(),
      stmt_ts: None,
      clock,
      depth: 0,
      write: None,
      savepoint_log: None,
      notice_li: Vec::new(),
      usage: TxnUsageBuf::new(),
      outer_lock_lost: false,
    }
  }

  /// Current PostgreSQL status marker.
  #[inline]
  pub const fn state_tag(&self) -> TxnStateTag {
    self.state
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
  pub const fn set_budget(&mut self, budget: TimeoutBudget) {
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

  /// Savepoint-safe logical storage accounting.
  #[inline]
  pub const fn usage(&self) -> &TxnUsageBuf {
    &self.usage
  }

  /// Records one logical storage change at the current depth.
  #[inline]
  pub fn record_usage(&mut self, delta: UsageDelta) {
    self.usage.record(self.depth, delta);
  }

  /// Uncommitted logical storage change of the whole transaction.
  #[inline]
  pub fn usage_pending(&self) -> UsageDelta {
    self.usage.pending()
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
    if self.state == TxnStateTag::Active {
      self.state = TxnStateTag::Failed;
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
    match self.state {
      TxnStateTag::Failed => return Err(Error::InFailedTransaction),
      TxnStateTag::Idle => {
        self.restart().await?;
        return Ok(None);
      }
      TxnStateTag::Active => {}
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
    match self.state {
      TxnStateTag::Failed => Err(Error::InFailedTransaction),
      TxnStateTag::Idle => Ok(None),
      TxnStateTag::Active => self.commit().await.map(Some),
    }
  }

  /// Commits the transaction, validating the serializable read set first.
  pub async fn commit(&mut self) -> Result<TxnOutcome> {
    if let Some(outcome) = self.stage_before_commit().await? {
      return Ok(outcome);
    }
    match cold_stack(self.txn.commit_in_place()).await {
      Ok(outcome) => {
        let notice_li = take(&mut self.notice_li);
        let usage = self.usage.commit();
        self.clear_local();
        self.state = TxnStateTag::Idle;
        Ok(TxnOutcome {
          commit_ts: outcome.commit_ts,
          notice_li,
          usage,
        })
      }
      Err(err) => {
        self.state = TxnStateTag::Failed;
        Err(commit_error(err))
      }
    }
  }

  /// Validates the read set and stages every local write.
  ///
  /// Returns a finished outcome for a read-only transaction, or `None` when the
  /// caller must still commit the staged mutations.
  async fn stage_before_commit(&mut self) -> Result<Option<TxnOutcome>> {
    match self.state {
      TxnStateTag::Failed => return Err(Error::InFailedTransaction),
      TxnStateTag::Idle => return Err(Error::NotActive),
      TxnStateTag::Active => {}
    }
    self.guard()?;
    // Lease liveness must be judged at commit time, never at the transaction
    // start: a long transaction can outlive the lease it started under, and a
    // descriptor proof taken then would let this commit bypass the fence the
    // DDL applied while the node was considered dead. The projection clock is
    // anchored at the newest TSO this transaction observed and advanced with
    // the local monotonic elapsed time, so a node wall-clock rollback can never
    // make the lease look live.
    let now = self.clock.now_ms(Instant::now());
    let mut pos = 0;
    while pos < self.schema_fence_li.len() {
      let fence = self.schema_fence_li[pos];
      pos += 1;
      if let Some(validator) = &self.schema_validator
        && validator.check(&fence, now).is_ok()
      {
        continue;
      }
      let result = check_schema_fence(&self.backend, &fence, self.budget).await;
      self.settle(result.map_err(Error::from))?;
    }
    let start_ts = self.start_ts();
    let has_read_set = self
      .write_ref()
      .is_some_and(|state| !state.read_key_li.is_empty() || !state.epoch_read_li.is_empty());
    if self.isolation.is_serializable()
      && has_read_set
      && let Err(err) = self.validate_ssi(start_ts).await
    {
      self.state = TxnStateTag::Failed;
      return Err(err);
    }
    let written_li: HashSet<KeyBuf> = if self.isolation.is_serializable() {
      let mut out: HashSet<KeyBuf> = self
        .write_ref()
        .map(|state| state.overlay.keys().cloned().collect())
        .unwrap_or_default();
      out.extend(
        self
          .txn
          .state()
          .flushed_key_li()
          .iter()
          .map(|key| KeyBuf::from_slice(key)),
      );
      out
    } else {
      HashSet::new()
    };
    let write_n = match self.stage_overlay() {
      Ok(cnt) => cnt,
      Err(err) => {
        self.state = TxnStateTag::Failed;
        return Err(err);
      }
    };
    let has_flushed = self.txn.state().is_flushed();
    let ssi_read_only = self.isolation.is_serializable()
      && write_n == 0
      && !has_flushed
      && self
        .write_ref()
        .is_some_and(|state| !state.read_key_li.is_empty() || !state.epoch_read_li.is_empty());
    if write_n == 0 && !has_flushed && !ssi_read_only {
      return Ok(Some(self.finish_read_only(start_ts).await?));
    }
    // A read-only serializable transaction has no writes to protect; the
    // validated read set is enough.
    if ssi_read_only {
      return Ok(Some(self.finish_read_only(start_ts).await?));
    }
    if self.isolation.is_serializable() {
      if let Err(err) = self.stage_ssi_write().await {
        self.state = TxnStateTag::Failed;
        return Err(err);
      }
      if let Err(err) = self.lock_read_set(&written_li) {
        self.state = TxnStateTag::Failed;
        return Err(err);
      }
    }
    Ok(None)
  }

  /// Finishes a transaction that wrote nothing.
  async fn finish_read_only(&mut self, start_ts: u64) -> Result<TxnOutcome> {
    if let Err(err) = self.txn.rollback_in_place().await {
      self.state = TxnStateTag::Failed;
      return Err(err.into());
    }
    let notice_li = take(&mut self.notice_li);
    let usage = self.usage.commit();
    self.clear_local();
    self.state = TxnStateTag::Idle;
    Ok(TxnOutcome {
      commit_ts: start_ts,
      notice_li,
      usage,
    })
  }

  /// Rolls the transaction back and releases every held lock immediately.
  pub async fn rollback(&mut self) -> Result<()> {
    let result = self.txn.rollback_in_place().await;
    self.clear_local();
    self.state = TxnStateTag::Idle;
    Ok(result?)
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
    self.state = TxnStateTag::Active;
    self.stmt_ts = None;
    self.depth = 0;
    self.clear_local();
    Ok(())
  }

  /// Rejects statements once the transaction failed or a deadline expired.
  fn guard(&mut self) -> Result<()> {
    match self.state {
      TxnStateTag::Failed => return Err(Error::InFailedTransaction),
      TxnStateTag::Idle => return Err(Error::NotActive),
      TxnStateTag::Active => {}
    }
    if self.idle_deadline.is_none() && self.budget.effective_deadline().is_none() {
      return Ok(());
    }
    let now = Instant::now();
    if self.idle_deadline.is_some_and(|deadline| deadline <= now) {
      self.state = TxnStateTag::Failed;
      return Err(Error::Timeout(TimeoutKind::IdleInTransaction));
    }
    if let Some(kind) = self.budget.expired_kind(now) {
      self.state = TxnStateTag::Failed;
      return Err(Error::Timeout(kind));
    }
    Ok(())
  }

  /// Marks the transaction failed when an operation returns an error.
  fn settle<T>(&mut self, result: Result<T>) -> Result<T> {
    if result.is_err() && self.state == TxnStateTag::Active {
      self.state = TxnStateTag::Failed;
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
    self.usage.rollback();
    self.depth = 0;
    self.outer_lock_lost = false;
    self.stmt_ts = None;
  }
}

/// Maps a failed commit onto `40001` unless a deadline fired first.
fn commit_error(err: KvError) -> Error {
  match err {
    KvError::Conflict | KvError::KeyLocked(_) => {
      Error::Serialization("transaction commit conflict")
    }
    other => Error::from(other),
  }
}
