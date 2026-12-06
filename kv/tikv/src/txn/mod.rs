//! Percolator transaction state machine for TiKV 9.
//!
//! The same state machine drives the real gRPC client and the deterministic
//! mock cluster: mutations are buffered locally, pessimistic locks are leased
//! and heartbeated, short transactions use one-phase commit, and bounded
//! multi-region transactions may use async commit.

mod commit;
mod heartbeat;
mod lock;

use std::{
  cell::RefCell,
  mem::{size_of, take},
  rc::Rc,
};

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_kv_proto::kvrpcpb::{Assertion, IsolationLevel, PessimisticAction};
use hio::sync::AbortSource;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet};

use crate::{
  backend::KvClient,
  error::{KvError, KvResult},
  keyspace::KeyspaceCodec,
  mock::{MockCluster, MockTiKvClient},
  real::TiKvClient,
};

/// Commit shape chosen at commit time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitKind {
  /// Prewrite and commit were fused into one round.
  OnePc,
  /// Async commit with a client-selected commit timestamp.
  AsyncCommit,
  /// Classic two-phase commit.
  TwoPc,
}

/// Result of a successful commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitOutcome {
  /// Commit timestamp.
  pub commit_ts: u64,
  /// Commit shape that succeeded.
  pub kind: CommitKind,
}

/// Fast commit shapes a buffered transaction is eligible for before prewrite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitPlan {
  /// One-phase commit may be attempted.
  pub one_pc: bool,
  /// Async commit may be attempted.
  pub async_commit: bool,
}

impl CommitPlan {
  /// Selects the strongest safe shape for `total` keys over `region_cnt` regions.
  ///
  /// A pipelined transaction already persisted its locks, so neither fast shape
  /// is legal. Otherwise a single-region transaction within
  /// [`ONE_PC_MAX_MUTATION_CNT`] takes 1PC, and the remaining bounded
  /// transaction takes async commit. Callers still clear `one_pc` when a held
  /// lock has no matching prewrite mutation.
  pub const fn select(flushed: bool, region_cnt: usize, total: usize) -> Self {
    if flushed {
      return Self {
        one_pc: false,
        async_commit: false,
      };
    }
    let one_pc = region_cnt <= 1 && total <= ONE_PC_MAX_MUTATION_CNT;
    Self {
      one_pc,
      async_commit: !one_pc && total <= ASYNC_COMMIT_MAX_MUTATION_CNT,
    }
  }

  /// Whether either fast path applies.
  #[inline]
  pub const fn is_fast(self) -> bool {
    self.one_pc || self.async_commit
  }
}

/// Default transaction lease when no policy ceiling is configured.
pub const DEFAULT_LOCK_TTL_MS: u64 = 60_000;
/// Default async commit upper-bound offset from the start timestamp.
pub const ASYNC_COMMIT_OFFSET_MS: u64 = 5_000;
/// Largest mutation count still eligible for one-phase commit.
pub const ONE_PC_MAX_MUTATION_CNT: usize = 64;
/// Largest mutation count still eligible for async commit.
pub const ASYNC_COMMIT_MAX_MUTATION_CNT: usize = 512;
/// TiKV caps one pessimistic wait at its `wait-for-lock-timeout` default.
pub const MAX_WAIT_PER_ATTEMPT_MS: u64 = 1_000;
/// Message reported when a commit was issued but its outcome is unknown.
const UNDETERMINED_COMMIT: &str = "transaction commit is undetermined";

/// Transaction concurrency mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnMode {
  /// Buffered writes with optimistic conflict detection.
  Optimistic,
  /// Locks acquired before writes.
  Pessimistic,
}

/// Read routing mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadMode {
  /// Read from the region leader.
  Leader,
  /// Allow a follower replica to serve the read.
  Follower,
  /// Read at a stale timestamp from a follower.
  StaleRead,
  /// Read committed with a timestamp check on the leader.
  RcCheckTs,
}

impl ReadMode {
  /// Whether the request asks for a follower replica.
  #[inline]
  pub const fn is_follower(self) -> bool {
    matches!(self, Self::Follower)
  }

  /// Whether the request asks for a stale read.
  #[inline]
  pub const fn is_stale(self) -> bool {
    matches!(self, Self::StaleRead)
  }

  /// Isolation level carried by the request context.
  #[inline]
  pub const fn isolation_level(self) -> i32 {
    match self {
      Self::RcCheckTs => IsolationLevel::RcCheckTs as i32,
      _ => IsolationLevel::Si as i32,
    }
  }
}

/// Kind of one buffered mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutOp {
  /// Write a value.
  Put,
  /// Delete a key.
  Delete,
  /// Acquire a lock without writing a value.
  Lock,
  /// Acquire a shared lock (`FOR KEY SHARE`) without writing a value.
  SharedLock,
}

/// One mutation buffered by the transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MutationEntry {
  /// Mutation kind.
  pub op: MutOp,
  /// Logical key.
  pub key: Vec<u8>,
  /// Value written by a put.
  pub value: Vec<u8>,
  /// Value assertion attached to the prewrite.
  pub assertion: Option<Assertion>,
  /// Per-key pessimistic action of the prewrite.
  pub pessimistic_action: Option<PessimisticAction>,
  /// `for_update_ts` constraint of a forced lock, when known.
  pub for_update_ts_constraint: Option<u64>,
}

impl MutationEntry {
  /// Builds a put mutation.
  pub fn put(key: &[u8], value: &[u8]) -> Self {
    Self::new(MutOp::Put, key, value)
  }

  /// Builds a delete mutation.
  pub fn delete(key: &[u8]) -> Self {
    Self::new(MutOp::Delete, key, &[])
  }

  /// Builds a shared-lock-only mutation.
  pub fn shared_lock(key: &[u8]) -> Self {
    Self::new(MutOp::SharedLock, key, &[])
  }

  /// Builds a lock-only mutation.
  pub fn lock(key: &[u8]) -> Self {
    Self::new(MutOp::Lock, key, &[])
  }

  fn new(op: MutOp, key: &[u8], value: &[u8]) -> Self {
    Self {
      op,
      key: key.to_vec(),
      value: value.to_vec(),
      assertion: None,
      pessimistic_action: None,
      for_update_ts_constraint: None,
    }
  }

  /// Attaches a value assertion.
  pub fn with_assertion(mut self, assertion: Assertion) -> Self {
    self.assertion = Some(assertion);
    self
  }

  /// Attaches a per-key pessimistic action.
  pub fn with_pessimistic_action(mut self, action: PessimisticAction) -> Self {
    self.pessimistic_action = Some(action);
    self
  }

  /// Attaches a `for_update_ts` constraint.
  pub fn with_for_update_ts(mut self, ts: u64) -> Self {
    self.for_update_ts_constraint = Some(ts);
    self
  }

  /// Value this mutation writes, or `None` for delete and lock-only.
  #[inline]
  pub fn write_value(&self) -> Option<Vec<u8>> {
    match self.op {
      MutOp::Put => Some(self.value.clone()),
      MutOp::Delete | MutOp::Lock | MutOp::SharedLock => None,
    }
  }
}

/// Configuration shared by both transaction implementations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxnCfg {
  /// Concurrency mode.
  pub mode: TxnMode,
  /// Read routing mode.
  pub read_mode: ReadMode,
  /// Transaction source marker; `1..=15` for inbound replication, zero for SQL.
  pub txn_source: u64,
  /// Lease ceiling configured by the server.
  pub lock_ttl_cap_ms: u64,
  /// Effective transaction timeout, or zero for none.
  pub txn_timeout_ms: u64,
  /// Async commit upper-bound offset from the start timestamp.
  pub async_commit_offset_ms: u64,
  /// Wait for active competing locks instead of stealing them in mock simulation.
  pub wait_on_active_lock: bool,
  /// Disable the one-phase commit fast path even when otherwise eligible.
  pub forbid_one_pc: bool,
}

impl TxnCfg {
  /// Optimistic read/write defaults for ordinary SQL.
  #[inline]
  pub const fn new() -> Self {
    Self {
      mode: TxnMode::Optimistic,
      read_mode: ReadMode::Leader,
      txn_source: 0,
      lock_ttl_cap_ms: DEFAULT_LOCK_TTL_MS,
      txn_timeout_ms: 0,
      async_commit_offset_ms: ASYNC_COMMIT_OFFSET_MS,
      wait_on_active_lock: false,
      forbid_one_pc: false,
    }
  }

  /// Optimistic configuration for an already validated internal write batch.
  #[inline]
  pub const fn optimistic() -> Self {
    Self::new()
  }

  /// Effective lock lease: `min(transaction_timeout, lock_ttl_cap)`.
  #[inline]
  pub fn lock_ttl_ms(&self) -> u64 {
    let cap = if self.lock_ttl_cap_ms == 0 {
      DEFAULT_LOCK_TTL_MS
    } else {
      self.lock_ttl_cap_ms
    };
    if self.txn_timeout_ms == 0 {
      cap
    } else {
      self.txn_timeout_ms.min(cap)
    }
  }
}

impl Default for TxnCfg {
  fn default() -> Self {
    Self::new()
  }
}

/// Keys persisted by pipelined flushes.
///
/// Membership is answered by an exact `HashSet`, so a duplicate check on the
/// flush hot path is `O(1)` instead of scanning every key written so far. The
/// insertion-ordered list serves `first`/`clone_key_li` without a second
/// allocation.
#[derive(Debug, Clone, Default)]
pub(crate) struct FlushedKeySet {
  key_li: Vec<Vec<u8>>,
  key_set: HashSet<Vec<u8>>,
}

impl FlushedKeySet {
  /// Creates an empty set.
  pub fn new() -> Self {
    Self::default()
  }

  /// Records one persisted key, keeping only the first occurrence.
  pub fn insert(&mut self, key: Vec<u8>) {
    if self.key_set.insert(key.clone()) {
      self.key_li.push(key);
    }
  }

  /// Whether `key` was persisted by a flush.
  #[inline]
  pub fn contains(&self, key: &[u8]) -> bool {
    self.key_set.contains(key)
  }

  /// First persisted key, in flush order.
  #[inline]
  pub fn first(&self) -> Option<&Vec<u8>> {
    self.key_li.first()
  }

  /// Copies the persisted keys in flush order.
  #[inline]
  pub fn clone_key_li(&self) -> Vec<Vec<u8>> {
    self.key_li.clone()
  }

  /// Drops every recorded key.
  pub fn clear(&mut self) {
    self.key_li.clear();
    self.key_set.clear();
  }
}

/// State shared by the real and mock transactions.
#[derive(Debug, Clone)]
pub struct TxnState {
  /// Transaction start timestamp.
  pub start_ts: u64,
  /// Concurrency mode.
  pub mode: TxnMode,
  /// Read routing mode.
  pub read_mode: ReadMode,
  /// Primary logical key.
  pub primary: Option<Vec<u8>>,
  /// Buffered mutations that were not flushed yet.
  buffer: Vec<MutationEntry>,
  /// Latest buffer index per logical key for O(1) RYOW lookup.
  buffer_idx: HashMap<Vec<u8>, usize>,
  /// Logical keys pessimistically locked by this transaction.
  lock_li: Vec<Vec<u8>>,
  /// Set mirror of `lock_li` for O(1) lock deduplication.
  lock_set: HashSet<Vec<u8>>,
  /// Keys whose only held lock is a TiKV 9 shared lock.
  shared_lock_set: HashSet<Vec<u8>>,
  /// Logical keys already persisted by a pipelined flush.
  flushed_key_li: FlushedKeySet,
  /// Lease attached to every lock.
  pub lock_ttl_ms: u64,
  /// Transaction source marker.
  pub txn_source: u64,
  /// Nesting depth of `SAVEPOINT`.
  pub savepoint_depth: u32,
  /// Last pipelined flush generation; zero before the first flush.
  pub generation: u64,
  /// Current `for_update_ts` of a pessimistic transaction.
  pub for_update_ts: u64,
  /// Wait on active competing locks and retry write-conflict bumps when blocking.
  pub wait_on_active_lock: bool,
  /// Disable the one-phase commit fast path.
  pub forbid_one_pc: bool,
  /// Whether a pipelined flush already persisted part of the transaction.
  pub flushed: bool,
  /// Whether the transaction committed.
  pub committed: bool,
  /// Whether the transaction rolled back.
  pub rolled_back: bool,
  /// Whether a primary commit or one-phase prewrite was issued.
  pub commit_attempted: bool,
  /// Whether the issued commit may have landed but cannot be confirmed.
  pub commit_undetermined: bool,
}

impl TxnState {
  /// Creates the state of a fresh transaction.
  pub fn new(start_ts: u64, cfg: TxnCfg) -> Self {
    Self {
      start_ts,
      mode: cfg.mode,
      read_mode: cfg.read_mode,
      primary: None,
      buffer: Vec::new(),
      buffer_idx: HashMap::default(),
      lock_li: Vec::new(),
      lock_set: HashSet::default(),
      shared_lock_set: HashSet::default(),
      flushed_key_li: FlushedKeySet::new(),
      lock_ttl_ms: cfg.lock_ttl_ms(),
      txn_source: cfg.txn_source,
      savepoint_depth: 0,
      generation: 0,
      for_update_ts: start_ts,
      wait_on_active_lock: cfg.wait_on_active_lock,
      forbid_one_pc: cfg.forbid_one_pc,
      flushed: false,
      committed: false,
      rolled_back: false,
      commit_attempted: false,
      commit_undetermined: false,
    }
  }

  /// Logic keys pessimistically locked by this transaction.
  #[inline]
  pub fn lock_key_li(&self) -> &[Vec<u8>] {
    &self.lock_li
  }

  /// Buffered mutations pending prewrite or commit.
  #[inline]
  pub fn mutation_li(&self) -> &[MutationEntry] {
    &self.buffer
  }

  /// Whether `key` was already persisted by a pipelined flush.
  #[inline]
  pub fn is_flushed_key(&self, key: &[u8]) -> bool {
    self.flushed && self.flushed_key_li.contains(key)
  }

  /// Keys already persisted by a pipelined flush, in flush order.
  #[inline]
  pub fn flushed_key_li(&self) -> &[Vec<u8>] {
    &self.flushed_key_li.key_li
  }

  /// Heap bytes retained by buffered mutations.
  pub fn buffer_byte(&self) -> usize {
    self
      .buffer
      .iter()
      .map(|entry| entry.key.capacity().saturating_add(entry.value.capacity()))
      .sum::<usize>()
      .saturating_add(
        self
          .buffer
          .capacity()
          .saturating_mul(size_of::<MutationEntry>()),
      )
  }

  /// Whether `key` is currently locked by this transaction.
  #[inline]
  pub fn has_lock(&self, key: &[u8]) -> bool {
    self.lock_set.contains(key)
  }

  /// Whether the transaction still accepts work.
  #[inline]
  pub fn is_active(&self) -> bool {
    !self.committed && !self.rolled_back && !self.commit_undetermined
  }

  /// Sets the primary key when the transaction has none yet.
  ///
  /// `SELECT ... FOR UPDATE` can acquire a lock before any value is written;
  /// the caller supplies the first locked key so the pessimistic request has a
  /// primary without polluting the write buffer with a lock mutation.
  pub fn ensure_primary(&mut self, key: &[u8]) {
    if self.primary.is_none() {
      self.primary = Some(key.to_vec());
    }
  }

  /// Stops tracking locks released through a subtransaction rollback.
  pub fn forget_lock_li(&mut self, key_li: &[Vec<u8>]) {
    for key in key_li {
      self.lock_set.remove(key);
      self.shared_lock_set.remove(key);
    }
    self.lock_li.retain(|key| self.lock_set.contains(key));
    self.refresh_primary();
  }

  /// Drops a primary that is no longer owned by this transaction.
  ///
  /// A failed `NOWAIT` probe or a subtransaction rollback can leave `primary`
  /// pointing at a key this transaction no longer holds. TiKV uses the primary
  /// to resolve locks and roll back, so it must always be one of our own
  /// locked, buffered or flushed keys.
  pub fn refresh_primary(&mut self) {
    let Some(primary) = self.primary.as_ref() else {
      return;
    };
    let owned = self.lock_set.contains(primary)
      || self.buffer_idx.contains_key(primary)
      || self.flushed_key_li.contains(primary);
    if owned {
      return;
    }
    self.primary = self
      .lock_li
      .first()
      .or_else(|| self.buffer.first().map(|entry| &entry.key))
      .or_else(|| self.flushed_key_li.first())
      .cloned();
  }

  /// Records one mutation and remembers the first key as primary.
  ///
  /// Repeated writes to one key overwrite the earlier slot in place so a
  /// prewrite or async-commit commit never carries duplicate keys, while a
  /// previously attached assertion, pessimistic action or `for_update_ts`
  /// constraint is preserved.
  pub fn record(&mut self, entry: MutationEntry) -> KvResult<()> {
    self.ensure_active()?;
    if self.primary.is_none() {
      self.primary = Some(entry.key.clone());
    }
    if let Some(&idx) = self.buffer_idx.get(&entry.key) {
      let slot = &mut self.buffer[idx];
      let assertion = slot.assertion.or(entry.assertion);
      let pessimistic_action = slot.pessimistic_action.or(entry.pessimistic_action);
      let for_update_ts_constraint = slot
        .for_update_ts_constraint
        .or(entry.for_update_ts_constraint);
      *slot = entry;
      slot.assertion = assertion;
      slot.pessimistic_action = pessimistic_action;
      slot.for_update_ts_constraint = for_update_ts_constraint;
      return Ok(());
    }
    let idx = self.buffer.len();
    self.buffer_idx.insert(entry.key.clone(), idx);
    self.buffer.push(entry);
    Ok(())
  }

  #[inline]
  fn latest_buffered(&self, key: &[u8]) -> Option<&MutationEntry> {
    self
      .buffer_idx
      .get(key)
      .and_then(|&idx| self.buffer.get(idx))
  }

  fn take_buffer(&mut self) -> Vec<MutationEntry> {
    self.buffer_idx.clear();
    take(&mut self.buffer)
  }

  fn restore_buffer(&mut self, buffer: Vec<MutationEntry>) {
    self.buffer_idx.clear();
    for (idx, entry) in buffer.iter().enumerate() {
      self.buffer_idx.insert(entry.key.clone(), idx);
    }
    self.buffer = buffer;
  }

  fn clear_state(&mut self) {
    self.buffer.clear();
    self.buffer_idx.clear();
    self.flushed_key_li.clear();
    self.lock_li.clear();
    self.lock_set.clear();
    self.shared_lock_set.clear();
  }

  /// Records successfully acquired locks and whether they are shared.
  ///
  /// A later exclusive acquisition of the same key promotes it out of the
  /// shared set, so commit only treats a key as shared-only when no exclusive
  /// lock ever replaced the shared one.
  fn remember_lock_li(&mut self, key_li: &[Vec<u8>], shared: bool) {
    for key in key_li {
      if shared {
        // A shared acquisition never downgrades a key this transaction
        // already holds exclusively.
        if !self.lock_set.contains(key) || self.shared_lock_set.contains(key) {
          self.shared_lock_set.insert(key.clone());
        }
      } else {
        self.shared_lock_set.remove(key);
      }
      if self.lock_set.insert(key.clone()) {
        self.lock_li.push(key.clone());
      }
    }
  }

  /// Whether `key` is held through a shared lock and never through an
  /// exclusive one.
  #[inline]
  pub fn is_shared_lock(&self, key: &[u8]) -> bool {
    self.shared_lock_set.contains(key)
  }

  /// Whether pipelined flush is legal in the current state.
  #[inline]
  pub fn can_flush(&self) -> bool {
    self.mode == TxnMode::Optimistic && self.lock_li.is_empty() && self.savepoint_depth == 0
  }

  /// Advances the flush generation.
  pub fn next_generation(&mut self) -> u64 {
    self.generation = self.generation.saturating_add(1);
    self.generation
  }

  /// Rejects work once the transaction finished.
  pub fn ensure_active(&self) -> KvResult<()> {
    if self.commit_undetermined {
      return Err(KvError::RegionError(UNDETERMINED_COMMIT));
    }
    if !self.is_active() {
      return Err(KvError::RegionError("transaction is already finished"));
    }
    Ok(())
  }
}

/// gRPC-backed transaction state machine.
///
/// The client is a type parameter so the same state machine runs over the real
/// [`TiKvClient`] transport and over a deterministic mock RPC driver in tests.
pub struct TiKvTxn<C: KvClient + Clone + 'static = TiKvClient> {
  state: TxnState,
  client: C,
  keyspace_id: KeyspaceId,
  budget: TimeoutBudget,
  heartbeat: Option<AbortSource>,
  async_commit_offset_ms: u64,
  /// Primary key visible to the heartbeat task while the transaction runs.
  primary_cell: Rc<RefCell<Option<Vec<u8>>>>,
  /// Metrics label forwarded to every KV request of this transaction.
  request_source: Option<LocalHipStr<'static>>,
}

impl<C: KvClient + Clone + 'static> TiKvTxn<C> {
  /// Starts a transaction over `client`, allocating TSO when `start_ts` is zero.
  pub async fn begin(client: C, cfg: TxnCfg, budget: TimeoutBudget) -> KvResult<Self> {
    Self::begin_at(client, cfg, budget, 0).await
  }

  /// Starts a transaction at an explicit `start_ts` (or allocates TSO when `start_ts == 0`).
  pub async fn begin_at(
    client: C,
    cfg: TxnCfg,
    budget: TimeoutBudget,
    start_ts: u64,
  ) -> KvResult<Self> {
    let keyspace_id = client.keyspace().id();
    let start_ts = if start_ts != 0 {
      start_ts
    } else {
      client.tso().await?
    };
    Ok(Self {
      state: TxnState::new(start_ts, cfg),
      client,
      keyspace_id,
      budget,
      heartbeat: None,
      async_commit_offset_ms: cfg.async_commit_offset_ms,
      primary_cell: Rc::new(RefCell::new(None)),
      request_source: None,
    })
  }

  /// Attaches the metrics label forwarded to every KV request of this transaction.
  pub fn with_request_source(mut self, source: impl Into<LocalHipStr<'static>>) -> Self {
    self.request_source = Some(source.into());
    self
  }

  /// Buffers caller-validated mutations and pins the caller-selected primary.
  ///
  /// Internal metadata writers own the primary key they want TiKV to use, so it
  /// is recorded before the first mutation instead of defaulting to the first
  /// buffered key.
  pub fn record_mutation_li(
    &mut self,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
  ) -> KvResult<()> {
    self.state.ensure_active()?;
    self.state.ensure_primary(primary);
    for entry in mutation_li {
      self.state.record(entry)?;
    }
    self.sync_primary();
    Ok(())
  }

  /// API v2 keyspace identifier bound to this transaction.
  #[inline]
  pub const fn keyspace_id(&self) -> KeyspaceId {
    self.keyspace_id
  }

  /// Rejects operations attempting to cross into another keyspace.
  #[inline]
  pub fn assert_keyspace(&self, expected: KeyspaceId) -> KvResult<()> {
    if self.keyspace_id != expected {
      return Err(KvError::InvalidKeyspace(
        "cross-keyspace transaction is forbidden",
      ));
    }
    Ok(())
  }

  /// Transaction state.
  #[inline]
  pub fn state(&self) -> &TxnState {
    &self.state
  }

  /// Backend client driving this transaction.
  #[inline]
  pub fn client(&self) -> &C {
    &self.client
  }

  /// Start timestamp.
  #[inline]
  pub const fn start_ts(&self) -> u64 {
    self.state.start_ts
  }

  /// Buffers a put.
  pub fn put(&mut self, key: &[u8], value: &[u8]) -> KvResult<()> {
    self.put_with_assertion(key, value, None)
  }

  /// Buffers a put with an optional prewrite assertion.
  pub fn put_with_assertion(
    &mut self,
    key: &[u8],
    value: &[u8],
    assertion: Option<Assertion>,
  ) -> KvResult<()> {
    let mut entry = MutationEntry::put(key, value);
    entry.assertion = assertion;
    self.state.record(entry)?;
    self.sync_primary();
    Ok(())
  }

  /// Buffers a delete.
  pub fn delete(&mut self, key: &[u8]) -> KvResult<()> {
    self.delete_with_assertion(key, None)
  }

  /// Buffers a delete with an optional prewrite assertion.
  pub fn delete_with_assertion(
    &mut self,
    key: &[u8],
    assertion: Option<Assertion>,
  ) -> KvResult<()> {
    let mut entry = MutationEntry::delete(key);
    entry.assertion = assertion;
    self.state.record(entry)?;
    self.sync_primary();
    Ok(())
  }

  /// Buffers a lock-only mutation.
  pub fn lock_key(&mut self, key: &[u8]) -> KvResult<()> {
    self.state.record(MutationEntry::lock(key))?;
    self.sync_primary();
    Ok(())
  }

  /// Buffers a shared-lock-only mutation.
  pub fn shared_lock_key(&mut self, key: &[u8]) -> KvResult<()> {
    self.state.record(MutationEntry::shared_lock(key))?;
    self.sync_primary();
    Ok(())
  }

  /// Replaces the active timeout budget on this transaction.
  #[inline]
  pub const fn set_budget(&mut self, budget: TimeoutBudget) {
    self.budget = budget;
  }

  /// Sets the primary key when the transaction has none yet.
  pub fn ensure_primary(&mut self, key: &[u8]) {
    self.state.ensure_primary(key);
    self.sync_primary();
  }

  /// Recomputes a stale primary after a lock or buffer change.
  pub fn refresh_primary(&mut self) {
    self.state.refresh_primary();
    self.sync_primary();
  }

  /// Publishes the current primary to the heartbeat task.
  fn sync_primary(&self) {
    *self.primary_cell.borrow_mut() = self.state.primary.clone();
  }
}

impl TiKvTxn<MockTiKvClient> {
  /// Starts a deterministic in-memory transaction over a shared cluster.
  pub async fn begin_mock(
    cluster: MockCluster,
    keyspace: KeyspaceCodec,
    cfg: TxnCfg,
    budget: TimeoutBudget,
  ) -> KvResult<Self> {
    Self::begin_mock_at(cluster, keyspace, cfg, budget, 0).await
  }

  /// Starts a deterministic in-memory transaction at an explicit `start_ts`.
  pub async fn begin_mock_at(
    cluster: MockCluster,
    keyspace: KeyspaceCodec,
    cfg: TxnCfg,
    budget: TimeoutBudget,
    start_ts: u64,
  ) -> KvResult<Self> {
    Self::begin_at(
      MockTiKvClient::new(cluster, keyspace),
      cfg,
      budget,
      start_ts,
    )
    .await
  }
}
