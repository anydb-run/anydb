//! Percolator transaction state machine for TiKV 9.
//!
//! The same state machine drives the real gRPC client and the deterministic
//! mock cluster: mutations are buffered locally, pessimistic locks are leased
//! and heartbeated, short transactions use one-phase commit, and bounded
//! multi-region transactions may use async commit.

mod commit;
mod commit_task;
mod flush;
mod heartbeat;
mod lock;
mod read;
mod state;

use std::{cell::RefCell, rc::Rc};

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_kv_proto::kvrpcpb::{Assertion, IsolationLevel, PessimisticAction};
use hio::sync::AbortSource;
use hipstr::LocalHipStr;
pub use state::TxnState;

use crate::{
  backend::KvClient,
  error::{KvError, KvResult},
  real::TiKvClient,
};
#[cfg(feature = "mock")]
use crate::{
  keyspace::KeyspaceCodec,
  mock::{MockCluster, MockTiKvClient},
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
  /// Selects the strongest safe shape.
  ///
  /// A pipelined transaction already persisted its locks, and a TiKV 9 shared
  /// lock (`FOR KEY SHARE`) cannot be fused into one-phase commit or carry an
  /// async-commit secondary list, so both cases fall back to two-phase commit.
  /// Otherwise a single-region transaction within [`ONE_PC_MAX_MUTATION_CNT`]
  /// takes 1PC, and a bounded transaction whose secondary keys fit
  /// [`ASYNC_COMMIT_MAX_SECONDARY_KEY_BYTE`] takes async commit.
  pub const fn select(
    flushed: bool,
    region_cnt: usize,
    total: usize,
    shared_lock: bool,
    secondary_key_byte: usize,
  ) -> Self {
    if flushed || shared_lock {
      return Self {
        one_pc: false,
        async_commit: false,
      };
    }
    let one_pc = region_cnt <= 1 && total <= ONE_PC_MAX_MUTATION_CNT;
    Self {
      one_pc,
      async_commit: !one_pc
        && total <= ASYNC_COMMIT_MAX_MUTATION_CNT
        && secondary_key_byte <= ASYNC_COMMIT_MAX_SECONDARY_KEY_BYTE,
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
/// Largest total byte size of secondary keys still eligible for async commit.
///
/// TiDB's `TotalKeySizeLimit` bounds the bytes the primary lock replicates, so
/// a transaction with a few large keys can exceed the limit before the 512-key
/// count is reached.
pub const ASYNC_COMMIT_MAX_SECONDARY_KEY_BYTE: usize = 4 * 1024;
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
  /// Chunk left in flight by the pipelined flush.
  flush_pending: Option<flush::FlushPending>,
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
      flush_pending: None,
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

#[cfg(feature = "mock")]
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
