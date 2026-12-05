//! Percolator transaction state machine for TiKV 9.
//!
//! The same state machine drives the real gRPC client and the deterministic
//! mock cluster: mutations are buffered locally, pessimistic locks are leased
//! and heartbeated, short transactions use one-phase commit, and bounded
//! multi-region transactions may use async commit.

use std::{
  mem::{size_of, take},
  time::{Duration, Instant},
};

use anydb_base::{KeyspaceId, TSO_LOGICAL_BITS, TimeoutBudget, TimeoutKind};
use anydb_grpc::sched::{BACKGROUND_GROUP, OLTP_GROUP};
use anydb_kv_proto::kvrpcpb::{Assertion, IsolationLevel, PessimisticAction};
use enum_dispatch::enum_dispatch;
use hio::{Either, sync::AbortSource, time, time::sleep, try_spawn_local_in};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet, HashSetExt};

use crate::{
  backend::{
    BufferGetReq, CheckTxnStatusReq, CommitReq, FlushReq, ForceLockResult, GetReq, HeartbeatReq,
    KvClient, PessimisticReq, PrewriteReq, PrewriteResp, RollbackReq, ScanReq,
  },
  error::{KvError, KvResult},
  keyspace::KeyspaceCodec,
  mock::MockCluster,
  real::TiKvClient,
};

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
    Self {
      op: MutOp::Put,
      key: key.to_vec(),
      value: value.to_vec(),
      assertion: None,
      pessimistic_action: None,
      for_update_ts_constraint: None,
    }
  }

  /// Builds a delete mutation.
  pub fn delete(key: &[u8]) -> Self {
    Self {
      op: MutOp::Delete,
      key: key.to_vec(),
      value: Vec::new(),
      assertion: None,
      pessimistic_action: None,
      for_update_ts_constraint: None,
    }
  }

  /// Builds a shared-lock-only mutation.
  pub fn shared_lock(key: &[u8]) -> Self {
    Self {
      op: MutOp::SharedLock,
      key: key.to_vec(),
      value: Vec::new(),
      assertion: None,
      pessimistic_action: None,
      for_update_ts_constraint: None,
    }
  }

  /// Builds a lock-only mutation.
  pub fn lock(key: &[u8]) -> Self {
    Self {
      op: MutOp::Lock,
      key: key.to_vec(),
      value: Vec::new(),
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
    }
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
/// insertion-ordered list serves `first`/`iter` without a second allocation.
#[derive(Debug, Clone, Default)]
pub struct FlushedKeySet {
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

  /// Persisted keys in flush order.
  #[inline]
  pub fn iter(&self) -> impl Iterator<Item = &Vec<u8>> {
    self.key_li.iter()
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

  /// Number of recorded keys.
  #[inline]
  pub fn len(&self) -> usize {
    self.key_li.len()
  }

  /// Whether no key was persisted yet.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.key_li.is_empty()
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
  /// Logical keys already persisted by a pipelined flush.
  pub flushed_key_li: FlushedKeySet,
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
  /// Whether a pipelined flush already persisted part of the transaction.
  pub flushed: bool,
  /// Whether the transaction committed.
  pub committed: bool,
  /// Whether the transaction rolled back.
  pub rolled_back: bool,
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
      flushed_key_li: FlushedKeySet::new(),
      lock_ttl_ms: cfg.lock_ttl_ms(),
      txn_source: cfg.txn_source,
      savepoint_depth: 0,
      generation: 0,
      for_update_ts: start_ts,
      wait_on_active_lock: cfg.wait_on_active_lock,
      flushed: false,
      committed: false,
      rolled_back: false,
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
    !self.committed && !self.rolled_back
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
  }

  fn remember_lock_li(&mut self, key_li: &[Vec<u8>]) {
    for key in key_li {
      if self.lock_set.insert(key.clone()) {
        self.lock_li.push(key.clone());
      }
    }
  }

  fn take_lock_li(&mut self) -> Vec<Vec<u8>> {
    self.lock_set.clear();
    take(&mut self.lock_li)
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
    })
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

  /// Start timestamp.
  #[inline]
  pub const fn start_ts(&self) -> u64 {
    self.state.start_ts
  }

  /// Buffers a put.
  pub fn put(&mut self, key: &[u8], value: &[u8]) -> KvResult<()> {
    self.state.record(MutationEntry::put(key, value))
  }

  /// Buffers a delete.
  pub fn delete(&mut self, key: &[u8]) -> KvResult<()> {
    self.state.record(MutationEntry::delete(key))
  }

  /// Buffers a lock-only mutation.
  pub fn lock_key(&mut self, key: &[u8]) -> KvResult<()> {
    self.state.record(MutationEntry::lock(key))
  }

  /// Replaces the active timeout budget on this transaction.
  #[inline]
  pub const fn set_budget(&mut self, budget: TimeoutBudget) {
    self.budget = budget;
  }

  /// Reads one key, layering the write buffer and flushed chunk over the snapshot.
  pub async fn get(&self, key: &[u8]) -> KvResult<Option<Vec<u8>>> {
    if let Some(entry) = self.state.latest_buffered(key) {
      return Ok(entry.write_value());
    }
    if self.state.flushed && self.state.flushed_key_li.contains(key) {
      let mut value_li = self
        .client
        .buffer_get(BufferGetReq {
          key_li: vec![key.to_vec()],
          start_ts: self.state.start_ts,
          budget: self.budget,
          now: Instant::now(),
          request_source: None,
        })
        .await?;
      return Ok(value_li.pop().flatten());
    }
    let req = GetReq {
      key_li: vec![key.to_vec()],
      ts: self.state.start_ts,
      mode: self.state.read_mode,
      budget: self.budget,
      now: Instant::now(),
      request_source: None,
    };
    match self.client.get(req.clone()).await {
      Err(KvError::DataNotReady) if self.state.read_mode != ReadMode::Leader => {
        let leader = GetReq {
          mode: ReadMode::Leader,
          ..req
        };
        let mut value_li = self.client.get(leader).await?;
        Ok(value_li.pop().flatten())
      }
      Ok(mut value_li) => Ok(value_li.pop().flatten()),
      Err(err) => Err(err),
    }
  }

  /// Reads a batch of keys, layering the write buffer and flushed chunk.
  ///
  /// Keys outside the overlay and the flushed chunk are fetched in one
  /// snapshot round, which lets [`TiKvClient`] fan the request out per region
  /// and issue the `BatchGet`s concurrently.
  pub async fn batch_get(&self, key_li: &[Vec<u8>]) -> KvResult<Vec<Option<Vec<u8>>>> {
    let mut out: Vec<Option<Vec<u8>>> = vec![None; key_li.len()];
    let mut fetch_li = Vec::with_capacity(key_li.len());
    let mut fetch_pos_li = Vec::with_capacity(key_li.len());
    let mut flushed_li = Vec::with_capacity(key_li.len());
    let mut flushed_pos_li = Vec::with_capacity(key_li.len());
    for (position, key) in key_li.iter().enumerate() {
      if let Some(entry) = self.state.latest_buffered(key) {
        out[position] = entry.write_value();
      } else if self.state.flushed && self.state.flushed_key_li.contains(key.as_slice()) {
        flushed_li.push(key.clone());
        flushed_pos_li.push(position);
      } else {
        fetch_li.push(key.clone());
        fetch_pos_li.push(position);
      }
    }
    if !fetch_li.is_empty() {
      let req = GetReq {
        key_li: fetch_li,
        ts: self.state.start_ts,
        mode: self.state.read_mode,
        budget: self.budget,
        now: Instant::now(),
        request_source: None,
      };
      let value_li = match self.client.get(req.clone()).await {
        Err(KvError::DataNotReady) if self.state.read_mode != ReadMode::Leader => {
          self
            .client
            .get(GetReq {
              mode: ReadMode::Leader,
              ..req
            })
            .await?
        }
        other => other?,
      };
      for (position, value) in fetch_pos_li.into_iter().zip(value_li) {
        if let Some(slot) = out.get_mut(position) {
          *slot = value;
        }
      }
    }
    if !flushed_li.is_empty() {
      let value_li = self
        .client
        .buffer_get(BufferGetReq {
          key_li: flushed_li,
          start_ts: self.state.start_ts,
          budget: self.budget,
          now: Instant::now(),
          request_source: None,
        })
        .await?;
      for (position, value) in flushed_pos_li.into_iter().zip(value_li) {
        if let Some(slot) = out.get_mut(position) {
          *slot = value;
        }
      }
    }
    Ok(out)
  }

  /// Acquires pessimistic locks with the bounded `wait_timeout` retry loop.
  pub async fn lock(&mut self, key_li: &[Vec<u8>], nowait: bool) -> KvResult<()> {
    let _ = self.lock_inner(key_li, nowait, false).await?;
    Ok(())
  }

  /// Acquires pessimistic locks and returns the existing storage value for every key.
  pub async fn lock_and_fetch_li(
    &mut self,
    key_li: &[Vec<u8>],
    nowait: bool,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.lock_inner(key_li, nowait, true).await
  }

  async fn lock_inner(
    &mut self,
    key_li: &[Vec<u8>],
    nowait: bool,
    return_all: bool,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.assert_keyspace(self.client.keyspace().id())?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let primary = self
      .state
      .primary
      .clone()
      .ok_or(KvError::RegionError("pessimistic lock without primary"))?;
    let first_lock = self.state.lock_li.is_empty();
    let mut conflict_retry = 0_u32;
    loop {
      let now = Instant::now();
      if let Some(kind) = self.budget.expired_kind(now) {
        return Err(KvError::Timeout(kind));
      }
      let remaining = self.budget.remaining_ms(now);
      let cap = remaining.map_or(MAX_WAIT_PER_ATTEMPT_MS, |ms| {
        ms.min(MAX_WAIT_PER_ATTEMPT_MS)
      });
      let wait_timeout = if nowait || remaining == Some(0) {
        -1
      } else {
        i64::try_from(cap).unwrap_or(1_000)
      };
      let force_single = key_li.len() == 1 && (!nowait || self.state.wait_on_active_lock);
      let req = PessimisticReq {
        key_li: key_li.to_vec(),
        primary: primary.clone(),
        start_ts: self.state.start_ts,
        lock_ttl: self.state.lock_ttl_ms,
        for_update_ts: self.state.for_update_ts,
        wait_timeout,
        force_single,
        return_value: return_all || force_single,
        first_lock,
        budget: self.budget,
        now,
        request_source: None,
      };
      match self.client.pessimistic_lock(req).await {
        Ok(resp) => {
          if !resp.force_li.is_empty() {
            for force in &resp.force_li {
              self.state.for_update_ts = self
                .state
                .for_update_ts
                .max(force.conflict_ts.saturating_add(1));
            }
            self.remember_lock(key_li);
            self.start_heartbeat();
            return Ok(if return_all {
              force_value_for_li(key_li, &resp.force_li, &resp.value_li)
            } else {
              Vec::new()
            });
          }
          if resp.conflict_li.is_empty() {
            self.remember_lock(key_li);
            self.start_heartbeat();
            return Ok(if return_all {
              resp.value_li
            } else {
              Vec::new()
            });
          }
          if nowait {
            // `NOWAIT` / `SKIP LOCKED` probe one key and never release locks
            // that other statements of this transaction already hold.
            return Err(KvError::KeyLocked(Box::new(resp.conflict_li[0].clone())));
          }
          if remaining == Some(0) {
            return Err(KvError::Timeout(budget_timeout_kind(self.budget)));
          }
        }
        Err(KvError::KeyLocked(locked)) => {
          if nowait {
            // A failed no-wait probe leaves existing locks untouched.
            return Err(KvError::KeyLocked(locked));
          }
          if remaining == Some(0) {
            return Err(KvError::Timeout(budget_timeout_kind(self.budget)));
          }
        }
        Err(KvError::Conflict) if self.state.wait_on_active_lock && conflict_retry < 64 => {
          if remaining == Some(0) {
            return Err(KvError::Timeout(budget_timeout_kind(self.budget)));
          }
          conflict_retry += 1;
          match self.client.tso().await {
            Ok(ts) => self.state.for_update_ts = ts,
            Err(err) => {
              return Err(err);
            }
          }
        }
        Err(err @ (KvError::Deadlock | KvError::Timeout(_))) => {
          return Err(err);
        }
        Err(err) => {
          return Err(err);
        }
      }
      sleep(Duration::from_millis(1)).await;
    }
  }

  /// Scans one logical range at the transaction snapshot.
  pub async fn scan(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_dir(begin, end, limit, false).await
  }

  /// Scans one logical range in descending key order at the transaction snapshot.
  pub async fn scan_reverse(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_dir(begin, end, limit, true).await
  }

  async fn scan_dir(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    reverse: bool,
  ) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let req = ScanReq {
      begin: begin.to_vec(),
      end: end.to_vec(),
      limit,
      ts: self.state.start_ts,
      mode: self.state.read_mode,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: LocalHipStr::from("external"),
      budget: self.budget,
      now: Instant::now(),
    };
    let result = if reverse {
      self.client.scan_reverse(req.clone()).await
    } else {
      self.client.scan(req.clone()).await
    };
    match result {
      Err(KvError::DataNotReady) if self.state.read_mode != ReadMode::Leader => {
        let leader = ScanReq {
          mode: ReadMode::Leader,
          ..req
        };
        if reverse {
          self.client.scan_reverse(leader).await
        } else {
          self.client.scan(leader).await
        }
      }
      other => other,
    }
  }

  /// Sets the primary key when the transaction has none yet.
  pub fn ensure_primary(&mut self, key: &[u8]) {
    self.state.ensure_primary(key);
  }

  /// Recomputes a stale primary after a lock or buffer change.
  pub fn refresh_primary(&mut self) {
    self.state.refresh_primary();
  }

  /// Releases a subset of held pessimistic locks.
  ///
  /// `ROLLBACK TO SAVEPOINT` uses this to drop only the locks acquired inside
  /// the subtransaction while keeping outer locks alive.
  pub async fn pessimistic_rollback(&mut self, key_li: &[Vec<u8>]) -> KvResult<()> {
    self.assert_keyspace(self.client.keyspace().id())?;
    if key_li.is_empty() {
      return Ok(());
    }
    self
      .client
      .pessimistic_rollback(RollbackReq {
        key_li: key_li.to_vec(),
        start_ts: self.state.start_ts,
        for_update_ts: self.state.for_update_ts,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    self.state.forget_lock_li(key_li);
    Ok(())
  }

  /// Flushes one optimistic pipelined chunk.
  pub async fn flush_chunk(&mut self) -> KvResult<usize> {
    self.assert_keyspace(self.client.keyspace().id())?;
    if !self.state.can_flush() {
      return Err(KvError::RegionError(
        "pipelined flush requires an optimistic transaction without locks",
      ));
    }
    let cnt = self.state.buffer.len();
    if cnt == 0 {
      return Ok(0);
    }
    let primary = self
      .state
      .primary
      .clone()
      .ok_or(KvError::RegionError("flush without primary"))?;
    let generation = self.state.next_generation();
    let mutation_li = self.state.take_buffer();
    if let Err(err) = self
      .client
      .flush(FlushReq {
        mutation_li: mutation_li.clone(),
        primary,
        start_ts: self.state.start_ts,
        generation,
        min_commit_ts: 0,
        lock_ttl: self.state.lock_ttl_ms,
        budget: self.budget,
        now: Instant::now(),
      })
      .await
    {
      self.state.restore_buffer(mutation_li);
      return Err(err);
    }
    for entry in &mutation_li {
      self.state.flushed_key_li.insert(entry.key.clone());
    }
    self.state.flushed = true;
    self.start_heartbeat();
    Ok(cnt)
  }

  /// Commits through 1PC, async commit or 2PC.
  pub async fn commit(&mut self) -> KvResult<CommitOutcome> {
    self.assert_keyspace(self.client.keyspace().id())?;
    self.state.ensure_active()?;
    // A failed no-wait probe or a subtransaction rollback can leave the primary
    // pointing at a key this transaction no longer owns.
    self.state.refresh_primary();
    let has_lock = !self.state.lock_li.is_empty();
    let lock_ts = self.state.for_update_ts.max(self.state.start_ts);
    let primary = self
      .state
      .primary
      .clone()
      .ok_or(KvError::RegionError("commit without primary"))?;
    // Collect every unique phase-two key before taking the buffer so the
    // synchronous async-commit fallback never reads an already-emptied buffer
    // and no duplicate key reaches Prewrite or Commit.
    let mut key_li = Vec::new();
    let mut key_set: HashSet<Vec<u8>> = HashSet::new();
    for key in self.state.flushed_key_li.clone_key_li() {
      if key_set.insert(key.clone()) {
        key_li.push(key);
      }
    }
    for entry in &self.state.buffer {
      if key_set.insert(entry.key.clone()) {
        key_li.push(entry.key.clone());
      }
    }
    let mut pending = self.state.take_buffer();
    for entry in &mut pending {
      if entry.pessimistic_action.is_none() && self.state.has_lock(&entry.key) {
        entry.pessimistic_action = Some(PessimisticAction::DoPessimisticCheck);
      }
    }
    // `SELECT ... FOR UPDATE` can lock the primary before any value is written.
    // A pessimistic lock with no prewrite mutation is never committed, so it is
    // prewritten as a lock-only mutation and becomes part of the phase-two key
    // list instead of being released behind a rollback tombstone.
    if !key_set.contains(&primary) && self.state.has_lock(&primary) {
      pending.push(
        MutationEntry::lock(&primary)
          .with_pessimistic_action(PessimisticAction::DoPessimisticCheck),
      );
      key_set.insert(primary.clone());
      key_li.push(primary.clone());
    }
    if key_li.is_empty() {
      return Err(KvError::RegionError("commit without mutations"));
    }
    let flushed = self.state.flushed;
    let total = key_li.len();
    // 1PC fuses prewrite and commit into one region, so a lock key that has no
    // prewrite mutation would stay locked, and a primary outside the fused
    // region would be sent as a cross-region `primary_lock`.
    let lock_covered = lock_li_covered(&self.state.lock_li, &pending);
    let route_li = route_entry_li(&pending, &self.state.lock_li, Some(&primary));
    // A warm cache answers the region count in one pass; only a miss pays for
    // the PD warm walk. The first transaction of a fresh session therefore
    // still qualifies for 1PC instead of silently dropping to 2PC.
    let region_cnt = if pending.is_empty() {
      usize::MAX
    } else {
      match self.client.region_cnt(&route_li) {
        usize::MAX => self.client.warm_region_cnt(&route_li).await?,
        known => known,
      }
    };
    let plan = CommitPlan::select(flushed, region_cnt, total);
    let one_pc = plan.one_pc && lock_covered;
    let async_commit = plan.async_commit;
    // No lock survives a one-phase commit outside its fused mutation list. A
    // two-phase commit keeps any remaining read-only lock alive through phase
    // two and releases it during commit cleanup, because a rollback tombstone
    // would otherwise describe a transaction that already committed.
    let unmutated_lock_li: Vec<Vec<u8>> = if one_pc {
      Vec::new()
    } else {
      let written_set: HashSet<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
      self
        .state
        .lock_li
        .iter()
        .filter(|key| !written_set.contains(key.as_slice()))
        .cloned()
        .collect()
    };
    let secondary_li: Vec<Vec<u8>> = if async_commit {
      key_li
        .iter()
        .filter(|key| key.as_slice() != primary.as_slice())
        .cloned()
        .collect()
    } else {
      Vec::new()
    };
    // The async-commit upper bound must start from the transaction's current
    // lock timestamp, not from `start_ts`: a transaction that lived past the
    // offset would otherwise fall back to 2PC even though its lease is fresh.
    let max_commit_ts = lock_ts.saturating_add(self.async_commit_offset_ms << TSO_LOGICAL_BITS);
    let min_commit_ts = if async_commit {
      lock_ts.saturating_add(1)
    } else {
      0
    };
    let for_update_ts = if has_lock || self.state.mode == TxnMode::Pessimistic {
      self.state.for_update_ts
    } else {
      0
    };
    let pending_backup = pending.clone();
    let resp = if pending.is_empty() {
      PrewriteResp::default()
    } else {
      match self
        .client
        .prewrite(PrewriteReq {
          mutation_li: pending,
          primary: primary.clone(),
          secondary_li: secondary_li.clone(),
          start_ts: self.state.start_ts,
          lock_ttl: self.state.lock_ttl_ms,
          txn_size: u64::try_from(total).unwrap_or(u64::MAX),
          min_commit_ts,
          try_one_pc: one_pc,
          use_async_commit: async_commit,
          max_commit_ts,
          for_update_ts,
          txn_source: self.state.txn_source,
          budget: self.budget,
          now: Instant::now(),
          request_source: None,
        })
        .await
      {
        Ok(resp) => resp,
        Err(err) => {
          if one_pc
            && let Some(commit_ts) = self
              .probe_primary_commit_ts(&primary, self.state.start_ts)
              .await
          {
            self.state.committed = true;
            self.stop_heartbeat();
            return Ok(CommitOutcome {
              commit_ts,
              kind: CommitKind::OnePc,
            });
          }
          self.state.restore_buffer(pending_backup);
          return Err(err);
        }
      }
    };
    if resp.already_committed_ts != 0 {
      self.release_unmutated_lock_li(&unmutated_lock_li).await;
      self.state.committed = true;
      self.stop_heartbeat();
      return Ok(CommitOutcome {
        commit_ts: resp.already_committed_ts,
        kind: if one_pc {
          CommitKind::OnePc
        } else {
          CommitKind::TwoPc
        },
      });
    }
    if one_pc && resp.one_pc_commit_ts != 0 {
      self.state.committed = true;
      self.stop_heartbeat();
      return Ok(CommitOutcome {
        commit_ts: resp.one_pc_commit_ts,
        kind: CommitKind::OnePc,
      });
    }
    // `TiKvClient::prewrite` already downgraded `min_commit_ts` to zero when
    // any region fell back to 2PC, so no self-probe of our own secondaries is
    // needed here; that extra round trip only added latency.
    let use_async = async_commit && resp.min_commit_ts != 0 && resp.min_commit_ts <= max_commit_ts;
    let mut commit_ts = resp.min_commit_ts;
    if !use_async {
      commit_ts = match self.client.tso().await {
        Ok(ts) => ts,
        Err(err) => {
          self.state.restore_buffer(pending_backup);
          return Err(err);
        }
      };
    }
    let kind = if use_async {
      CommitKind::AsyncCommit
    } else {
      CommitKind::TwoPc
    };
    let commit_req = CommitReq {
      key_li,
      start_ts: self.state.start_ts,
      commit_ts,
      primary: primary.clone(),
      budget: self.budget,
      now: Instant::now(),
      request_source: None,
    };
    // Async commit may return before the secondaries finish; both the spawned
    // and the synchronous path probe the primary on failure so an undetermined
    // reply never strands or wrongly rolls back prewritten locks.
    let commit_result = if use_async {
      let client = self.client.clone();
      let spawn_req = commit_req.clone();
      match try_spawn_local_in(OLTP_GROUP, async move {
        let _ = client.commit(spawn_req).await;
      }) {
        Ok(_) => None,
        // Outside a `hio` local executor, commit synchronously with the full
        // key list collected before the buffer was taken.
        Err(_) => Some(self.client.commit(commit_req).await),
      }
    } else {
      Some(self.client.commit(commit_req).await)
    };
    if let Some(Err(err)) = commit_result {
      // Secondary failures after the primary committed must not trigger
      // secondary `BatchRollback` (which would violate 2PC atomicity).
      if let Some(verified_ts) = self.probe_primary_commit_ts(&primary, commit_ts).await {
        self.release_unmutated_lock_li(&unmutated_lock_li).await;
        self.state.committed = true;
        self.stop_heartbeat();
        return Ok(CommitOutcome {
          commit_ts: verified_ts,
          kind,
        });
      }
      // Restore the prewritten keys so an explicit rollback, or `Drop` when the
      // primary status stays unknown, actually releases them.
      self.state.restore_buffer(pending_backup);
      if matches!(err, KvError::TxnNotFound | KvError::TxnLockNotFound) {
        let client = self.client.clone();
        let key_li = self.rollback_key_li();
        let start_ts = self.state.start_ts;
        let for_update_ts = self.state.for_update_ts;
        let _task = try_spawn_local_in(BACKGROUND_GROUP, async move {
          let _ = client
            .rollback(RollbackReq {
              key_li,
              start_ts,
              for_update_ts,
              budget: TimeoutBudget::empty(),
              now: Instant::now(),
            })
            .await;
        });
        self.state.rolled_back = true;
        self.state.clear_state();
      }
      self.stop_heartbeat();
      return Err(err);
    }
    self.release_unmutated_lock_li(&unmutated_lock_li).await;
    self.state.committed = true;
    self.stop_heartbeat();
    Ok(CommitOutcome { commit_ts, kind })
  }

  /// Releases read-only pessimistic locks that have no prewrite mutation.
  ///
  /// Best effort: cleanup must not turn a finished transaction into an error,
  /// and `Drop` never releases locks once `committed`/`rolled_back` is set.
  async fn release_unmutated_lock_li(&mut self, key_li: &[Vec<u8>]) {
    if key_li.is_empty() {
      return;
    }
    let _ = self.pessimistic_rollback(key_li).await;
  }

  /// Probes the primary key read-only to confirm whether a commit already landed.
  async fn probe_primary_commit_ts(&self, primary: &[u8], current_ts: u64) -> Option<u64> {
    let now = Instant::now();
    // `commit` failure can happen right when `self.budget` expires; use a clean
    // budget for the read-only probe so `build_context` does not short-circuit.
    let budget = if self.budget.expired_kind(now).is_some() {
      TimeoutBudget::empty()
    } else {
      self.budget
    };
    let status = self
      .client
      .check_txn_status(CheckTxnStatusReq {
        primary: self.client.keyspace().pack_key(primary),
        lock_ts: self.state.start_ts,
        caller_start_ts: self.state.start_ts,
        current_ts: current_ts.max(self.state.start_ts.saturating_add(1)),
        rollback_if_not_exist: false,
        resolving_pessimistic_lock: self.state.for_update_ts != 0,
        verify_is_primary: true,
        budget,
        now,
      })
      .await
      .ok()?;
    (status.commit_ts != 0).then_some(status.commit_ts)
  }

  /// Rolls the transaction back and releases every lock.
  pub async fn rollback(&mut self) -> KvResult<()> {
    if self.state.rolled_back {
      return Ok(());
    }
    let mut key_li = self.rollback_key_li();
    key_li.extend(self.state.lock_li.iter().cloned());
    if !key_li.is_empty() {
      self
        .client
        .rollback(RollbackReq {
          key_li,
          start_ts: self.state.start_ts,
          for_update_ts: self.state.for_update_ts,
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        })
        .await?;
    }
    self.state.clear_state();
    self.state.rolled_back = true;
    self.stop_heartbeat();
    Ok(())
  }

  /// Reads values already flushed by this transaction.
  pub async fn buffer_batch_get(&self, key_li: &[Vec<u8>]) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .client
      .buffer_get(BufferGetReq {
        key_li: key_li.to_vec(),
        start_ts: self.state.start_ts,
        budget: self.budget,
        now: Instant::now(),
        request_source: None,
      })
      .await
  }

  /// Logical keys written by the transaction so far.
  fn rollback_key_li(&self) -> Vec<Vec<u8>> {
    let mut key_li = self.state.flushed_key_li.clone_key_li();
    key_li.extend(self.state.buffer.iter().map(|entry| entry.key.clone()));
    key_li
  }

  /// Records successfully acquired locks.
  fn remember_lock(&mut self, key_li: &[Vec<u8>]) {
    self.state.remember_lock_li(key_li);
  }

  /// Spawns the lease renewal task once.
  fn start_heartbeat(&mut self) {
    if self.heartbeat.is_some() {
      return;
    }
    let Some(primary) = self.state.primary.clone() else {
      return;
    };
    let source = AbortSource::new();
    let token = source.token();
    let client = self.client.clone();
    let start_ts = self.state.start_ts;
    let ttl = self.state.lock_ttl_ms;
    // Renew locks up to the transaction deadline; single-statement or lock-wait
    // deadlines must never terminate the transaction's lease heartbeat early.
    let budget = TimeoutBudget::new(None, self.budget.txn_deadline, None);
    let period = Duration::from_millis((ttl / 3).max(1));
    let started = Instant::now();
    if try_spawn_local_in(OLTP_GROUP, async move {
      let mut interval = time::interval(period);
      loop {
        match hio::select(token.aborted(), interval.tick()).await {
          Either::Left(_) => return,
          Either::Right(_) => {
            // TiKV renews `max(lock.ttl, advise_lock_ttl)` from now. Sending the
            // total age plus the configured lease keeps a long transaction
            // alive without letting its remaining lease shrink every tick.
            let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            let req = HeartbeatReq {
              primary: primary.clone(),
              start_ts,
              ttl: ttl.saturating_add(elapsed_ms),
              budget,
              now: Instant::now(),
            };
            if client.heartbeat(req).await.is_err() {
              return;
            }
          }
        }
      }
    })
    .is_err()
    {
      return;
    }
    self.heartbeat = Some(source);
  }

  /// Stops the lease renewal task.
  fn stop_heartbeat(&mut self) {
    if let Some(source) = self.heartbeat.take() {
      source.abort();
    }
  }
}

impl<C: KvClient + Clone + 'static> Drop for TiKvTxn<C> {
  fn drop(&mut self) {
    self.stop_heartbeat();
    if !self.state.is_active() {
      return;
    }
    let lock_li = self.state.take_lock_li();
    let rollback_li = self.rollback_key_li();
    if lock_li.is_empty() && rollback_li.is_empty() {
      return;
    }
    let client = self.client.clone();
    let start_ts = self.state.start_ts;
    let for_update_ts = self.state.for_update_ts;
    let _task = try_spawn_local_in(BACKGROUND_GROUP, async move {
      if !lock_li.is_empty() {
        let _ = client
          .pessimistic_rollback(RollbackReq {
            key_li: lock_li,
            start_ts,
            for_update_ts,
            budget: TimeoutBudget::empty(),
            now: Instant::now(),
          })
          .await;
      }
      if !rollback_li.is_empty() {
        let _ = client
          .rollback(RollbackReq {
            key_li: rollback_li,
            start_ts,
            for_update_ts,
            budget: TimeoutBudget::empty(),
            now: Instant::now(),
          })
          .await;
      }
    });
  }
}

/// Deterministic in-memory transaction sharing one [`MockCluster`].
pub struct MockTxn {
  state: TxnState,
  cluster: MockCluster,
  keyspace: KeyspaceCodec,
  keyspace_id: KeyspaceId,
  budget: TimeoutBudget,
  heartbeat: Option<AbortSource>,
  async_commit_offset_ms: u64,
}

impl MockTxn {
  /// Starts a transaction against the mock cluster, allocating TSO when `start_ts` is zero.
  pub async fn begin(
    cluster: MockCluster,
    keyspace: KeyspaceCodec,
    cfg: TxnCfg,
    budget: TimeoutBudget,
  ) -> KvResult<Self> {
    Self::begin_at(cluster, keyspace, cfg, budget, 0).await
  }

  /// Starts a mock transaction at an explicit `start_ts` (or allocates TSO when `start_ts == 0`).
  pub async fn begin_at(
    cluster: MockCluster,
    keyspace: KeyspaceCodec,
    cfg: TxnCfg,
    budget: TimeoutBudget,
    start_ts: u64,
  ) -> KvResult<Self> {
    let keyspace_id = keyspace.id();
    let start_ts = if start_ts != 0 {
      start_ts
    } else {
      cluster.tso_one()
    };
    Ok(Self {
      state: TxnState::new(start_ts, cfg),
      cluster,
      keyspace,
      keyspace_id,
      budget,
      heartbeat: None,
      async_commit_offset_ms: cfg.async_commit_offset_ms,
    })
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

  /// Start timestamp.
  #[inline]
  pub const fn start_ts(&self) -> u64 {
    self.state.start_ts
  }

  /// Buffers a put.
  pub fn put(&mut self, key: &[u8], value: &[u8]) -> KvResult<()> {
    self.state.record(MutationEntry::put(key, value))
  }

  /// Buffers a delete.
  pub fn delete(&mut self, key: &[u8]) -> KvResult<()> {
    self.state.record(MutationEntry::delete(key))
  }

  /// Buffers a lock-only mutation.
  pub fn lock_key(&mut self, key: &[u8]) -> KvResult<()> {
    self.state.record(MutationEntry::lock(key))
  }

  /// Replaces the active timeout budget on this transaction.
  #[inline]
  pub const fn set_budget(&mut self, budget: TimeoutBudget) {
    self.budget = budget;
  }

  /// Reads one key with RYOW over the local buffer and flushed chunk.
  pub async fn get(&self, key: &[u8]) -> KvResult<Option<Vec<u8>>> {
    if let Some(entry) = self.state.latest_buffered(key) {
      return Ok(entry.write_value());
    }
    let physical = self.keyspace.pack_key(key);
    if self.state.flushed && self.state.flushed_key_li.contains(key) {
      return Ok(
        self
          .cluster
          .txn_buffer_get(self.state.start_ts, &physical)
          .flatten(),
      );
    }
    if self.state.read_mode != ReadMode::Leader && self.cluster.stale_not_ready(self.state.start_ts)
    {
      self.cluster.record_stale_fallback();
    }
    Ok(self.cluster.get_value(&physical, self.state.start_ts))
  }

  /// Reads a batch with RYOW over the local buffer.
  pub async fn batch_get(&self, key_li: &[Vec<u8>]) -> KvResult<Vec<Option<Vec<u8>>>> {
    let mut out = Vec::with_capacity(key_li.len());
    for key in key_li {
      out.push(self.get(key).await?);
    }
    Ok(out)
  }

  /// Scans one range and strips the keyspace prefix from every key.
  pub async fn scan(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_dir(begin, end, limit, false).await
  }

  /// Scans one range in descending order and strips the keyspace prefix.
  pub async fn scan_reverse(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_dir(begin, end, limit, true).await
  }

  async fn scan_dir(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    reverse: bool,
  ) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if self.state.read_mode != ReadMode::Leader && self.cluster.stale_not_ready(self.state.start_ts)
    {
      self.cluster.record_stale_fallback();
    }
    let range = self.keyspace.pack_range(begin, end);
    let pair_li = if reverse {
      self
        .cluster
        .scan_range_reverse(&range.start, &range.end, self.state.start_ts, limit)
    } else {
      self
        .cluster
        .scan_range(&range.start, &range.end, self.state.start_ts, limit)
    };
    let mut out = Vec::with_capacity(pair_li.len());
    for (physical, value) in pair_li {
      out.push((self.keyspace.strip_key(&physical)?.to_vec(), value));
    }
    Ok(out)
  }

  /// Acquires pessimistic locks with the bounded `wait_timeout` retry loop.
  pub async fn lock(&mut self, key_li: &[Vec<u8>], nowait: bool) -> KvResult<()> {
    let _ = self.lock_inner(key_li, nowait, false).await?;
    Ok(())
  }

  /// Acquires pessimistic locks and returns the existing storage value for every key.
  pub async fn lock_and_fetch_li(
    &mut self,
    key_li: &[Vec<u8>],
    nowait: bool,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.lock_inner(key_li, nowait, true).await
  }

  async fn lock_inner(
    &mut self,
    key_li: &[Vec<u8>],
    nowait: bool,
    return_all: bool,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.assert_keyspace(self.keyspace.id())?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let primary = self
      .state
      .primary
      .clone()
      .ok_or(KvError::RegionError("pessimistic lock without primary"))?;
    let first_lock = self.state.lock_li.is_empty();
    let mut conflict_retry = 0_u32;
    loop {
      let now = Instant::now();
      if let Some(kind) = self.budget.expired_kind(now) {
        return Err(KvError::Timeout(kind));
      }
      let remaining = self.budget.remaining_ms(now);
      let cap = remaining.map_or(MAX_WAIT_PER_ATTEMPT_MS, |ms| {
        ms.min(MAX_WAIT_PER_ATTEMPT_MS)
      });
      let wait_timeout = if nowait || remaining == Some(0) {
        -1
      } else {
        i64::try_from(cap).unwrap_or(1_000)
      };
      let force_single = key_li.len() == 1 && (!nowait || self.state.wait_on_active_lock);
      let req = PessimisticReq {
        key_li: key_li.to_vec(),
        primary: primary.clone(),
        start_ts: self.state.start_ts,
        lock_ttl: self.state.lock_ttl_ms,
        for_update_ts: self.state.for_update_ts,
        wait_timeout,
        force_single,
        return_value: return_all || force_single,
        first_lock,
        budget: self.budget,
        now,
        request_source: None,
      };
      match self
        .cluster
        .pessimistic_lock(
          req,
          key_li.len() == 1,
          self.state.wait_on_active_lock,
          &self.keyspace,
        )
        .await
      {
        Ok(resp) => {
          if !resp.force_li.is_empty() {
            for force in &resp.force_li {
              self.state.for_update_ts = self
                .state
                .for_update_ts
                .max(force.conflict_ts.saturating_add(1));
            }
            self.remember_lock(key_li);
            self.start_heartbeat();
            return Ok(if return_all {
              force_value_for_li(key_li, &resp.force_li, &resp.value_li)
            } else {
              Vec::new()
            });
          }
          if resp.conflict_li.is_empty() {
            self.remember_lock(key_li);
            self.start_heartbeat();
            return Ok(if return_all {
              resp.value_li
            } else {
              Vec::new()
            });
          }
          if nowait {
            // Probing one key must not release locks held by other statements.
            return Err(KvError::KeyLocked(Box::new(resp.conflict_li[0].clone())));
          }
          if remaining == Some(0) {
            return Err(KvError::Timeout(budget_timeout_kind(self.budget)));
          }
        }
        Err(KvError::KeyLocked(locked)) => {
          if nowait {
            return Err(KvError::KeyLocked(locked));
          }
          if remaining == Some(0) {
            return Err(KvError::Timeout(budget_timeout_kind(self.budget)));
          }
        }
        Err(KvError::Conflict) if self.state.wait_on_active_lock && conflict_retry < 64 => {
          if remaining == Some(0) {
            return Err(KvError::Timeout(budget_timeout_kind(self.budget)));
          }
          conflict_retry += 1;
          self.state.for_update_ts = self.cluster.tso_one();
        }
        Err(err @ (KvError::Deadlock | KvError::Timeout(_))) => {
          return Err(err);
        }
        Err(err) => {
          return Err(err);
        }
      }
      sleep(Duration::from_millis(1)).await;
    }
  }

  /// Sets the primary key when the transaction has none yet.
  pub fn ensure_primary(&mut self, key: &[u8]) {
    self.state.ensure_primary(key);
  }

  /// Recomputes a stale primary after a lock or buffer change.
  pub fn refresh_primary(&mut self) {
    self.state.refresh_primary();
  }

  /// Releases a subset of held pessimistic locks.
  pub async fn pessimistic_rollback(&mut self, key_li: &[Vec<u8>]) -> KvResult<()> {
    self.assert_keyspace(self.keyspace.id())?;
    for key in key_li {
      let physical = self.keyspace.pack_key(key);
      self
        .cluster
        .release_lock(&physical, self.state.start_ts, self.state.for_update_ts);
    }
    self.state.forget_lock_li(key_li);
    Ok(())
  }

  /// Flushes one optimistic pipelined chunk.
  pub async fn flush_chunk(&mut self) -> KvResult<usize> {
    self.assert_keyspace(self.keyspace.id())?;
    if !self.state.can_flush() {
      return Err(KvError::RegionError(
        "pipelined flush requires an optimistic transaction without locks",
      ));
    }
    let cnt = self.state.buffer.len();
    if cnt == 0 {
      return Ok(0);
    }
    self.state.next_generation();
    let mutation_li = self.state.take_buffer();
    for entry in &mutation_li {
      let physical = self.keyspace.pack_key(&entry.key);
      self
        .cluster
        .txn_buffer_insert(self.state.start_ts, physical, entry.write_value());
      self.state.flushed_key_li.insert(entry.key.clone());
    }
    self.state.flushed = true;
    self.start_heartbeat();
    Ok(cnt)
  }

  /// Reads values already flushed by this pipelined transaction.
  pub async fn buffer_batch_get(&self, key_li: &[Vec<u8>]) -> KvResult<Vec<Option<Vec<u8>>>> {
    let mut out = Vec::with_capacity(key_li.len());
    for key in key_li {
      out.push(self.get(key).await?);
    }
    Ok(out)
  }

  /// Commits through 1PC, async commit or 2PC.
  pub async fn commit(&mut self) -> KvResult<CommitOutcome> {
    self.assert_keyspace(self.keyspace.id())?;
    self.state.ensure_active()?;
    let pending = self.state.take_buffer();
    let flushed = self.state.flushed;
    let mut write_li = self.cluster.txn_buffer_li(self.state.start_ts);
    write_li.extend(pending.iter().filter_map(|entry| match entry.op {
      MutOp::Lock | MutOp::SharedLock => None,
      _ => Some((self.keyspace.pack_key(&entry.key), entry.write_value())),
    }));
    let total = write_li.len();
    if total == 0 && self.state.lock_li.is_empty() {
      return Err(KvError::RegionError("commit without mutations"));
    }
    // A lock key with no matching mutation and a primary outside the mutation
    // region make the single-region prewrite-and-commit fusion unsafe.
    let lock_covered = lock_li_covered(&self.state.lock_li, &pending);
    let route_li = route_entry_li(&pending, &self.state.lock_li, self.state.primary.as_deref());
    let region_cnt = self.region_cnt(&route_li);
    let plan = CommitPlan::select(flushed, region_cnt, total);
    let one_pc = plan.one_pc && lock_covered && self.state.primary.is_some();
    let async_commit = plan.async_commit;
    let lock_ts = self.state.for_update_ts.max(self.state.start_ts);
    for (physical, _) in &write_li {
      let check_ts = self
        .keyspace
        .strip_key(physical)
        .ok()
        .filter(|key| self.state.has_lock(key))
        .map_or(self.state.start_ts, |_| lock_ts);
      if self
        .cluster
        .has_conflict_at(physical, self.state.start_ts, check_ts)
      {
        self.state.restore_buffer(pending);
        return Err(KvError::Conflict);
      }
    }
    let (commit_ts, kind) = if one_pc {
      (self.cluster.tso_one(), CommitKind::OnePc)
    } else if async_commit {
      let min_commit_ts = self.cluster.tso_one().max(lock_ts + 1);
      let max_commit_ts = lock_ts.saturating_add(self.async_commit_offset_ms << TSO_LOGICAL_BITS);
      if min_commit_ts <= max_commit_ts {
        (min_commit_ts, CommitKind::AsyncCommit)
      } else {
        (self.cluster.tso_one().max(min_commit_ts), CommitKind::TwoPc)
      }
    } else {
      (self.cluster.tso_one(), CommitKind::TwoPc)
    };
    self.cluster.commit_write(
      write_li,
      self.state.start_ts,
      commit_ts,
      self.state.txn_source,
    );
    self.cluster.drop_txn(self.state.start_ts);
    for entry in pending {
      self.state.flushed_key_li.insert(entry.key);
    }
    let _ = self.state.take_lock_li();
    self.state.committed = true;
    self.stop_heartbeat();
    Ok(CommitOutcome { commit_ts, kind })
  }

  /// Rolls the transaction back and releases every lock.
  pub async fn rollback(&mut self) -> KvResult<()> {
    if self.state.rolled_back {
      return Ok(());
    }
    self.cluster.drop_txn(self.state.start_ts);
    self.state.clear_state();
    self.state.rolled_back = true;
    self.stop_heartbeat();
    Ok(())
  }

  /// Renews the lease once, returning the new TTL.
  pub fn heartbeat_once(&self) -> KvResult<u64> {
    let Some(primary) = self.state.primary.as_ref() else {
      return Err(KvError::RegionError("heartbeat without primary"));
    };
    let physical = self.keyspace.pack_key(primary);
    Ok(
      self
        .cluster
        .heartbeat_lock(&physical, self.state.start_ts, self.state.lock_ttl_ms),
    )
  }

  /// Number of regions the mutations touch.
  fn region_cnt(&self, mutation_li: &[MutationEntry]) -> usize {
    if mutation_li.is_empty() {
      return 0;
    }
    let mut begin: Option<Vec<u8>> = None;
    let mut end: Option<Vec<u8>> = None;
    for entry in mutation_li {
      let physical = self.keyspace.pack_key(&entry.key);
      begin = Some(match begin {
        Some(cur) if cur <= physical => cur,
        _ => physical.clone(),
      });
      end = Some(match end {
        Some(cur) if cur >= physical => cur,
        _ => physical,
      });
    }
    let begin = begin.unwrap_or_default();
    let end = end.map(|key| {
      let mut next = key;
      next.push(0);
      next
    });
    self
      .cluster
      .region_cnt(&begin, end.as_deref().unwrap_or_default())
      .max(1)
  }

  /// Records successfully acquired locks.
  fn remember_lock(&mut self, key_li: &[Vec<u8>]) {
    self.state.remember_lock_li(key_li);
  }

  /// Spawns the lease renewal task once.
  fn start_heartbeat(&mut self) {
    if self.heartbeat.is_some() {
      return;
    }
    let Some(primary) = self.state.primary.as_ref() else {
      return;
    };
    let source = AbortSource::new();
    let token = source.token();
    let cluster = self.cluster.clone();
    let primary = self.keyspace.pack_key(primary);
    let start_ts = self.state.start_ts;
    let ttl = self.state.lock_ttl_ms;
    let period = Duration::from_millis((ttl / 3).max(1));
    let started = Instant::now();
    if try_spawn_local_in(OLTP_GROUP, async move {
      let mut interval = time::interval(period);
      loop {
        match hio::select(token.aborted(), interval.tick()).await {
          Either::Left(_) => return,
          Either::Right(_) => {
            let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            cluster.heartbeat_lock(&primary, start_ts, ttl.saturating_add(elapsed_ms));
          }
        }
      }
    })
    .is_err()
    {
      return;
    }
    self.heartbeat = Some(source);
  }

  /// Stops the lease renewal task.
  fn stop_heartbeat(&mut self) {
    if let Some(source) = self.heartbeat.take() {
      source.abort();
    }
  }
}

impl Drop for MockTxn {
  fn drop(&mut self) {
    if self.state.is_active()
      && (!self.state.lock_li.is_empty() || self.state.flushed || !self.state.buffer.is_empty())
    {
      self.cluster.drop_txn(self.state.start_ts);
    }
    self.stop_heartbeat();
  }
}

/// Sync inspection surface that `enum_dispatch` forwards.
#[enum_dispatch]
pub trait TxnView {
  /// Transaction start timestamp.
  fn start_ts(&self) -> u64;
  /// Shared transaction state.
  fn txn_state(&self) -> &TxnState;
  /// Buffers a put.
  fn put(&mut self, key: &[u8], value: &[u8]) -> KvResult<()>;
  /// Buffers a delete.
  fn delete(&mut self, key: &[u8]) -> KvResult<()>;
  /// Buffers a lock-only mutation.
  fn lock_key(&mut self, key: &[u8]) -> KvResult<()>;
}

impl<C: KvClient + Clone + 'static> TxnView for TiKvTxn<C> {
  fn start_ts(&self) -> u64 {
    TiKvTxn::start_ts(self)
  }

  fn txn_state(&self) -> &TxnState {
    TiKvTxn::state(self)
  }

  fn put(&mut self, key: &[u8], value: &[u8]) -> KvResult<()> {
    TiKvTxn::put(self, key, value)
  }

  fn delete(&mut self, key: &[u8]) -> KvResult<()> {
    TiKvTxn::delete(self, key)
  }

  fn lock_key(&mut self, key: &[u8]) -> KvResult<()> {
    TiKvTxn::lock_key(self, key)
  }
}

impl TxnView for MockTxn {
  fn start_ts(&self) -> u64 {
    MockTxn::start_ts(self)
  }

  fn txn_state(&self) -> &TxnState {
    MockTxn::state(self)
  }

  fn put(&mut self, key: &[u8], value: &[u8]) -> KvResult<()> {
    MockTxn::put(self, key, value)
  }

  fn delete(&mut self, key: &[u8]) -> KvResult<()> {
    MockTxn::delete(self, key)
  }

  fn lock_key(&mut self, key: &[u8]) -> KvResult<()> {
    MockTxn::lock_key(self, key)
  }
}

/// Backend-agnostic transaction handle.
#[enum_dispatch(TxnView)]
pub enum KvTxnHandle {
  /// Real gRPC transaction.
  TiKv(TiKvTxn),
  /// Deterministic mock transaction.
  Mock(MockTxn),
}

impl KvTxnHandle {
  /// API v2 keyspace identifier bound to the wrapped transaction.
  #[inline]
  pub const fn keyspace_id(&self) -> KeyspaceId {
    match self {
      Self::TiKv(txn) => txn.keyspace_id(),
      Self::Mock(txn) => txn.keyspace_id(),
    }
  }

  /// Rejects operations attempting to cross into another keyspace.
  #[inline]
  pub fn assert_keyspace(&self, expected: KeyspaceId) -> KvResult<()> {
    match self {
      Self::TiKv(txn) => txn.assert_keyspace(expected),
      Self::Mock(txn) => txn.assert_keyspace(expected),
    }
  }

  /// Replaces the active timeout budget on the wrapped transaction.
  #[inline]
  pub const fn set_budget(&mut self, budget: TimeoutBudget) {
    match self {
      Self::TiKv(txn) => txn.set_budget(budget),
      Self::Mock(txn) => txn.set_budget(budget),
    }
  }

  /// Reads one key.
  pub async fn get(&self, key: &[u8]) -> KvResult<Option<Vec<u8>>> {
    match self {
      Self::TiKv(txn) => txn.get(key).await,
      Self::Mock(txn) => txn.get(key).await,
    }
  }

  /// Reads a batch of keys with read-your-own-writes.
  pub async fn batch_get(&self, key_li: &[Vec<u8>]) -> KvResult<Vec<Option<Vec<u8>>>> {
    match self {
      Self::TiKv(txn) => txn.batch_get(key_li).await,
      Self::Mock(txn) => txn.batch_get(key_li).await,
    }
  }

  /// Acquires pessimistic locks.
  pub async fn lock(&mut self, key_li: &[Vec<u8>], nowait: bool) -> KvResult<()> {
    match self {
      Self::TiKv(txn) => txn.lock(key_li, nowait).await,
      Self::Mock(txn) => txn.lock(key_li, nowait).await,
    }
  }

  /// Acquires pessimistic locks and returns existing values in a single round trip.
  pub async fn lock_and_fetch_li(
    &mut self,
    key_li: &[Vec<u8>],
    nowait: bool,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    match self {
      Self::TiKv(txn) => txn.lock_and_fetch_li(key_li, nowait).await,
      Self::Mock(txn) => txn.lock_and_fetch_li(key_li, nowait).await,
    }
  }

  /// Scans one logical range at the transaction snapshot.
  pub async fn scan(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    match self {
      Self::TiKv(txn) => txn.scan(begin, end, limit).await,
      Self::Mock(txn) => txn.scan(begin, end, limit).await,
    }
  }

  /// Scans one logical range in descending key order at the transaction snapshot.
  pub async fn scan_reverse(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    match self {
      Self::TiKv(txn) => txn.scan_reverse(begin, end, limit).await,
      Self::Mock(txn) => txn.scan_reverse(begin, end, limit).await,
    }
  }

  /// Sets the primary key when the transaction has none yet.
  pub fn ensure_primary(&mut self, key: &[u8]) {
    match self {
      Self::TiKv(txn) => txn.ensure_primary(key),
      Self::Mock(txn) => txn.ensure_primary(key),
    }
  }

  /// Recomputes a stale primary after a lock or buffer change.
  pub fn refresh_primary(&mut self) {
    match self {
      Self::TiKv(txn) => txn.refresh_primary(),
      Self::Mock(txn) => txn.refresh_primary(),
    }
  }

  /// Releases a subset of held pessimistic locks.
  pub async fn pessimistic_rollback(&mut self, key_li: &[Vec<u8>]) -> KvResult<()> {
    match self {
      Self::TiKv(txn) => txn.pessimistic_rollback(key_li).await,
      Self::Mock(txn) => txn.pessimistic_rollback(key_li).await,
    }
  }

  /// Flushes one pipelined chunk.
  pub async fn flush_chunk(&mut self) -> KvResult<usize> {
    match self {
      Self::TiKv(txn) => txn.flush_chunk().await,
      Self::Mock(txn) => txn.flush_chunk().await,
    }
  }

  /// Reads flushed values of this transaction.
  pub async fn buffer_batch_get(&self, key_li: &[Vec<u8>]) -> KvResult<Vec<Option<Vec<u8>>>> {
    match self {
      Self::TiKv(txn) => txn.buffer_batch_get(key_li).await,
      Self::Mock(txn) => txn.buffer_batch_get(key_li).await,
    }
  }

  /// Commits the transaction.
  pub async fn commit(&mut self) -> KvResult<CommitOutcome> {
    match self {
      Self::TiKv(txn) => txn.commit().await,
      Self::Mock(txn) => txn.commit().await,
    }
  }

  /// Rolls the transaction back.
  pub async fn rollback(&mut self) -> KvResult<()> {
    match self {
      Self::TiKv(txn) => txn.rollback().await,
      Self::Mock(txn) => txn.rollback().await,
    }
  }
}

/// Whether every held pessimistic lock has a matching prewrite mutation.
///
/// One-phase commit only prewrites and commits the buffered mutations, so a
/// lock-only key outside that list would survive the fused commit.
fn lock_li_covered(lock_li: &[Vec<u8>], entry_li: &[MutationEntry]) -> bool {
  if lock_li.is_empty() {
    return true;
  }
  let mut key_set = HashSet::with_capacity(entry_li.len());
  for entry in entry_li {
    key_set.insert(entry.key.as_slice());
  }
  lock_li.iter().all(|key| key_set.contains(key.as_slice()))
}

/// Region-routing probe over pending mutations, held locks and the primary.
///
/// One-phase commit fuses prewrite and commit into a single region, so the
/// probe must include every key that would otherwise route to another region.
fn route_entry_li(
  pending: &[MutationEntry],
  lock_li: &[Vec<u8>],
  primary: Option<&[u8]>,
) -> Vec<MutationEntry> {
  let mut entry_li = Vec::with_capacity(pending.len() + lock_li.len() + 1);
  entry_li.extend(pending.iter().map(|entry| MutationEntry::lock(&entry.key)));
  entry_li.extend(lock_li.iter().map(|key| MutationEntry::lock(key)));
  if let Some(primary) = primary
    && !entry_li.iter().any(|entry| entry.key.as_slice() == primary)
  {
    entry_li.push(MutationEntry::lock(primary));
  }
  entry_li
}

/// Maps force-locked values back into `key_li` request order.
fn force_value_for_li(
  key_li: &[Vec<u8>],
  force_li: &[ForceLockResult],
  fallback_li: &[Option<Vec<u8>>],
) -> Vec<Option<Vec<u8>>> {
  key_li
    .iter()
    .enumerate()
    .map(|(idx, key)| {
      force_li.iter().find(|entry| entry.key == *key).map_or_else(
        || fallback_li.get(idx).cloned().flatten(),
        |entry| entry.value.clone(),
      )
    })
    .collect()
}

/// Deadline kind reported when a lock wait exhausts its budget.
fn budget_timeout_kind(budget: TimeoutBudget) -> TimeoutKind {
  budget
    .effective_deadline()
    .and_then(|deadline| budget.expired_kind(deadline))
    .unwrap_or(TimeoutKind::Lock)
}
