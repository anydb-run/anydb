//! SQL transaction router: pessimistic locks, pipelined DML, `SAVEPOINT` and
//! distributed serializable validation.
//!
//! The router owns the local mutation overlay, the savepoint stack and the
//! read/predicate sets. TiKV only sees a lock or a prewrite when the SQL layer
//! is actually ready for it, so an `EXCEPTION` block can roll back a
//! subtransaction without issuing a single range-lock release for outer keys.

use core::{ops::Bound, slice::from_ref};
use std::{
  collections::BTreeMap,
  mem::take,
  time::{Duration, Instant},
};

use anydb_base::{ScopeId, TimeoutBudget, TimeoutKind};
use anydb_kv::{
  GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvTxnHandle, MockCluster, MockTxn,
  ReadMode, TiKvClient, TiKvTxn, TxnCfg, TxnMode, TxnView,
};
use anydb_tuple::KeyBuf;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  scope::{decode_epoch, ssi_epoch_key},
};

/// Upper bound of one storage page fetched by [`SqlTxn::scan`].
///
/// Local overlay deletes can make a page return fewer visible rows than
/// requested, so the scan keeps advancing until the caller's limit is met or
/// storage is exhausted.
const SCAN_PAGE_MAX: u32 = 1_024;

/// Snapshot isolation level requested by the SQL session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IsolationLevel {
  /// Each statement sees the latest committed snapshot.
  ReadCommitted,
  /// One snapshot per transaction, which still admits write skew.
  #[default]
  RepeatableRead,
  /// Distributed serializable snapshot isolation.
  Serializable,
}

impl IsolationLevel {
  /// Whether statements see the latest committed snapshot (`READ COMMITTED`).
  #[inline]
  pub const fn is_read_committed(self) -> bool {
    matches!(self, Self::ReadCommitted)
  }

  /// Whether predicate and read-set validation runs at commit.
  #[inline]
  pub const fn is_serializable(self) -> bool {
    matches!(self, Self::Serializable)
  }

  /// Whether a newer commit under a pessimistic lock aborts the transaction.
  ///
  /// PostgreSQL raises `40001` for both repeatable read and serializable once
  /// a `FOR UPDATE` lock reports a newer commit; read committed keeps going.
  #[inline]
  pub const fn rejects_write_conflict(self) -> bool {
    matches!(self, Self::RepeatableRead | Self::Serializable)
  }
}

/// SQL locking strength requested by `FOR UPDATE` / `FOR SHARE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LockStrength {
  /// `FOR UPDATE`.
  #[default]
  Update,
  /// `FOR NO KEY UPDATE`.
  NoKeyUpdate,
  /// `FOR SHARE`.
  Share,
  /// `FOR KEY SHARE`.
  KeyShare,
}

/// What a lock statement does when a key is already locked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LockWaitPolicy {
  /// Block until the holder commits or rolls back.
  #[default]
  Wait,
  /// Fail immediately with `55P03`.
  NoWait,
  /// Silently skip conflicting rows.
  SkipLocked,
}

/// PostgreSQL transaction status marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TxnStateTag {
  /// No transaction is running on the session.
  #[default]
  Idle,
  /// A transaction accepts statements.
  Active,
  /// A statement failed; only `ROLLBACK` and `ROLLBACK TO SAVEPOINT` work.
  Failed,
}

impl TxnStateTag {
  /// PostgreSQL `PQtransactionStatus` style character.
  #[inline]
  pub const fn as_char(self) -> char {
    match self {
      Self::Idle => 'I',
      Self::Active => 'T',
      Self::Failed => 'E',
    }
  }
}

/// Protocol-neutral DDL interaction with an explicit transaction block.
///
/// The SQL layer maps its dialect's `TxnDdlMode` onto this policy, so this
/// crate stays free of any dependency on `sql/dialect` while still owning the
/// transaction semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnDdlPolicy {
  /// DDL participates in the surrounding commit or rollback (PostgreSQL).
  Transactional,
  /// DDL implicitly commits before and after execution (MariaDB / Oracle).
  ImplicitCommitBeforeAfter,
}

impl TxnDdlPolicy {
  /// Whether a DDL statement must commit the active transaction first.
  #[inline]
  pub const fn implicit_commit(self) -> bool {
    matches!(self, Self::ImplicitCommitBeforeAfter)
  }
}

/// One buffered write at a savepoint depth.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OverlayEntry {
  /// Savepoint depth that produced the write.
  pub depth: u16,
  /// New value, or `None` for a delete.
  pub value: Option<Vec<u8>>,
}

/// Local write stack keyed by logical key in memcomparable order.
pub type MutationOverlay = BTreeMap<KeyBuf, Vec<OverlayEntry>>;

/// One uncommitted `NOTIFY` payload tagged with its savepoint depth.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notice {
  /// Savepoint depth that produced the notification.
  pub depth: u16,
  /// Opaque notification payload delivered on commit.
  pub payload: Vec<u8>,
}

/// One named savepoint and the depth it opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Savepoint {
  /// Savepoint name, shadows earlier names of the same value.
  pub name: LocalHipStr<'static>,
  /// Depth opened by this savepoint.
  pub depth: u16,
}

/// Effect of one `ROLLBACK TO SAVEPOINT`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RollbackReport {
  /// Pessimistic locks released because they were acquired in the subtransaction.
  pub released_lock_n: usize,
  /// Buffered writes discarded.
  pub removed_write_n: usize,
  /// Buffered `NOTIFY` payloads discarded.
  pub removed_notice_n: usize,
}

/// Result of a successful commit.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TxnOutcome {
  /// Commit timestamp assigned by TiKV, or the start timestamp when no write
  /// reached the storage layer.
  pub commit_ts: u64,
  /// Notifications that become visible after the commit.
  pub notice_li: Vec<Notice>,
  /// Logical bytes and rows this commit made durable.
  pub usage: UsageDelta,
}

/// Logical storage change of one statement or savepoint.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UsageDelta {
  /// Change in encoded row bytes.
  pub logical_byte_delta: i64,
  /// Change in encoded secondary-index bytes.
  pub index_byte_delta: i64,
  /// Rows inserted, updated or deleted.
  pub row_write_cnt: u64,
}

impl UsageDelta {
  /// Adds another delta into this one.
  #[inline]
  pub fn add(&mut self, other: Self) {
    self.logical_byte_delta = self
      .logical_byte_delta
      .saturating_add(other.logical_byte_delta);
    self.index_byte_delta = self.index_byte_delta.saturating_add(other.index_byte_delta);
    self.row_write_cnt = self.row_write_cnt.saturating_add(other.row_write_cnt);
  }

  /// Whether the delta records no change.
  #[inline]
  pub const fn is_zero(self) -> bool {
    self.logical_byte_delta == 0 && self.index_byte_delta == 0 && self.row_write_cnt == 0
  }
}

/// One savepoint-tagged usage record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct UsageEntry {
  /// Savepoint depth that produced the change.
  depth: u16,
  /// Recorded change.
  delta: UsageDelta,
}

/// Savepoint-safe stack of logical storage changes.
///
/// Writes record a delta at the current savepoint depth. `RELEASE` retags the
/// subtransaction records to the parent depth and `ROLLBACK TO` drops them, so
/// a rolled-back statement never reaches a tenant bill. Only [`Self::commit`]
/// drains the stack into the committed delta.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TxnUsageBuf {
  /// Records in statement order.
  entry_li: Vec<UsageEntry>,
}

impl TxnUsageBuf {
  /// Creates an empty buffer.
  #[inline]
  pub const fn new() -> Self {
    Self {
      entry_li: Vec::new(),
    }
  }

  /// Records one change at `depth`.
  #[inline]
  pub fn record(&mut self, depth: u16, delta: UsageDelta) {
    if !delta.is_zero() {
      self.entry_li.push(UsageEntry { depth, delta });
    }
  }

  /// Sum of every uncommitted record.
  pub fn pending(&self) -> UsageDelta {
    let mut out = UsageDelta::default();
    for entry in &self.entry_li {
      out.add(entry.delta);
    }
    out
  }

  /// Retags records of `depth` and below to `parent` after `RELEASE`.
  pub fn release_to(&mut self, depth: u16, parent: u16) {
    for entry in &mut self.entry_li {
      if entry.depth >= depth {
        entry.depth = parent;
      }
    }
  }

  /// Drops the records a `ROLLBACK TO` reverses.
  pub fn discard_from(&mut self, depth: u16) {
    self.entry_li.retain(|entry| entry.depth < depth);
  }

  /// Drains the stack into the delta of a successful commit.
  pub fn commit(&mut self) -> UsageDelta {
    let out = self.pending();
    self.entry_li.clear();
    out
  }

  /// Drops every uncommitted record.
  #[inline]
  pub fn rollback(&mut self) {
    self.entry_li.clear();
  }

  /// Number of recorded changes.
  #[inline]
  pub fn len(&self) -> usize {
    self.entry_li.len()
  }

  /// Whether no change is recorded.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.entry_li.is_empty()
  }
}

/// Transaction settings resolved from the session and tenant policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SqlTxnCfg {
  /// Storage transaction configuration.
  pub kv: TxnCfg,
  /// SQL isolation level.
  pub isolation: IsolationLevel,
  /// Statement, transaction and lock deadlines.
  pub budget: TimeoutBudget,
  /// `idle_in_transaction_session_timeout` deadline, when configured.
  ///
  /// [`TimeoutBudget`] carries the three in-statement deadlines; the idle
  /// deadline belongs to the session and is checked before every statement.
  pub idle_deadline: Option<Instant>,
  /// Explicit snapshot timestamp (`SET TRANSACTION SNAPSHOT`), overriding TSO allocation.
  pub snapshot_ts: Option<u64>,
  /// Session/policy `lock_timeout` in milliseconds (`0` disables the lock-wait bound).
  pub lock_wait_ms: u64,
  /// Whether `READ COMMITTED` snapshot reads validate latest commit timestamps via `ReadMode::RcCheckTs`.
  pub enable_rc_check_ts: bool,
}

impl SqlTxnCfg {
  /// Pessimistic, repeatable-read defaults for OLTP.
  #[inline]
  pub const fn new() -> Self {
    Self {
      kv: TxnCfg::new(),
      isolation: IsolationLevel::RepeatableRead,
      budget: TimeoutBudget::empty(),
      idle_deadline: None,
      snapshot_ts: None,
      lock_wait_ms: 0,
      enable_rc_check_ts: false,
    }
  }

  /// Selects the isolation level.
  #[inline]
  pub const fn with_isolation(mut self, isolation: IsolationLevel) -> Self {
    self.isolation = isolation;
    self
  }

  /// Attaches the resolved deadlines.
  #[inline]
  pub const fn with_budget(mut self, budget: TimeoutBudget) -> Self {
    self.budget = budget;
    self
  }

  /// Marks the transaction as an inbound replication write.
  ///
  /// Only the low eight bits participate, matching TiKV CDC
  /// `txn_source & 0xFF != 0` loop filtering.
  #[inline]
  pub const fn with_txn_source(mut self, txn_source: u64) -> Self {
    self.kv.txn_source = txn_source & 0xFF;
    self
  }

  /// Attaches the `idle_in_transaction_session_timeout` deadline.
  #[inline]
  pub const fn with_idle_deadline(mut self, deadline: Option<Instant>) -> Self {
    self.idle_deadline = deadline;
    self
  }

  /// Pins the transaction read timestamp to an exported snapshot timestamp.
  #[inline]
  pub const fn with_snapshot_ts(mut self, ts: u64) -> Self {
    self.snapshot_ts = Some(ts);
    self
  }

  /// Configures the lock-wait timeout in milliseconds used only while waiting on a lock.
  #[inline]
  pub const fn with_lock_wait_ms(mut self, ms: u64) -> Self {
    self.lock_wait_ms = ms;
    self
  }

  /// Selects the pessimistic concurrency mode.
  #[inline]
  pub const fn pessimistic(mut self) -> Self {
    self.kv.mode = TxnMode::Pessimistic;
    self
  }

  /// Selects the optimistic concurrency mode.
  #[inline]
  pub const fn optimistic(mut self) -> Self {
    self.kv.mode = TxnMode::Optimistic;
    self
  }

  /// Enables `ReadMode::RcCheckTs` for `READ COMMITTED` reads.
  #[inline]
  pub const fn with_rc_check_ts(mut self, enabled: bool) -> Self {
    self.enable_rc_check_ts = enabled;
    self
  }
}

impl Default for SqlTxnCfg {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Fresh-read probe used for cross-node serializable validation.
enum Probe {
  /// Deterministic in-memory cluster.
  Mock(MockCluster),
  /// Real TiKV cluster.
  TiKv(TiKvClient),
}

impl Probe {
  /// Allocates one timestamp.
  async fn tso(&self) -> Result<u64> {
    Ok(match self {
      Self::Mock(cluster) => cluster.tso_one(),
      Self::TiKv(client) => client.tso().await?,
    })
  }

  /// Reads one logical key at a fresh timestamp under the statement budget.
  async fn get(
    &self,
    keyspace: &KeyspaceCodec,
    key: &[u8],
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<Vec<u8>>> {
    match self {
      Self::Mock(cluster) => {
        if let Some(kind) = budget.expired_kind(Instant::now()) {
          return Err(Error::Timeout(kind));
        }
        Ok(cluster.get_value(&keyspace.pack_key(key), ts))
      }
      Self::TiKv(client) => {
        let value_li = client
          .get(GetReq {
            key_li: vec![key.to_vec()],
            ts,
            mode: ReadMode::Leader,
            budget,
            now: Instant::now(),
            request_source: None,
          })
          .await?;
        Ok(value_li.into_iter().next().flatten())
      }
    }
  }

  /// Whether another transaction changed or locked `key` after `start_ts`.
  ///
  /// A real cluster detects the collision through the `Mutation::Lock`
  /// prewritten for every point-read key, so only the mock needs an explicit
  /// probe here.
  fn conflict(&self, keyspace: &KeyspaceCodec, key: &[u8], start_ts: u64) -> bool {
    match self {
      Self::Mock(cluster) => cluster.has_conflict(&keyspace.pack_key(key), start_ts),
      Self::TiKv(_) => false,
    }
  }
}

/// One SQL transaction over TiKV.
pub struct SqlTxn {
  txn: KvTxnHandle,
  probe: Probe,
  keyspace: KeyspaceCodec,
  isolation: IsolationLevel,
  state: TxnStateTag,
  budget: TimeoutBudget,
  idle_deadline: Option<Instant>,
  lock_wait_ms: u64,
  depth: u16,
  savepoint_li: Vec<Savepoint>,
  overlay: MutationOverlay,
  write_order: Vec<KeyBuf>,
  first_locked_depth: HashMap<KeyBuf, u16>,
  notice_li: Vec<Notice>,
  usage: TxnUsageBuf,
  read_key_li: HashSet<KeyBuf>,
  epoch_read_li: HashMap<KeyBuf, u64>,
  epoch_write_li: HashMap<KeyBuf, u16>,
  flushed: bool,
}

impl SqlTxn {
  /// Starts a transaction against the deterministic mock cluster.
  pub async fn begin_mock(
    cluster: MockCluster,
    keyspace: KeyspaceCodec,
    mut cfg: SqlTxnCfg,
  ) -> Result<Self> {
    if cfg.isolation == IsolationLevel::ReadCommitted && cfg.enable_rc_check_ts {
      cfg.kv.read_mode = ReadMode::RcCheckTs;
    }
    cfg.kv.wait_on_active_lock = true;
    let txn = MockTxn::begin_at(
      cluster.clone(),
      keyspace.clone(),
      cfg.kv,
      cfg.budget,
      cfg.snapshot_ts.unwrap_or(0),
    )
    .await?;
    Ok(Self::new(
      KvTxnHandle::Mock(txn),
      Probe::Mock(cluster),
      keyspace,
      cfg,
    ))
  }

  /// Starts a transaction against a real TiKV cluster.
  pub async fn begin_tikv(client: TiKvClient, mut cfg: SqlTxnCfg) -> Result<Self> {
    if cfg.isolation == IsolationLevel::ReadCommitted && cfg.enable_rc_check_ts {
      cfg.kv.read_mode = ReadMode::RcCheckTs;
    }
    cfg.kv.wait_on_active_lock = true;
    let keyspace = client.keyspace().clone();
    let txn = TiKvTxn::begin_at(
      client.clone(),
      cfg.kv,
      cfg.budget,
      cfg.snapshot_ts.unwrap_or(0),
    )
    .await?;
    Ok(Self::new(
      KvTxnHandle::TiKv(txn),
      Probe::TiKv(client),
      keyspace,
      cfg,
    ))
  }

  /// Wraps a started transaction.
  fn new(txn: KvTxnHandle, probe: Probe, keyspace: KeyspaceCodec, cfg: SqlTxnCfg) -> Self {
    Self {
      txn,
      probe,
      keyspace,
      isolation: cfg.isolation,
      state: TxnStateTag::Active,
      budget: cfg.budget,
      idle_deadline: cfg.idle_deadline,
      lock_wait_ms: cfg.lock_wait_ms,
      depth: 0,
      savepoint_li: Vec::new(),
      overlay: BTreeMap::new(),
      write_order: Vec::new(),
      first_locked_depth: HashMap::new(),
      notice_li: Vec::new(),
      usage: TxnUsageBuf::new(),
      read_key_li: HashSet::new(),
      epoch_read_li: HashMap::new(),
      epoch_write_li: HashMap::new(),
      flushed: false,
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

  /// Buffered local writes.
  #[inline]
  pub const fn overlay(&self) -> &MutationOverlay {
    &self.overlay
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
      .first_locked_depth
      .get(&KeyBuf::from_slice(key))
      .copied()
  }

  /// Whether a pipelined chunk already reached TiKV.
  #[inline]
  pub const fn is_flushed(&self) -> bool {
    self.flushed
  }

  /// Marks the transaction aborted after a statement failure.
  #[inline]
  pub fn mark_failed(&mut self) {
    if self.state == TxnStateTag::Active {
      self.state = TxnStateTag::Failed;
    }
  }

  /// Reads one key through the overlay and the transaction snapshot.
  pub async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    self.guard()?;
    if let Some(stack) = self.overlay.get(&KeyBuf::from_slice(key))
      && let Some(last) = stack.last()
    {
      return Ok(last.value.clone());
    }
    let result = self.txn.get(key).await.map_err(Error::from);
    let value = self.settle(result)?;
    if self.isolation.is_serializable() {
      self.read_key_li.insert(KeyBuf::from_slice(key));
    }
    Ok(value)
  }

  /// Reads a batch of keys through the overlay and the transaction snapshot.
  ///
  /// Keys already covered by the local overlay never reach storage, and the
  /// remaining keys are fetched in one snapshot round so multi-region
  /// `BatchPointGet` and `IndexLookUp` handle probes stay concurrent.
  pub async fn batch_get(&mut self, key_li: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
    self.guard()?;
    // A single-key probe avoids the three bookkeeping lists of the batch path;
    // ORM point reads reach this shape for every primary-key lookup.
    if let [key] = key_li {
      let buf = KeyBuf::from_slice(key);
      if let Some(stack) = self.overlay.get(&buf) {
        return Ok(vec![stack.last().and_then(|entry| entry.value.clone())]);
      }
      let result = self.txn.batch_get(from_ref(key)).await.map_err(Error::from);
      let value_li = self.settle(result)?;
      if self.isolation.is_serializable() {
        self.read_key_li.insert(buf);
      }
      return Ok(value_li);
    }
    let mut out: Vec<Option<Vec<u8>>> = Vec::with_capacity(key_li.len());
    let mut missing_li = Vec::with_capacity(key_li.len());
    let mut missing_pos_li = Vec::with_capacity(key_li.len());
    for (position, key) in key_li.iter().enumerate() {
      match self.overlay.get(&KeyBuf::from_slice(key)) {
        Some(stack) => out.push(stack.last().and_then(|entry| entry.value.clone())),
        None => {
          out.push(None);
          missing_li.push(key.clone());
          missing_pos_li.push(position);
        }
      }
    }
    if missing_li.is_empty() {
      return Ok(out);
    }
    let result = self.txn.batch_get(&missing_li).await.map_err(Error::from);
    let value_li = self.settle(result)?;
    for (position, value) in missing_pos_li.into_iter().zip(value_li) {
      if let Some(slot) = out.get_mut(position) {
        *slot = value;
      }
    }
    if self.isolation.is_serializable() {
      for key in &missing_li {
        self.read_key_li.insert(KeyBuf::from_slice(key));
      }
    }
    Ok(out)
  }

  /// Scans a logical range, merging the local overlay over the snapshot.
  pub async fn scan(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    self.guard()?;
    if !end.is_empty() && begin >= end {
      return Ok(Vec::new());
    }
    // A pipelined chunk already reached TiKV, where a snapshot scan cannot see
    // it; refusing is safer than silently returning a partial relation.
    if self.txn.txn_state().flushed {
      return Err(Error::Unsupported("range scan after a pipelined flush"));
    }
    let cap = if limit == 0 {
      u32::MAX as usize
    } else {
      limit as usize
    };
    let page = cap.min(SCAN_PAGE_MAX as usize).max(1) as u32;
    let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut cursor = begin.to_vec();
    loop {
      let base = self.txn.scan(&cursor, end, page).await.map_err(Error::from);
      let base = self.settle(base)?;
      let exhausted = base.len() < page as usize;
      let last = base.last().map(|(key, _)| key.clone());
      merged.extend(base);
      if let Some(last) = last.as_deref() {
        self.apply_overlay(&mut merged, begin, end, Some(last));
      }
      if merged.len() >= cap || exhausted {
        break;
      }
      let Some(last) = last else {
        break;
      };
      let mut next = last;
      next.push(0);
      if (!end.is_empty() && next.as_slice() >= end) || next <= cursor {
        break;
      }
      cursor = next;
    }
    self.apply_overlay(&mut merged, begin, end, None);
    Ok(merged.into_iter().take(cap).collect())
  }

  /// Scans a logical range in descending key order, merging the local overlay over the snapshot.
  pub async fn scan_reverse(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    self.guard()?;
    if end.is_empty() {
      return Err(Error::Unsupported("unbounded reverse scan"));
    }
    if begin >= end {
      return Ok(Vec::new());
    }
    if self.txn.txn_state().flushed {
      return Err(Error::Unsupported("range scan after a pipelined flush"));
    }
    let cap = if limit == 0 {
      u32::MAX as usize
    } else {
      limit as usize
    };
    let page = cap.min(SCAN_PAGE_MAX as usize).max(1) as u32;
    let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut cursor = end.to_vec();
    loop {
      let base = self
        .txn
        .scan_reverse(begin, &cursor, page)
        .await
        .map_err(Error::from);
      let base = self.settle(base)?;
      let exhausted = base.len() < page as usize;
      let prev_cursor = cursor.clone();
      let last = base.last().map(|(key, _)| key.clone());
      merged.extend(base);
      if let Some(last) = last.as_deref() {
        self.apply_overlay(&mut merged, last, &prev_cursor, None);
      } else {
        self.apply_overlay(&mut merged, begin, &prev_cursor, None);
      }
      if merged.len() >= cap || exhausted {
        break;
      }
      let Some(last) = last else {
        break;
      };
      if last.as_slice() <= begin || last.as_slice() >= prev_cursor.as_slice() {
        break;
      }
      cursor = last;
    }
    if merged.len() < cap {
      self.apply_overlay(&mut merged, begin, &cursor, None);
    }
    Ok(merged.into_iter().rev().take(cap).collect())
  }

  /// Overlays local writes and tombstones up to `upper` (inclusive).
  fn apply_overlay(
    &self,
    merged: &mut BTreeMap<Vec<u8>, Vec<u8>>,
    begin: &[u8],
    end: &[u8],
    upper: Option<&[u8]>,
  ) {
    if self.overlay.is_empty() {
      return;
    }
    let start_key = KeyBuf::from_slice(begin);
    let end_bound = match upper {
      Some(bound) if !end.is_empty() && bound >= end => Bound::Excluded(KeyBuf::from_slice(end)),
      Some(bound) => Bound::Included(KeyBuf::from_slice(bound)),
      None if !end.is_empty() => Bound::Excluded(KeyBuf::from_slice(end)),
      None => Bound::Unbounded,
    };
    for (key, stack) in self.overlay.range((Bound::Included(start_key), end_bound)) {
      let raw = key.as_slice();
      if let Some(last) = stack.last() {
        match &last.value {
          Some(value) => {
            merged.insert(raw.to_vec(), value.clone());
          }
          None => {
            merged.remove(raw);
          }
        }
      }
    }
  }

  /// Buffers one put at the current savepoint depth.
  pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
    self.guard()?;
    self.push_overlay(key, Some(value.to_vec()));
    Ok(())
  }

  /// Buffers one delete at the current savepoint depth.
  pub fn delete(&mut self, key: &[u8]) -> Result<()> {
    self.guard()?;
    self.push_overlay(key, None);
    Ok(())
  }

  /// Reads the SSI epoch row of one table or scope at the snapshot.
  ///
  /// A predicate scan calls this before returning rows; commit asserts the
  /// epoch did not advance, which is what makes a phantom write visible.
  pub async fn track_epoch(
    &mut self,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
  ) -> Result<u64> {
    self.guard()?;
    if !self.isolation.is_serializable() {
      return Ok(0);
    }
    let key = ssi_epoch_key(phys_table_id, scope_id);
    let raw = self.txn.get(&key).await.map_err(Error::from);
    let raw = self.settle(raw)?;
    let epoch = decode_epoch(raw.as_deref());
    self.epoch_read_li.insert(KeyBuf::from_slice(&key), epoch);
    Ok(epoch)
  }

  /// Records that this transaction writes one table or scope.
  ///
  /// Commit bumps the corresponding epoch in the same TiKV transaction, so two
  /// concurrent predicate writers collide deterministically.
  pub fn note_table_write(&mut self, phys_table_id: i64, scope_id: Option<ScopeId>) {
    if self.isolation.is_serializable() {
      self
        .epoch_write_li
        .entry(KeyBuf::from_slice(&ssi_epoch_key(phys_table_id, scope_id)))
        .or_insert(self.depth);
    }
  }

  /// Acquires `FOR UPDATE` / `FOR SHARE` locks.
  ///
  /// TiKV 9 only has exclusive pessimistic locks, so `FOR SHARE` and `FOR KEY
  /// SHARE` map to `LockType::Pessimistic`; the SQL layer keeps the weaker
  /// strength for its own conflict reporting.
  pub async fn lock_key_li(
    &mut self,
    key_li: &[Vec<u8>],
    strength: LockStrength,
    policy: LockWaitPolicy,
  ) -> Result<Vec<Vec<u8>>> {
    let _ = strength;
    self.guard()?;
    let Some(first) = key_li.first() else {
      return Ok(Vec::new());
    };
    self.txn.ensure_primary(first);
    match policy {
      LockWaitPolicy::Wait => {
        let lock_guard = LockBudgetGuard::arm(&mut self.txn, self.budget, self.lock_wait_ms);
        let result = lock_guard.txn.lock(key_li, false).await.map_err(lock_error);
        drop(lock_guard);
        if let Err(err) = result {
          // A failed wait may have released every lock it held; never leave
          // `primary` pointing at a key this transaction no longer owns.
          self.txn.refresh_primary();
          self.state = TxnStateTag::Failed;
          return Err(err);
        }
        self.mark_locked(key_li);
        self.reject_force_conflict()?;
        Ok(key_li.to_vec())
      }
      LockWaitPolicy::NoWait => {
        let result = self.txn.lock(key_li, true).await.map_err(lock_error);
        if let Err(err) = result {
          self.txn.refresh_primary();
          self.state = TxnStateTag::Failed;
          return Err(err);
        }
        self.mark_locked(key_li);
        self.reject_force_conflict()?;
        Ok(key_li.to_vec())
      }
      LockWaitPolicy::SkipLocked => {
        let mut acquired = Vec::with_capacity(key_li.len());
        for key in key_li {
          // The probe key becomes primary only if it is genuinely ours; a
          // skipped key must never shadow the key that is actually locked.
          self.txn.ensure_primary(key);
          let single = from_ref(key);
          match self.txn.lock(single, true).await {
            Ok(()) => {
              self.mark_locked(single);
              self.txn.refresh_primary();
              acquired.push(key.clone());
            }
            Err(KvError::KeyLocked(_)) => self.txn.refresh_primary(),
            Err(err) => {
              self.txn.refresh_primary();
              self.state = TxnStateTag::Failed;
              return Err(lock_error(err));
            }
          }
        }
        self.reject_force_conflict()?;
        Ok(acquired)
      }
    }
  }

  /// Locks one key and returns its value, or `None` when `SKIP LOCKED` skipped it.
  pub async fn get_for_update(
    &mut self,
    key: &[u8],
    strength: LockStrength,
    policy: LockWaitPolicy,
  ) -> Result<Option<Vec<u8>>> {
    let key_buf = KeyBuf::from_slice(key);
    if self.overlay.contains_key(&key_buf) {
      let key_li = [key.to_vec()];
      let acquired = self.lock_key_li(&key_li, strength, policy).await?;
      if acquired.is_empty() {
        return Ok(None);
      }
      return Ok(
        self
          .overlay
          .get(&key_buf)
          .and_then(|stack| stack.last())
          .and_then(|entry| entry.value.clone()),
      );
    }
    let _ = strength;
    self.guard()?;
    let key_vec = key.to_vec();
    let single = from_ref(&key_vec);
    self.txn.ensure_primary(key);
    let mut val_li = match policy {
      LockWaitPolicy::Wait => {
        let lock_guard = LockBudgetGuard::arm(&mut self.txn, self.budget, self.lock_wait_ms);
        let result = lock_guard
          .txn
          .lock_and_fetch_li(single, false)
          .await
          .map_err(lock_error);
        drop(lock_guard);
        match result {
          Ok(val_li) => val_li,
          Err(err) => {
            self.txn.refresh_primary();
            self.state = TxnStateTag::Failed;
            return Err(err);
          }
        }
      }
      LockWaitPolicy::NoWait => match self.txn.lock_and_fetch_li(single, true).await {
        Ok(val_li) => val_li,
        Err(err) => {
          self.txn.refresh_primary();
          self.state = TxnStateTag::Failed;
          return Err(lock_error(err));
        }
      },
      LockWaitPolicy::SkipLocked => match self.txn.lock_and_fetch_li(single, true).await {
        Ok(val_li) => val_li,
        Err(KvError::KeyLocked(_)) => {
          self.txn.refresh_primary();
          self.reject_force_conflict()?;
          return Ok(None);
        }
        Err(err) => {
          self.txn.refresh_primary();
          self.state = TxnStateTag::Failed;
          return Err(lock_error(err));
        }
      },
    };
    self.mark_locked(single);
    self.txn.refresh_primary();
    self.reject_force_conflict()?;
    if self.isolation.is_serializable() {
      self.read_key_li.insert(key_buf);
    }
    Ok(val_li.pop().flatten())
  }

  /// Opens a savepoint at a new depth.
  pub fn savepoint(&mut self, name: &str) -> Result<u16> {
    self.guard()?;
    if self.depth == u16::MAX {
      self.state = TxnStateTag::Failed;
      return Err(Error::Unsupported("savepoint depth limit"));
    }
    self.depth += 1;
    self.savepoint_li.push(Savepoint {
      name: LocalHipStr::from(name),
      depth: self.depth,
    });
    Ok(self.depth)
  }

  /// Releases a savepoint and merges its writes into the parent depth.
  pub fn release_savepoint(&mut self, name: &str) -> Result<()> {
    self.guard()?;
    let depth = match self.find_savepoint(name) {
      Ok(depth) => depth,
      Err(err) => {
        self.state = TxnStateTag::Failed;
        return Err(err);
      }
    };
    let parent = depth.saturating_sub(1);
    for stack in self.overlay.values_mut() {
      for entry in stack.iter_mut() {
        if entry.depth >= depth {
          entry.depth = parent;
        }
      }
    }
    for locked in self.first_locked_depth.values_mut() {
      if *locked >= depth {
        *locked = parent;
      }
    }
    for written_depth in self.epoch_write_li.values_mut() {
      if *written_depth >= depth {
        *written_depth = parent;
      }
    }
    for notice in &mut self.notice_li {
      if notice.depth >= depth {
        notice.depth = parent;
      }
    }
    self.usage.release_to(depth, parent);
    self
      .savepoint_li
      .retain(|savepoint| savepoint.depth < depth);
    self.depth = parent;
    Ok(())
  }

  /// Rolls back to a savepoint, releasing only locks acquired at or below it.
  ///
  /// No RPC is issued when the subtransaction acquired no new pessimistic lock,
  /// and outer locks always survive.
  pub async fn rollback_to_savepoint(&mut self, name: &str) -> Result<RollbackReport> {
    if self.flushed {
      self.state = TxnStateTag::Failed;
      return Err(Error::Unsupported(
        "ROLLBACK TO SAVEPOINT after a pipelined flush",
      ));
    }
    let depth = match self.find_savepoint(name) {
      Ok(depth) => depth,
      Err(err) => {
        self.state = TxnStateTag::Failed;
        return Err(err);
      }
    };
    let mut removed_write_n = 0;
    let order = take(&mut self.write_order);
    let mut kept_order = Vec::with_capacity(order.len());
    for key in order {
      if let Some(stack) = self.overlay.get_mut(&key) {
        let before = stack.len();
        stack.retain(|entry| entry.depth < depth);
        removed_write_n += before - stack.len();
        if stack.is_empty() {
          self.overlay.remove(&key);
        } else {
          kept_order.push(key);
        }
      }
    }
    self.write_order = kept_order;
    let before = self.notice_li.len();
    self.notice_li.retain(|notice| notice.depth < depth);
    let removed_notice_n = before - self.notice_li.len();
    self.usage.discard_from(depth);
    self
      .epoch_write_li
      .retain(|_, written_depth| *written_depth < depth);
    let release_li: Vec<Vec<u8>> = self
      .first_locked_depth
      .iter()
      .filter(|(_, locked)| **locked >= depth)
      .map(|(key, _)| key.to_vec())
      .collect();
    for key in &release_li {
      self.first_locked_depth.remove(&KeyBuf::from_slice(key));
    }
    if !release_li.is_empty()
      && let Err(err) = self.txn.pessimistic_rollback(&release_li).await
    {
      self.state = TxnStateTag::Failed;
      return Err(err.into());
    }
    self
      .savepoint_li
      .retain(|savepoint| savepoint.depth <= depth);
    self.depth = depth;
    self.state = TxnStateTag::Active;
    Ok(RollbackReport {
      released_lock_n: release_li.len(),
      removed_write_n,
      removed_notice_n,
    })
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

  /// Whether a pipelined flush is legal in the current state.
  pub fn can_pipeline(&self) -> bool {
    self.state == TxnStateTag::Active
      && self.depth == 0
      && self.txn.txn_state().mode == TxnMode::Optimistic
      && self.txn.txn_state().lock_key_li().is_empty()
  }

  /// Persists one optimistic chunk and keeps read-your-own-writes.
  pub async fn flush_chunk(&mut self) -> Result<usize> {
    self.guard()?;
    if !self.can_pipeline() {
      return Err(Error::Unsupported(
        "pipelined flush requires an optimistic transaction without locks or savepoints",
      ));
    }
    let order = take(&mut self.write_order);
    let overlay = take(&mut self.overlay);
    for key in &order {
      let Some(last) = overlay.get(key).and_then(|stack| stack.last()) else {
        continue;
      };
      let result = match &last.value {
        Some(value) => self.txn.put(key, value),
        None => self.txn.delete(key),
      };
      if let Err(err) = result {
        self.state = TxnStateTag::Failed;
        return Err(err.into());
      }
    }
    match self.txn.flush_chunk().await {
      Ok(cnt) => {
        self.flushed = self.txn.txn_state().flushed;
        Ok(cnt)
      }
      Err(err) => {
        self.state = TxnStateTag::Failed;
        Err(err.into())
      }
    }
  }

  /// Applies the pre-DDL half of an implicit-commit policy.
  ///
  /// PostgreSQL keeps the transaction open; MariaDB and Oracle commit the
  /// pending work before executing the DDL statement.
  pub async fn ddl_pre_commit(&mut self, policy: TxnDdlPolicy) -> Result<()> {
    if policy.implicit_commit() {
      let _ = self.commit().await?;
    }
    Ok(())
  }

  /// Applies the post-DDL half of an implicit-commit policy.
  ///
  /// The DDL statement has already written its catalog changes, so a second
  /// commit publishes them immediately instead of waiting for the session.
  pub async fn ddl_post_commit(&mut self, policy: TxnDdlPolicy) -> Result<()> {
    if policy.implicit_commit() {
      let _ = self.commit().await?;
    }
    Ok(())
  }

  /// Commits the transaction, validating the serializable read set first.
  pub async fn commit(&mut self) -> Result<TxnOutcome> {
    match self.state {
      TxnStateTag::Failed => return Err(Error::InFailedTransaction),
      TxnStateTag::Idle => return Err(Error::NotActive),
      TxnStateTag::Active => {}
    }
    self.guard()?;
    let start_ts = self.start_ts();
    if self.isolation.is_serializable()
      && let Err(err) = self.validate_ssi(start_ts).await
    {
      self.state = TxnStateTag::Failed;
      return Err(err);
    }
    let written_li: HashSet<KeyBuf> = if self.isolation.is_serializable() {
      self.overlay.keys().cloned().collect()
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
    let has_flushed = self.txn.txn_state().flushed;
    // Serializable transactions that read keys still need SSI read-lock
    // prewrite/commit validation against concurrent writers on TiKV.
    let ssi_read_only = self.isolation.is_serializable() && !self.read_key_li.is_empty();
    if write_n == 0 && !has_flushed && !ssi_read_only {
      let notice_li = take(&mut self.notice_li);
      let usage = self.usage.commit();
      self.clear_local();
      if let Err(err) = self.txn.rollback().await {
        self.state = TxnStateTag::Failed;
        return Err(err.into());
      }
      self.state = TxnStateTag::Idle;
      return Ok(TxnOutcome {
        commit_ts: start_ts,
        notice_li,
        usage,
      });
    }
    if self.isolation.is_serializable() {
      if let Err(err) = self.stage_ssi_write().await {
        self.state = TxnStateTag::Failed;
        return Err(err);
      }
      // A key this transaction also writes already carries a `Put`; adding a
      // `Lock` mutation for it would make the prewrite key list ambiguous.
      let read_li: Vec<KeyBuf> = self
        .read_key_li
        .iter()
        .filter(|key| !written_li.contains(*key))
        .cloned()
        .collect();
      for key in read_li {
        if let Err(err) = self.txn.lock_key(&key) {
          self.state = TxnStateTag::Failed;
          return Err(err.into());
        }
      }
    }
    match self.txn.commit().await {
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

  /// Rolls the transaction back and releases every held lock immediately.
  pub async fn rollback(&mut self) -> Result<()> {
    let result = self.txn.rollback().await;
    self.clear_local();
    self.state = TxnStateTag::Idle;
    Ok(result?)
  }

  /// Pushes one write onto the current depth.
  fn push_overlay(&mut self, key: &[u8], value: Option<Vec<u8>>) {
    let buf = KeyBuf::from_slice(key);
    let entry = OverlayEntry {
      depth: self.depth,
      value,
    };
    match self.overlay.get_mut(&buf) {
      Some(stack) => stack.push(entry),
      None => {
        self.write_order.push(buf.clone());
        self.overlay.insert(buf, vec![entry]);
      }
    }
  }

  /// Rejects statements once the transaction failed or a deadline expired.
  fn guard(&mut self) -> Result<()> {
    match self.state {
      TxnStateTag::Failed => return Err(Error::InFailedTransaction),
      TxnStateTag::Idle => return Err(Error::NotActive),
      TxnStateTag::Active => {}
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

  /// Records the shallowest depth of every newly acquired lock.
  fn mark_locked(&mut self, key_li: &[Vec<u8>]) {
    let depth = self.depth;
    for key in key_li {
      self
        .first_locked_depth
        .entry(KeyBuf::from_slice(key))
        .or_insert(depth);
    }
  }

  /// Aborts when a force-lock observed a commit newer than the snapshot.
  fn reject_force_conflict(&mut self) -> Result<()> {
    if self.isolation.rejects_write_conflict()
      && self.txn.txn_state().for_update_ts > self.txn.start_ts()
    {
      self.state = TxnStateTag::Failed;
      return Err(Error::Serialization(
        "pessimistic lock observed a newer commit",
      ));
    }
    Ok(())
  }

  /// Finds a savepoint by name, preferring the most recent one.
  fn find_savepoint(&self, name: &str) -> Result<u16> {
    self
      .savepoint_li
      .iter()
      .rev()
      .find(|savepoint| savepoint.name.as_str() == name)
      .map(|savepoint| savepoint.depth)
      .ok_or(Error::MissingSavepoint)
  }

  /// Moves the overlay into the TiKV write buffer.
  fn stage_overlay(&mut self) -> Result<usize> {
    let order = take(&mut self.write_order);
    let overlay = take(&mut self.overlay);
    let mut cnt = 0;
    for key in order {
      let Some(last) = overlay.get(&key).and_then(|stack| stack.last()) else {
        continue;
      };
      match &last.value {
        Some(value) => self.txn.put(&key, value)?,
        None => self.txn.delete(&key)?,
      }
      cnt += 1;
    }
    Ok(cnt)
  }

  /// Validates the predicate epochs and the point-read set against fresh data.
  async fn validate_ssi(&self, start_ts: u64) -> Result<()> {
    let now_ts = self.probe.tso().await?.max(start_ts.saturating_add(1));
    for (key, epoch) in &self.epoch_read_li {
      let raw = self
        .probe
        .get(&self.keyspace, key, now_ts, self.budget)
        .await?;
      if decode_epoch(raw.as_deref()) != *epoch {
        return Err(Error::Serialization("predicate epoch advanced"));
      }
    }
    for key in &self.read_key_li {
      if self.probe.conflict(&self.keyspace, key, start_ts) {
        return Err(Error::Serialization("point read set changed"));
      }
    }
    Ok(())
  }

  /// Bumps every epoch row a serializable writer touched.
  async fn stage_ssi_write(&mut self) -> Result<()> {
    let key_li: Vec<KeyBuf> = self.epoch_write_li.keys().cloned().collect();
    let now_ts = self.probe.tso().await?.saturating_add(1);
    for key in key_li {
      let raw = self
        .probe
        .get(&self.keyspace, &key, now_ts, self.budget)
        .await?;
      let next = decode_epoch(raw.as_deref()).saturating_add(1);
      self.txn.put(&key, &next.to_be_bytes())?;
    }
    Ok(())
  }

  /// Drops every local savepoint and read-set artefact.
  fn clear_local(&mut self) {
    self.overlay.clear();
    self.write_order.clear();
    self.first_locked_depth.clear();
    self.notice_li.clear();
    self.read_key_li.clear();
    self.epoch_read_li.clear();
    self.epoch_write_li.clear();
    self.savepoint_li.clear();
    self.usage.rollback();
    self.depth = 0;
  }
}

/// Restores the base transaction budget even if an awaited lock wait is cancelled.
struct LockBudgetGuard<'a> {
  txn: &'a mut KvTxnHandle,
  saved: TimeoutBudget,
  armed: bool,
}

impl<'a> LockBudgetGuard<'a> {
  fn arm(txn: &'a mut KvTxnHandle, saved: TimeoutBudget, lock_wait_ms: u64) -> Self {
    let armed = if saved.lock_deadline.is_none() && lock_wait_ms != 0 {
      let wait_deadline = Instant::now().checked_add(Duration::from_millis(lock_wait_ms));
      txn.set_budget(saved.with_lock_deadline(wait_deadline));
      true
    } else {
      false
    };
    Self { txn, saved, armed }
  }
}

impl Drop for LockBudgetGuard<'_> {
  fn drop(&mut self) {
    if self.armed {
      self.txn.set_budget(self.saved);
    }
  }
}

/// Maps a failed lock acquisition onto its SQLSTATE-bearing error.
fn lock_error(err: KvError) -> Error {
  match err {
    KvError::KeyLocked(_) => Error::LockUnavailable("row is locked by another transaction"),
    other => Error::from(other),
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
