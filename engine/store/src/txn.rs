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

use core::{ops::Bound, slice::from_ref};
use std::{
  collections::BTreeMap,
  mem::take,
  time::{Duration, Instant},
};

use anydb_base::{LockStrength, LockWait, ScopeId, TimeoutBudget, TimeoutKind};
use anydb_kv::{
  GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvTxnHandle, MockCluster, MockTxn,
  ReadMode, ScanReq, TiKvClient, TiKvTxn, TxnCfg, TxnMode, TxnView,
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

/// One logical key/value pair returned by a snapshot scan.
type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

/// One overlay entry and its optional new value.
type OverlayPair = (Vec<u8>, Option<Vec<u8>>);

/// Borrowed overlay range bounds.
type OverlayBounds<'a> = (Bound<&'a [u8]>, Bound<&'a [u8]>);

/// One snapshot scan request issued by the transaction probe.
struct ProbeScan<'a> {
  keyspace: &'a KeyspaceCodec,
  begin: &'a [u8],
  end: &'a [u8],
  limit: u32,
  ts: u64,
  mode: ReadMode,
  budget: TimeoutBudget,
}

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
/// Writes record a delta at the current savepoint depth. Consecutive records at
/// one depth fold into a single entry, so space stays O(depth) instead of
/// growing with the number of rows. `RELEASE` retags the subtransaction
/// records to the parent depth and `ROLLBACK TO` drops them, so a rolled-back
/// statement never reaches a tenant bill. Only [`Self::commit`] drains the
/// stack into the committed delta.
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

  /// Records one change at `depth`, folding into the previous entry of the
  /// same depth.
  #[inline]
  pub fn record(&mut self, depth: u16, delta: UsageDelta) {
    if delta.is_zero() {
      return;
    }
    if let Some(last) = self.entry_li.last_mut()
      && last.depth == depth
    {
      last.delta.add(delta);
      return;
    }
    self.entry_li.push(UsageEntry { depth, delta });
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
  /// Optimistic, repeatable-read defaults for OLTP.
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

/// Backend-facing read and restart capability shared by both transaction types.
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

  /// Starts a fresh transaction on the same backend and keyspace.
  async fn begin(
    &self,
    keyspace: &KeyspaceCodec,
    cfg: TxnCfg,
    budget: TimeoutBudget,
    start_ts: u64,
  ) -> Result<KvTxnHandle> {
    Ok(match self {
      Self::Mock(cluster) => KvTxnHandle::Mock(
        MockTxn::begin_at(cluster.clone(), keyspace.clone(), cfg, budget, start_ts).await?,
      ),
      Self::TiKv(client) => {
        KvTxnHandle::TiKv(TiKvTxn::begin_at(client.clone(), cfg, budget, start_ts).await?)
      }
    })
  }

  /// Reads one logical key at a snapshot.
  async fn get(
    &self,
    keyspace: &KeyspaceCodec,
    key: &[u8],
    ts: u64,
    mode: ReadMode,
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
            mode,
            budget,
            now: Instant::now(),
            request_source: None,
          })
          .await?;
        Ok(value_li.into_iter().next().flatten())
      }
    }
  }

  /// Reads a batch of logical keys at a snapshot.
  async fn batch_get(
    &self,
    keyspace: &KeyspaceCodec,
    key_li: &[Vec<u8>],
    ts: u64,
    mode: ReadMode,
    budget: TimeoutBudget,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    match self {
      Self::Mock(cluster) => {
        if let Some(kind) = budget.expired_kind(Instant::now()) {
          return Err(Error::Timeout(kind));
        }
        Ok(
          key_li
            .iter()
            .map(|key| cluster.get_value(&keyspace.pack_key(key), ts))
            .collect(),
        )
      }
      Self::TiKv(client) => Ok(
        client
          .get(GetReq {
            key_li: key_li.to_vec(),
            ts,
            mode,
            budget,
            now: Instant::now(),
            request_source: None,
          })
          .await?,
      ),
    }
  }

  /// Scans one logical range at a snapshot.
  async fn scan(&self, arg: ProbeScan<'_>) -> Result<PairLi> {
    match self {
      Self::Mock(cluster) => {
        if let Some(kind) = arg.budget.expired_kind(Instant::now()) {
          return Err(Error::Timeout(kind));
        }
        let packed = arg.keyspace.pack_range(arg.begin, arg.end);
        cluster
          .scan_range(&packed.start, &packed.end, arg.ts, arg.limit)
          .into_iter()
          .map(|(physical, value)| Ok((arg.keyspace.strip_key(&physical)?.to_vec(), value)))
          .collect::<Result<_>>()
      }
      Self::TiKv(client) => Ok(
        client
          .scan(ScanReq {
            begin: arg.begin.to_vec(),
            end: arg.end.to_vec(),
            limit: arg.limit,
            ts: arg.ts,
            mode: arg.mode,
            busy_threshold_ms: 0,
            not_fill_cache: false,
            request_source: LocalHipStr::from("internal_sql"),
            budget: arg.budget,
            now: Instant::now(),
          })
          .await?,
      ),
    }
  }

  /// Scans one logical range in descending key order at a snapshot.
  async fn scan_reverse(&self, arg: ProbeScan<'_>) -> Result<PairLi> {
    match self {
      Self::Mock(cluster) => {
        if let Some(kind) = arg.budget.expired_kind(Instant::now()) {
          return Err(Error::Timeout(kind));
        }
        let packed = arg.keyspace.pack_range(arg.begin, arg.end);
        cluster
          .scan_range_reverse(&packed.start, &packed.end, arg.ts, arg.limit)
          .into_iter()
          .map(|(physical, value)| Ok((arg.keyspace.strip_key(&physical)?.to_vec(), value)))
          .collect::<Result<_>>()
      }
      Self::TiKv(client) => Ok(
        client
          .scan_reverse(ScanReq {
            begin: arg.begin.to_vec(),
            end: arg.end.to_vec(),
            limit: arg.limit,
            ts: arg.ts,
            mode: arg.mode,
            busy_threshold_ms: 0,
            not_fill_cache: false,
            request_source: LocalHipStr::from("internal_sql"),
            budget: arg.budget,
            now: Instant::now(),
          })
          .await?,
      ),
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
  kv_cfg: TxnCfg,
  snapshot_ts: Option<u64>,
  isolation: IsolationLevel,
  state: TxnStateTag,
  budget: TimeoutBudget,
  idle_deadline: Option<Instant>,
  lock_wait_ms: u64,
  enable_rc_check_ts: bool,
  stmt_ts: Option<u64>,
  depth: u16,
  savepoint_li: Vec<Savepoint>,
  overlay: MutationOverlay,
  overlay_log: Vec<HashSet<KeyBuf>>,
  lock_log: Vec<HashSet<KeyBuf>>,
  first_locked_depth: HashMap<KeyBuf, u16>,
  notice_li: Vec<Notice>,
  usage: TxnUsageBuf,
  read_key_li: HashSet<KeyBuf>,
  epoch_read_li: HashMap<KeyBuf, u64>,
  epoch_write_li: HashMap<KeyBuf, u16>,
  outer_lock_lost: bool,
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
      kv_cfg: cfg.kv,
      snapshot_ts: cfg.snapshot_ts,
      isolation: cfg.isolation,
      state: TxnStateTag::Active,
      budget: cfg.budget,
      idle_deadline: cfg.idle_deadline,
      lock_wait_ms: cfg.lock_wait_ms,
      enable_rc_check_ts: cfg.enable_rc_check_ts,
      stmt_ts: None,
      depth: 0,
      savepoint_li: Vec::new(),
      overlay: BTreeMap::new(),
      overlay_log: vec![HashSet::new()],
      lock_log: vec![HashSet::new()],
      first_locked_depth: HashMap::new(),
      notice_li: Vec::new(),
      usage: TxnUsageBuf::new(),
      read_key_li: HashSet::new(),
      epoch_read_li: HashMap::new(),
      epoch_write_li: HashMap::new(),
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
    self.first_locked_depth.get(key).copied()
  }

  /// Whether a pipelined chunk already reached TiKV.
  #[inline]
  pub fn is_flushed(&self) -> bool {
    self.txn.txn_state().flushed
  }

  /// Marks the transaction aborted after a statement failure.
  #[inline]
  pub fn mark_failed(&mut self) {
    if self.state == TxnStateTag::Active {
      self.state = TxnStateTag::Failed;
    }
  }

  /// Begins the snapshot of one statement.
  ///
  /// `READ COMMITTED` statements read the latest committed data: this pins one
  /// timestamp for the whole statement, which subsequent [`Self::get`],
  /// [`Self::batch_get`], [`Self::scan`] and [`Self::scan_reverse`] calls
  /// reuse. Repeatable-read and serializable transactions keep the transaction
  /// snapshot.
  pub async fn begin_stmt_snapshot(&mut self) -> Result<()> {
    if !self.isolation.is_read_committed() {
      return Ok(());
    }
    self.guard()?;
    self.stmt_ts = Some(self.probe.tso().await?.max(self.start_ts()));
    Ok(())
  }

  /// Ends the snapshot pinned by [`Self::begin_stmt_snapshot`].
  #[inline]
  pub fn end_stmt_snapshot(&mut self) {
    self.stmt_ts = None;
  }

  /// Snapshot timestamp the next read uses.
  async fn read_ts(&self) -> Result<u64> {
    if !self.isolation.is_read_committed() {
      return Ok(self.start_ts());
    }
    match self.stmt_ts {
      Some(ts) => Ok(ts),
      None => Ok(self.probe.tso().await?.max(self.start_ts())),
    }
  }

  /// Read routing mode of a statement-level snapshot.
  #[inline]
  const fn stmt_read_mode(&self) -> ReadMode {
    if self.enable_rc_check_ts {
      ReadMode::RcCheckTs
    } else {
      ReadMode::Leader
    }
  }

  /// Reads one key through the overlay and the transaction snapshot.
  pub async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    self.guard()?;
    if let Some(stack) = self.overlay.get(key)
      && let Some(last) = stack.last()
    {
      return Ok(last.value.clone());
    }
    let flushed_key =
      self.txn.txn_state().flushed && self.txn.txn_state().flushed_key_li.contains(key);
    let value = if self.isolation.is_read_committed() && !flushed_key {
      self.rc_get(key).await?
    } else {
      let result = self.txn.get(key).await.map_err(Error::from);
      self.settle(result)?
    };
    if self.isolation.is_serializable() {
      self.read_key_li.insert(KeyBuf::from_slice(key));
    }
    Ok(value)
  }

  /// Reads one key at a `READ COMMITTED` snapshot, refreshing the timestamp
  /// once when `RcCheckTs` reports a newer commit.
  async fn rc_get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    let mode = self.stmt_read_mode();
    let mut ts = self.read_ts().await?;
    let mut retried = false;
    loop {
      match self
        .probe
        .get(&self.keyspace, key, ts, mode, self.budget)
        .await
      {
        Err(Error::Kv(KvError::Conflict)) if self.enable_rc_check_ts && !retried => {
          retried = true;
          ts = self.probe.tso().await?.max(self.start_ts());
        }
        other => return other,
      }
    }
  }

  /// Reads a batch of keys through the overlay and the transaction snapshot.
  ///
  /// Keys already covered by the local overlay never reach storage, and the
  /// remaining keys are fetched in one snapshot round so multi-region
  /// `BatchPointGet` and `IndexLookUp` handle probes stay concurrent.
  pub async fn batch_get(&mut self, key_li: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
    self.guard()?;
    let mut out: Vec<Option<Vec<u8>>> = Vec::with_capacity(key_li.len());
    let mut missing_li = Vec::with_capacity(key_li.len());
    let mut missing_pos_li = Vec::with_capacity(key_li.len());
    for (position, key) in key_li.iter().enumerate() {
      match self.overlay.get(key.as_slice()) {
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
    let value_li = if self.isolation.is_read_committed() && !self.txn.txn_state().flushed {
      self.rc_batch_get(&missing_li).await?
    } else {
      let result = self.txn.batch_get(&missing_li).await.map_err(Error::from);
      self.settle(result)?
    };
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

  /// Reads a batch at a `READ COMMITTED` snapshot with one `RcCheckTs` retry.
  async fn rc_batch_get(&self, key_li: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
    let mode = self.stmt_read_mode();
    let mut ts = self.read_ts().await?;
    let mut retried = false;
    loop {
      match self
        .probe
        .batch_get(&self.keyspace, key_li, ts, mode, self.budget)
        .await
      {
        Err(Error::Kv(KvError::Conflict)) if self.enable_rc_check_ts && !retried => {
          retried = true;
          ts = self.probe.tso().await?.max(self.start_ts());
        }
        other => return other,
      }
    }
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
    let cap = scan_cap(limit);
    let page = scan_page(cap);
    let overlay_li = self.overlay_li(begin, end);
    let base_ts = if self.isolation.is_read_committed() {
      Some(self.read_ts().await?)
    } else {
      None
    };
    let mut out = Vec::new();
    let mut oi = 0_usize;
    let mut cursor = begin.to_vec();
    loop {
      let base = self.base_scan(&cursor, end, page, base_ts).await?;
      let exhausted = base.len() < page as usize;
      let last = base.last().map(|(key, _)| key.clone());
      let mut full = false;
      for (key, value) in base {
        while oi < overlay_li.len() && overlay_li[oi].0.as_slice() < key.as_slice() {
          if !push_pair(
            &mut out,
            cap,
            &overlay_li[oi].0,
            overlay_li[oi].1.as_deref(),
          ) {
            full = true;
            break;
          }
          oi += 1;
        }
        if full {
          break;
        }
        if oi < overlay_li.len() && overlay_li[oi].0 == key {
          if !push_pair(&mut out, cap, &key, overlay_li[oi].1.as_deref()) {
            full = true;
          }
          oi += 1;
        } else if !push_pair(&mut out, cap, &key, Some(&value)) {
          full = true;
        }
        if full {
          break;
        }
      }
      if full || exhausted {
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
    while oi < overlay_li.len() && out.len() < cap {
      push_pair(
        &mut out,
        cap,
        &overlay_li[oi].0,
        overlay_li[oi].1.as_deref(),
      );
      oi += 1;
    }
    out.truncate(cap);
    Ok(out)
  }

  /// Scans a logical range in descending key order, merging the local overlay
  /// over the snapshot.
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
    let cap = scan_cap(limit);
    let page = scan_page(cap);
    let mut overlay_li = self.overlay_li(begin, end);
    overlay_li.reverse();
    let base_ts = if self.isolation.is_read_committed() {
      Some(self.read_ts().await?)
    } else {
      None
    };
    let mut out = Vec::new();
    let mut oi = 0_usize;
    let mut cursor = end.to_vec();
    loop {
      let base = self
        .base_scan_reverse(begin, &cursor, page, base_ts)
        .await?;
      let exhausted = base.len() < page as usize;
      let last = base.last().map(|(key, _)| key.clone());
      let prev_cursor = cursor.clone();
      let mut full = false;
      for (key, value) in base {
        while oi < overlay_li.len() && overlay_li[oi].0.as_slice() > key.as_slice() {
          if !push_pair(
            &mut out,
            cap,
            &overlay_li[oi].0,
            overlay_li[oi].1.as_deref(),
          ) {
            full = true;
            break;
          }
          oi += 1;
        }
        if full {
          break;
        }
        if oi < overlay_li.len() && overlay_li[oi].0 == key {
          if !push_pair(&mut out, cap, &key, overlay_li[oi].1.as_deref()) {
            full = true;
          }
          oi += 1;
        } else if !push_pair(&mut out, cap, &key, Some(&value)) {
          full = true;
        }
        if full {
          break;
        }
      }
      if full || exhausted {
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
    while oi < overlay_li.len() && out.len() < cap {
      push_pair(
        &mut out,
        cap,
        &overlay_li[oi].0,
        overlay_li[oi].1.as_deref(),
      );
      oi += 1;
    }
    out.truncate(cap);
    Ok(out)
  }

  /// Snapshot pairs of one forward page.
  async fn base_scan(
    &mut self,
    begin: &[u8],
    end: &[u8],
    page: u32,
    base_ts: Option<u64>,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    if let Some(base_ts) = base_ts {
      let mode = self.stmt_read_mode();
      let mut ts = base_ts;
      let mut retried = false;
      loop {
        match self
          .probe
          .scan(ProbeScan {
            keyspace: &self.keyspace,
            begin,
            end,
            limit: page,
            ts,
            mode,
            budget: self.budget,
          })
          .await
        {
          Err(Error::Kv(KvError::Conflict)) if self.enable_rc_check_ts && !retried => {
            retried = true;
            ts = self.probe.tso().await?.max(self.start_ts());
          }
          other => return other,
        }
      }
    } else {
      let result = self.txn.scan(begin, end, page).await.map_err(Error::from);
      self.settle(result)
    }
  }

  /// Snapshot pairs of one descending page.
  async fn base_scan_reverse(
    &mut self,
    begin: &[u8],
    end: &[u8],
    page: u32,
    base_ts: Option<u64>,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    if let Some(base_ts) = base_ts {
      let mode = self.stmt_read_mode();
      let mut ts = base_ts;
      let mut retried = false;
      loop {
        match self
          .probe
          .scan_reverse(ProbeScan {
            keyspace: &self.keyspace,
            begin,
            end,
            limit: page,
            ts,
            mode,
            budget: self.budget,
          })
          .await
        {
          Err(Error::Kv(KvError::Conflict)) if self.enable_rc_check_ts && !retried => {
            retried = true;
            ts = self.probe.tso().await?.max(self.start_ts());
          }
          other => return other,
        }
      }
    } else {
      let result = self
        .txn
        .scan_reverse(begin, end, page)
        .await
        .map_err(Error::from);
      self.settle(result)
    }
  }

  /// Overlay entries inside `[begin, end)` in ascending key order.
  fn overlay_li(&self, begin: &[u8], end: &[u8]) -> Vec<OverlayPair> {
    if self.overlay.is_empty() {
      return Vec::new();
    }
    let bounds: OverlayBounds<'_> = if end.is_empty() {
      (Bound::Included(begin), Bound::Unbounded)
    } else {
      (Bound::Included(begin), Bound::Excluded(end))
    };
    self
      .overlay
      .range::<[u8], _>(bounds)
      .filter_map(|(key, stack)| stack.last().map(|last| (key.to_vec(), last.value.clone())))
      .collect()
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
    let epoch = decode_epoch(raw.as_deref())?;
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
    policy: LockWait,
  ) -> Result<Vec<Vec<u8>>> {
    let _ = strength;
    self.guard()?;
    let Some(first) = key_li.first() else {
      return Ok(Vec::new());
    };
    self.txn.ensure_primary(first);
    let before = self.txn.txn_state().for_update_ts;
    match policy {
      LockWait::Block => {
        let lock_guard = LockBudgetGuard::arm(&mut self.txn, self.budget, self.lock_wait_ms);
        let result = lock_guard.txn.lock(key_li, false).await.map_err(lock_error);
        drop(lock_guard);
        if let Err(err) = result {
          self.txn.refresh_primary();
          self.note_lock_failure();
          self.state = TxnStateTag::Failed;
          return Err(err);
        }
        self.mark_locked(key_li);
        self.reject_force_conflict(before)?;
        Ok(key_li.to_vec())
      }
      LockWait::NoWait => {
        let result = self.txn.lock(key_li, true).await.map_err(lock_error);
        if let Err(err) = result {
          self.txn.refresh_primary();
          self.note_lock_failure();
          self.state = TxnStateTag::Failed;
          return Err(err);
        }
        self.mark_locked(key_li);
        self.reject_force_conflict(before)?;
        Ok(key_li.to_vec())
      }
      LockWait::SkipLocked => {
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
              self.note_lock_failure();
              self.state = TxnStateTag::Failed;
              return Err(lock_error(err));
            }
          }
        }
        self.reject_force_conflict(before)?;
        Ok(acquired)
      }
    }
  }

  /// Locks one key and returns its value, or `None` when `SKIP LOCKED` skipped it.
  pub async fn get_for_update(
    &mut self,
    key: &[u8],
    strength: LockStrength,
    policy: LockWait,
  ) -> Result<Option<Vec<u8>>> {
    let key_buf = KeyBuf::from_slice(key);
    if self.overlay.contains_key(key) {
      let key_li = [key.to_vec()];
      let acquired = self.lock_key_li(&key_li, strength, policy).await?;
      if acquired.is_empty() {
        return Ok(None);
      }
      return Ok(
        self
          .overlay
          .get(key)
          .and_then(|stack| stack.last())
          .and_then(|entry| entry.value.clone()),
      );
    }
    let _ = strength;
    self.guard()?;
    let key_vec = key.to_vec();
    let single = from_ref(&key_vec);
    self.txn.ensure_primary(key);
    let before = self.txn.txn_state().for_update_ts;
    let mut val_li = match policy {
      LockWait::Block => {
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
            self.note_lock_failure();
            self.state = TxnStateTag::Failed;
            return Err(err);
          }
        }
      }
      LockWait::NoWait => match self.txn.lock_and_fetch_li(single, true).await {
        Ok(val_li) => val_li,
        Err(err) => {
          self.txn.refresh_primary();
          self.note_lock_failure();
          self.state = TxnStateTag::Failed;
          return Err(lock_error(err));
        }
      },
      LockWait::SkipLocked => match self.txn.lock_and_fetch_li(single, true).await {
        Ok(val_li) => val_li,
        Err(KvError::KeyLocked(_)) => {
          self.txn.refresh_primary();
          self.reject_force_conflict(before)?;
          return Ok(None);
        }
        Err(err) => {
          self.txn.refresh_primary();
          self.note_lock_failure();
          self.state = TxnStateTag::Failed;
          return Err(lock_error(err));
        }
      },
    };
    self.mark_locked(single);
    self.txn.refresh_primary();
    self.reject_force_conflict(before)?;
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
    self.ensure_depth_log(self.depth);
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
    let top = self.depth;
    for current in depth..=top {
      let overlay_keys: Vec<KeyBuf> = self
        .overlay_log
        .get(current as usize)
        .map(|log| log.iter().cloned().collect())
        .unwrap_or_default();
      for key in overlay_keys {
        if let Some(stack) = self.overlay.get_mut(&key) {
          for entry in stack.iter_mut() {
            if entry.depth >= depth {
              entry.depth = parent;
            }
          }
        }
        if let Some(parent_log) = self.overlay_log.get_mut(parent as usize) {
          parent_log.insert(key);
        }
      }
      if let Some(log) = self.overlay_log.get_mut(current as usize) {
        log.clear();
      }
      let lock_keys: Vec<KeyBuf> = self
        .lock_log
        .get(current as usize)
        .map(|log| log.iter().cloned().collect())
        .unwrap_or_default();
      for key in lock_keys {
        if let Some(locked) = self.first_locked_depth.get_mut(&key)
          && *locked >= depth
        {
          *locked = parent;
        }
        if let Some(parent_log) = self.lock_log.get_mut(parent as usize) {
          parent_log.insert(key);
        }
      }
      if let Some(log) = self.lock_log.get_mut(current as usize) {
        log.clear();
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
  /// and outer locks always survive. A failed blocking lock can make TiKV drop
  /// every lock of the transaction; in that case the savepoint refuses to
  /// restore `Active` so the caller cannot keep writing without its outer
  /// locks.
  pub async fn rollback_to_savepoint(&mut self, name: &str) -> Result<RollbackReport> {
    if self.state == TxnStateTag::Idle {
      return Err(Error::NotActive);
    }
    if self.txn.txn_state().flushed {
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
    if depth < self.depth && self.outer_lock_lost {
      self.state = TxnStateTag::Failed;
      return Err(Error::Serialization(
        "outer pessimistic lock was released by a failed subtransaction",
      ));
    }
    let top = self.depth;
    let mut release_li: Vec<Vec<u8>> = Vec::new();
    for current in depth..=top {
      if let Some(log) = self.lock_log.get(current as usize) {
        for key in log {
          if self
            .first_locked_depth
            .get(key)
            .is_some_and(|locked| *locked >= depth)
            && !release_li
              .iter()
              .any(|existing| existing.as_slice() == key.as_slice())
          {
            release_li.push(key.to_vec());
          }
        }
      }
    }
    // Release the TiKV locks before touching local state; a failed RPC leaves
    // the undo log intact so the caller can retry the release.
    if !release_li.is_empty()
      && let Err(err) = self.txn.pessimistic_rollback(&release_li).await
    {
      self.state = TxnStateTag::Failed;
      return Err(err.into());
    }
    let mut removed_write_n = 0;
    for current in depth..=top {
      let overlay_keys: Vec<KeyBuf> = self
        .overlay_log
        .get(current as usize)
        .map(|log| log.iter().cloned().collect())
        .unwrap_or_default();
      for key in overlay_keys {
        if let Some(stack) = self.overlay.get_mut(&key) {
          let before = stack.len();
          stack.retain(|entry| entry.depth < depth);
          removed_write_n += before - stack.len();
          if stack.is_empty() {
            self.overlay.remove(&key);
          }
        }
      }
      if let Some(log) = self.overlay_log.get_mut(current as usize) {
        log.clear();
      }
      let lock_keys: Vec<KeyBuf> = self
        .lock_log
        .get(current as usize)
        .map(|log| log.iter().cloned().collect())
        .unwrap_or_default();
      for key in lock_keys {
        if self
          .first_locked_depth
          .get(&key)
          .is_some_and(|locked| *locked >= depth)
        {
          self.first_locked_depth.remove(&key);
        }
      }
      if let Some(log) = self.lock_log.get_mut(current as usize) {
        log.clear();
      }
    }
    let before = self.notice_li.len();
    self.notice_li.retain(|notice| notice.depth < depth);
    let removed_notice_n = before - self.notice_li.len();
    self.usage.discard_from(depth);
    self
      .epoch_write_li
      .retain(|_, written_depth| *written_depth < depth);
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
    let overlay = take(&mut self.overlay);
    self.clear_log();
    for (key, stack) in &overlay {
      let Some(last) = stack.last() else {
        continue;
      };
      let result = match &last.value {
        Some(value) => self.txn.put(key.as_slice(), value),
        None => self.txn.delete(key.as_slice()),
      };
      if let Err(err) = result {
        self.state = TxnStateTag::Failed;
        return Err(err.into());
      }
    }
    match self.txn.flush_chunk().await {
      Ok(cnt) => Ok(cnt),
      Err(err) => {
        self.state = TxnStateTag::Failed;
        Err(err.into())
      }
    }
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
    match self.state {
      TxnStateTag::Failed => return Err(Error::InFailedTransaction),
      TxnStateTag::Idle => return Err(Error::NotActive),
      TxnStateTag::Active => {}
    }
    self.guard()?;
    let start_ts = self.start_ts();
    let has_read_set = !self.read_key_li.is_empty() || !self.epoch_read_li.is_empty();
    if self.isolation.is_serializable()
      && has_read_set
      && let Err(err) = self.validate_ssi(start_ts).await
    {
      self.state = TxnStateTag::Failed;
      return Err(err);
    }
    let written_li: HashSet<KeyBuf> = if self.isolation.is_serializable() {
      self
        .overlay
        .keys()
        .cloned()
        .chain(
          self
            .txn
            .txn_state()
            .flushed_key_li
            .iter()
            .map(|key| KeyBuf::from_slice(key)),
        )
        .collect()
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
    let ssi_read_only = self.isolation.is_serializable()
      && write_n == 0
      && !has_flushed
      && (!self.read_key_li.is_empty() || !self.epoch_read_li.is_empty());
    if write_n == 0 && !has_flushed && !ssi_read_only {
      return self.finish_read_only(start_ts).await;
    }
    // A read-only serializable transaction has no writes to protect; the
    // validated read set is enough.
    if ssi_read_only {
      return self.finish_read_only(start_ts).await;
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

  /// Finishes a transaction that wrote nothing.
  async fn finish_read_only(&mut self, start_ts: u64) -> Result<TxnOutcome> {
    if let Err(err) = self.txn.rollback().await {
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
    let result = self.txn.rollback().await;
    self.clear_local();
    self.state = TxnStateTag::Idle;
    Ok(result?)
  }

  /// Pushes one write onto the current depth.
  fn push_overlay(&mut self, key: &[u8], value: Option<Vec<u8>>) {
    let buf = KeyBuf::from_slice(key);
    self.log_overlay(&buf);
    let depth = self.depth;
    match self.overlay.get_mut(&buf) {
      Some(stack) => {
        if let Some(last) = stack.last_mut()
          && last.depth == depth
        {
          last.value = value;
        } else {
          stack.push(OverlayEntry { depth, value });
        }
      }
      None => {
        self
          .overlay
          .insert(buf, vec![OverlayEntry { depth, value }]);
      }
    }
  }

  /// Records `key` in the undo log of the current depth.
  fn log_overlay(&mut self, key: &KeyBuf) {
    self.ensure_depth_log(self.depth);
    if let Some(log) = self.overlay_log.get_mut(self.depth as usize) {
      log.insert(key.clone());
    }
  }

  /// Grows the per-depth undo logs so `depth` exists.
  fn ensure_depth_log(&mut self, depth: u16) {
    let need = usize::from(depth).saturating_add(1);
    while self.overlay_log.len() < need {
      self.overlay_log.push(HashSet::new());
    }
    while self.lock_log.len() < need {
      self.lock_log.push(HashSet::new());
    }
  }

  /// Drops every undo-log entry.
  fn clear_log(&mut self) {
    self.overlay_log.clear();
    self.overlay_log.push(HashSet::new());
    self.lock_log.clear();
    self.lock_log.push(HashSet::new());
  }

  /// Restarts a fresh transaction after an implicit commit.
  async fn restart(&mut self) -> Result<()> {
    let start_ts = self.snapshot_ts.unwrap_or(0);
    let handle = self
      .probe
      .begin(&self.keyspace, self.kv_cfg, self.budget, start_ts)
      .await?;
    self.txn = handle;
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

  /// Records the shallowest depth of every newly acquired lock.
  fn mark_locked(&mut self, key_li: &[Vec<u8>]) {
    let depth = self.depth;
    self.ensure_depth_log(depth);
    for key in key_li {
      self
        .first_locked_depth
        .entry(KeyBuf::from_slice(key))
        .or_insert(depth);
      if let Some(log) = self.lock_log.get_mut(depth as usize) {
        log.insert(KeyBuf::from_slice(key));
      }
    }
  }

  /// Marks outer locks lost when a failed lock released the whole transaction.
  fn note_lock_failure(&mut self) {
    if self.depth == 0 {
      return;
    }
    for (key, locked) in &self.first_locked_depth {
      if *locked < self.depth && !self.txn.txn_state().has_lock(key.as_slice()) {
        self.outer_lock_lost = true;
        return;
      }
    }
  }

  /// Aborts when a force-lock observed a commit newer than the attempt start.
  fn reject_force_conflict(&mut self, before: u64) -> Result<()> {
    if self.isolation.rejects_write_conflict() && self.txn.txn_state().for_update_ts > before {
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
    let overlay = take(&mut self.overlay);
    self.clear_log();
    let mut cnt = 0;
    for (key, stack) in &overlay {
      let Some(last) = stack.last() else {
        continue;
      };
      match &last.value {
        Some(value) => self.txn.put(key.as_slice(), value)?,
        None => self.txn.delete(key.as_slice())?,
      }
      cnt += 1;
    }
    Ok(cnt)
  }

  /// Buffers `Op::Lock` for every read-set key the transaction did not write.
  fn lock_read_set(&mut self, written_li: &HashSet<KeyBuf>) -> Result<()> {
    let mut read_li: Vec<KeyBuf> = self
      .read_key_li
      .iter()
      .chain(self.epoch_read_li.keys())
      .filter(|key| !written_li.contains(*key) && !self.epoch_write_li.contains_key(*key))
      .cloned()
      .collect();
    read_li.sort();
    read_li.dedup();
    for key in read_li {
      self.txn.lock_key(key.as_slice())?;
    }
    Ok(())
  }

  /// Validates the predicate epochs and the point-read set against fresh data.
  async fn validate_ssi(&self, start_ts: u64) -> Result<()> {
    let now_ts = self.probe.tso().await?.max(start_ts);
    for (key, epoch) in &self.epoch_read_li {
      let raw = self
        .probe
        .get(
          &self.keyspace,
          key.as_slice(),
          now_ts,
          ReadMode::Leader,
          self.budget,
        )
        .await?;
      if decode_epoch(raw.as_deref())? != *epoch {
        return Err(Error::Serialization("predicate epoch advanced"));
      }
    }
    for key in &self.read_key_li {
      if self
        .probe
        .conflict(&self.keyspace, key.as_slice(), start_ts)
      {
        return Err(Error::Serialization("point read set changed"));
      }
    }
    Ok(())
  }

  /// Bumps every epoch row a serializable writer touched.
  ///
  /// The PD timestamp is used as returned; the epoch write is an ordinary
  /// transactional put, so the commit's own `start_ts` provides isolation.
  async fn stage_ssi_write(&mut self) -> Result<()> {
    if self.epoch_write_li.is_empty() {
      return Ok(());
    }
    let key_li: Vec<KeyBuf> = self.epoch_write_li.keys().cloned().collect();
    let now_ts = self.probe.tso().await?;
    for key in key_li {
      let raw = self
        .probe
        .get(
          &self.keyspace,
          key.as_slice(),
          now_ts,
          ReadMode::Leader,
          self.budget,
        )
        .await?;
      let next = decode_epoch(raw.as_deref())?.saturating_add(1);
      self.txn.put(key.as_slice(), &next.to_be_bytes())?;
    }
    Ok(())
  }

  /// Drops every local savepoint and read-set artefact.
  fn clear_local(&mut self) {
    self.overlay.clear();
    self.first_locked_depth.clear();
    self.notice_li.clear();
    self.read_key_li.clear();
    self.epoch_read_li.clear();
    self.epoch_write_li.clear();
    self.savepoint_li.clear();
    self.usage.rollback();
    self.clear_log();
    self.depth = 0;
    self.outer_lock_lost = false;
    self.stmt_ts = None;
  }
}

/// Inclusive/exclusive scan capacity.
#[inline]
fn scan_cap(limit: u32) -> usize {
  if limit == 0 {
    u32::MAX as usize
  } else {
    limit as usize
  }
}

/// Forward/reverse page size.
#[inline]
fn scan_page(cap: usize) -> u32 {
  cap.min(SCAN_PAGE_MAX as usize).max(1) as u32
}

/// Appends one visible pair while the result still has room.
fn push_pair(out: &mut PairLi, cap: usize, key: &[u8], value: Option<&[u8]>) -> bool {
  if out.len() >= cap {
    return false;
  }
  if let Some(value) = value {
    out.push((key.to_vec(), value.to_vec()));
  }
  true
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
