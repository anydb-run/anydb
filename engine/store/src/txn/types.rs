//! Transaction data types: isolation levels, savepoint stacks, usage ledgers
//! and the resolved session configuration.

use std::{
  collections::BTreeMap,
  time::{Duration, Instant},
};

use anydb_base::{RawUsageDelta, TimeoutBudget, tso_physical_ms};
use anydb_catalog::SchemaFence;
use anydb_spi_kv::WriteCond;
use anydb_spi_type::KeyspaceId;
use anydb_tuple::KeyBuf;
use hipstr::LocalHipStr;

/// Concurrency control mode used by a SQL transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TxnMode {
  /// Buffer mutations locally and verify preconditions at commit time.
  #[default]
  Optimistic,
  /// Acquire pessimistic row locks as locking reads and DML execute.
  Pessimistic,
}

/// Upper bound of one storage page fetched by a snapshot scan.
///
/// Local overlay deletes can make a page return fewer visible rows than
/// requested, so the scan keeps advancing until the caller's limit is met or
/// storage is exhausted.
pub(super) const SCAN_PAGE_MAX: u32 = 1_024;

/// Maximum bounded retries of one `READ COMMITTED` read after a conflict.
pub(super) const RC_RETRY_MAX: u32 = 16;

/// Half-open `[begin, end)` key range tracked for serializable validation.
pub(super) type SsiRange = (Vec<u8>, Vec<u8>);

/// Whole-transaction deadline of [`SqlTxnCfg::new`].
///
/// A caller that never resolves a session policy still gets a bounded
/// transaction, so one hung storage round trip cannot pin a session forever.
/// The bound is generous enough for bulk work and every layer that knows its
/// own policy overrides it through [`SqlTxnCfg::with_budget`].
///
/// Replication apply paths deliberately pass `TimeoutBudget::empty()` instead:
/// an inbound transaction spans a whole source transaction, so a synthetic
/// deadline would abort a healthy apply that simply carried more rows than the
/// deadline allows.
pub const DEFAULT_TXN_TIMEOUT: Duration = Duration::from_secs(300);

/// Storage read shape a serializable statement depends on.
///
/// The shape is explicit so no layer infers it from key bytes: a primary-key
/// equality probe is protected by the row-key read set, while a range or
/// secondary-index predicate needs the table predicate epochs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadShape {
  /// Primary-key equality probe; no predicate epoch read.
  Point,
  /// Range or secondary-index predicate; tracks the table range epochs.
  Predicate,
}

/// Explicit SSI tracking target for a bounded serializable scan.
///
/// Callers supply the descriptor-backed key domain instead of letting the
/// transaction router sniff table layout from raw key bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanScope {
  /// Non-user-table or system-table key space disjoint from user tables.
  System,
  /// One physical user table.
  Table {
    /// Physical table identifier (`>= FIRST_USER_PHYS_TABLE_ID`).
    phys_table_id: i64,
  },
}

/// Monotonic physical-millisecond projection of the latest observed TSO.
///
/// A TiKV TSO packs the PD physical clock into its upper bits. Anchoring the
/// local monotonic clock at the newest observed timestamp and adding the
/// elapsed time yields a projection that tracks TSO time without ever stepping
/// backwards with the node wall clock, so a local clock rollback cannot make an
/// expired schema lease look live at commit.
#[derive(Debug, Clone, Copy)]
pub(super) struct TsoClock {
  /// Physical milliseconds of the newest observed TSO.
  anchor_ms: u64,
  /// Monotonic instant that anchor was observed at.
  anchor_at: Instant,
}

impl TsoClock {
  /// Anchors the projection at one observed timestamp.
  #[inline]
  pub(super) fn new(ts: u64, at: Instant) -> Self {
    Self {
      anchor_ms: tso_physical_ms(ts),
      anchor_at: at,
    }
  }

  /// Moves the anchor forward when `ts` is newer than the current anchor.
  #[inline]
  pub(super) fn observe(&mut self, ts: u64, at: Instant) {
    let ms = tso_physical_ms(ts);
    if ms > self.anchor_ms {
      self.anchor_ms = ms;
      self.anchor_at = at;
    }
  }

  /// Projected physical milliseconds at `at`.
  #[inline]
  pub(super) fn now_ms(&self, at: Instant) -> u64 {
    let elapsed_ms =
      u64::try_from(at.saturating_duration_since(self.anchor_at).as_millis()).unwrap_or(u64::MAX);
    self.anchor_ms.saturating_add(elapsed_ms)
  }
}

/// Current lock mode held on one logical key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HeldLockMode {
  /// TiKV 9 shared lock (`FOR SHARE` / `FOR KEY SHARE`).
  Shared,
  /// Exclusive pessimistic lock (`FOR UPDATE` / `FOR NO KEY UPDATE`).
  Exclusive,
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

/// Error text when a transaction's writes were already handed off to KV.
pub(super) const STAGED_WRITE_FORBIDDEN: &str = "transaction writes are already staged for commit";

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

/// Authoritative lifecycle of one [`super::SqlTxn`].
///
/// Once local writes are handed off to the underlying KV buffer, the lifecycle
/// leaves [`Self::Active`] so a cancelled commit can never fall back to the
/// read-only finish path or accept new writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum TxnLifecycle {
  /// No transaction is running on the session.
  #[default]
  Idle,
  /// Accepts statements, reads, writes and savepoints.
  Active,
  /// Local writes were moved into the KV buffer and commit may resume while
  /// the underlying KV transaction stays active.
  Staged {
    /// Whether serializable epoch writes and read-set locks are already staged.
    ssi_done: bool,
  },
  /// Commit was issued or failed with unknown finality; commit retry and new
  /// writes are forbidden.
  Undetermined,
  /// A statement or deterministic commit failed; only rollback or savepoint
  /// rollback is permitted.
  Failed,
}

impl TxnLifecycle {
  /// Maps the internal lifecycle onto the three-state PostgreSQL status tag.
  #[inline]
  pub(super) const fn tag(self) -> TxnStateTag {
    match self {
      Self::Idle => TxnStateTag::Idle,
      Self::Active | Self::Staged { .. } => TxnStateTag::Active,
      Self::Undetermined | Self::Failed => TxnStateTag::Failed,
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
  /// Prewrite precondition attached to this key.
  pub cond: WriteCond,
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

/// Local transaction occupancy state of one logical key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalKeyState {
  /// Neither the local overlay nor any pipelined flush wrote this key.
  Unwritten,
  /// The latest local or flushed mutation deleted this key.
  Deleted,
  /// The latest local or flushed mutation holds a live value for this key.
  Occupied,
}

/// Result of a successful commit.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TxnOutcome {
  /// Commit timestamp assigned by TiKV, or the start timestamp when no write
  /// reached the storage layer.
  pub commit_ts: u64,
  /// Notifications that become visible after the commit.
  pub notice_li: Vec<Notice>,
  /// Scalar storage and write-row delta this commit made durable.
  pub usage: RawUsageDelta,
}

/// Transaction settings resolved from the session and org policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlTxnCfg {
  /// Logical tenant keyspace id bound to this transaction.
  pub keyspace_id: KeyspaceId,
  /// Concurrency control mode (`Optimistic` or `Pessimistic`).
  pub mode: TxnMode,
  /// Whether one-phase commit optimizations are disabled.
  pub forbid_one_pc: bool,
  /// Whether async-commit optimizations are disabled.
  pub forbid_async_commit: bool,
  /// Replication source tag (`0` for local SQL writes).
  pub txn_source: u64,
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
  /// Whether `READ COMMITTED` snapshot reads validate latest commit timestamps.
  pub enable_rc_check_ts: bool,
  /// Metrics label forwarded to every KV request of this transaction.
  pub request_source: Option<LocalHipStr<'static>>,
  /// Descriptor version this transaction was planned against.
  pub schema_fence: Option<SchemaFence>,
  /// Durable object owner charged for newly created rows.
  pub owner: Option<u64>,
}

impl SqlTxnCfg {
  /// Optimistic, repeatable-read defaults for OLTP.
  ///
  /// `READ COMMITTED` timestamp validation is on by default: a snapshot read
  /// that races a newer commit retries at a fresh timestamp instead of
  /// returning a possibly stale row. The budget carries
  /// [`DEFAULT_TXN_TIMEOUT`] as the whole-transaction deadline; callers that
  /// resolve a session policy replace it through [`Self::with_budget`].
  #[inline]
  pub fn new() -> Self {
    Self {
      keyspace_id: KeyspaceId::DEFAULT,
      mode: TxnMode::Optimistic,
      forbid_one_pc: false,
      forbid_async_commit: false,
      txn_source: 0,
      isolation: IsolationLevel::RepeatableRead,
      budget: TimeoutBudget::new(None, Instant::now().checked_add(DEFAULT_TXN_TIMEOUT), None),
      idle_deadline: None,
      snapshot_ts: None,
      lock_wait_ms: 0,
      enable_rc_check_ts: true,
      request_source: None,
      schema_fence: None,
      owner: None,
    }
  }

  /// Sets the logical keyspace id bound to this transaction.
  #[inline]
  pub const fn with_keyspace_id(mut self, keyspace_id: KeyspaceId) -> Self {
    self.keyspace_id = keyspace_id;
    self
  }

  /// Sets the durable owner identifier charged for newly created objects.
  #[inline]
  pub const fn with_owner(mut self, owner: Option<u64>) -> Self {
    self.owner = owner;
    self
  }

  /// Attaches the metrics label forwarded to every KV request.
  #[inline]
  pub fn with_request_source(mut self, source: impl Into<LocalHipStr<'static>>) -> Self {
    self.request_source = Some(source.into());
    self
  }

  /// Pins the descriptor version the statements were planned against.
  #[inline]
  pub const fn with_schema_fence(mut self, fence: SchemaFence) -> Self {
    self.schema_fence = Some(fence);
    self
  }

  /// Forbids the one-phase commit fast path for write-heavy or fenced work.
  #[inline]
  pub const fn with_forbid_one_pc(mut self, forbid: bool) -> Self {
    self.forbid_one_pc = forbid;
    self
  }

  /// Forbids the async-commit fast path so multi-region writes use classic 2PC.
  #[inline]
  pub const fn with_forbid_async_commit(mut self, forbid: bool) -> Self {
    self.forbid_async_commit = forbid;
    self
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
    self.txn_source = txn_source & 0xFF;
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
    self.mode = TxnMode::Pessimistic;
    self
  }

  /// Selects the optimistic concurrency mode.
  #[inline]
  pub const fn optimistic(mut self) -> Self {
    self.mode = TxnMode::Optimistic;
    self
  }

  /// Enables `RC` check-timestamp behavior for `READ COMMITTED` reads.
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
