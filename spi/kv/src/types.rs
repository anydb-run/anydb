//! Value types shared across KV, transaction, CDC, and usage traits.

use anydb_spi_type::{Epoch, NodeId, ShardId, TenantId};
use hlc_clock::HlcTs;

/// Bounded half-open key range `[start, end)` for forward or reverse scans.
///
/// An empty `end` slice denotes an unbounded upper limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRange {
  /// Inclusive lower bound (or start of scan window).
  pub start: Vec<u8>,
  /// Exclusive upper bound; empty means unbounded.
  pub end: Vec<u8>,
  /// When `true`, returns pairs in descending key order.
  pub reverse: bool,
  /// Maximum number of pairs to return.
  pub limit: usize,
}

impl KeyRange {
  /// Creates a forward bounded scan range.
  pub fn forward(start: impl Into<Vec<u8>>, end: impl Into<Vec<u8>>, limit: usize) -> Self {
    Self {
      start: start.into(),
      end: end.into(),
      reverse: false,
      limit,
    }
  }

  /// Creates a reverse bounded scan range.
  pub fn reverse(start: impl Into<Vec<u8>>, end: impl Into<Vec<u8>>, limit: usize) -> Self {
    Self {
      start: start.into(),
      end: end.into(),
      reverse: true,
      limit,
    }
  }
}

/// Owned key/value pair returned by scans.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvPair {
  /// Raw encoded key bytes.
  pub key: Vec<u8>,
  /// Raw value bytes.
  pub val: Vec<u8>,
}

/// Failure returned by [`KvBatch::try_push_pair`] without mutating the batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KvBatchPushErr {
  /// The batch already holds other entries and appending this entry would exceed `max_byte`.
  BatchFull,
  /// A single entry alone exceeds `max_byte` (or `u32::MAX` span bounds) and can never fit.
  RowTooLarge,
}

/// Reason a bounded `scan_into` stopped before exhausting the key range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanStop {
  /// Reached caller-requested `range.limit` entries.
  Limit,
  /// Next entry would exceed `KvBatch` byte capacity (`BatchFull`).
  BatchFull,
}

/// Structured completion status returned by `scan_into`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanStatus {
  /// All matching entries in the requested range were written into the batch.
  Exhausted,
  /// Additional entries remain beyond the last key written into the batch.
  More(ScanStop),
}

impl ScanStatus {
  /// Returns `true` when more entries may remain after the last key in the batch.
  #[inline]
  pub const fn has_more(self) -> bool {
    matches!(self, Self::More(_))
  }
}

/// Byte span of one key/value entry inside [`KvBatch::arena`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct KvSpan {
  key_off: u32,
  key_len: u32,
  val_off: u32,
  val_len: u32,
}

/// Reusable contiguous byte arena storing scanned key/value pairs without per-row allocations.
#[derive(Debug, Clone)]
pub struct KvBatch {
  arena: Vec<u8>,
  span_li: Vec<KvSpan>,
  max_byte: usize,
}

impl Default for KvBatch {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl KvBatch {
  /// Creates an empty batch buffer with the default `u32::MAX` byte limit.
  #[inline]
  pub const fn new() -> Self {
    Self {
      arena: Vec::new(),
      span_li: Vec::new(),
      max_byte: u32::MAX as usize,
    }
  }

  /// Creates an empty batch buffer with an explicit `max_byte` cap.
  #[inline]
  pub const fn with_max_byte(max_byte: usize) -> Self {
    Self {
      arena: Vec::new(),
      span_li: Vec::new(),
      max_byte,
    }
  }

  /// Creates an empty batch buffer with pre-reserved byte and entry capacities.
  pub fn with_capacity(byte_cap: usize, entry_cap: usize) -> Self {
    Self {
      arena: Vec::with_capacity(byte_cap),
      span_li: Vec::with_capacity(entry_cap),
      max_byte: u32::MAX as usize,
    }
  }

  /// Creates an empty batch buffer with pre-reserved capacities and an explicit `max_byte` cap.
  pub fn with_capacity_and_max_byte(byte_cap: usize, entry_cap: usize, max_byte: usize) -> Self {
    Self {
      arena: Vec::with_capacity(byte_cap.min(max_byte)),
      span_li: Vec::with_capacity(entry_cap),
      max_byte,
    }
  }

  /// Configured maximum total byte capacity of the batch arena.
  #[inline]
  pub const fn max_byte(&self) -> usize {
    self.max_byte
  }

  /// Updates the maximum total byte capacity of the batch arena.
  #[inline]
  pub fn set_max_byte(&mut self, max_byte: usize) {
    self.max_byte = max_byte;
  }

  /// Current used byte length inside the backing arena.
  #[inline]
  pub fn byte_len(&self) -> usize {
    self.arena.len()
  }

  /// Clears stored entries while keeping allocated capacities for reuse.
  #[inline]
  pub fn clear(&mut self) {
    self.arena.clear();
    self.span_li.clear();
  }

  /// Number of key/value pairs stored in this batch.
  #[inline]
  pub fn len(&self) -> usize {
    self.span_li.len()
  }

  /// Whether this batch holds zero pairs.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.span_li.is_empty()
  }

  /// Current backing byte capacity (useful for allocation-reuse checks).
  #[inline]
  pub fn arena_capacity(&self) -> usize {
    self.arena.capacity()
  }

  /// Current entry-span capacity (useful for allocation-reuse checks).
  #[inline]
  pub fn entry_capacity(&self) -> usize {
    self.span_li.capacity()
  }

  /// Appends one key/value pair into the contiguous arena if bounds permit.
  ///
  /// On error (`BatchFull` or `RowTooLarge`), `arena` and `span_li` remain untouched.
  pub fn try_push_pair(&mut self, key: &[u8], val: &[u8]) -> Result<(), KvBatchPushErr> {
    let cap = self.max_byte.min(u32::MAX as usize);
    let Some(row_bytes) = key.len().checked_add(val.len()) else {
      return Err(KvBatchPushErr::RowTooLarge);
    };
    let Ok(key_len) = u32::try_from(key.len()) else {
      return Err(KvBatchPushErr::RowTooLarge);
    };
    let Ok(val_len) = u32::try_from(val.len()) else {
      return Err(KvBatchPushErr::RowTooLarge);
    };
    if row_bytes > cap {
      return Err(KvBatchPushErr::RowTooLarge);
    }
    let cur_len = self.arena.len();
    let Some(next_len) = cur_len.checked_add(row_bytes) else {
      return Err(if self.span_li.is_empty() {
        KvBatchPushErr::RowTooLarge
      } else {
        KvBatchPushErr::BatchFull
      });
    };
    if next_len > cap {
      return Err(if self.span_li.is_empty() {
        KvBatchPushErr::RowTooLarge
      } else {
        KvBatchPushErr::BatchFull
      });
    }
    let Ok(key_off) = u32::try_from(cur_len) else {
      return Err(KvBatchPushErr::BatchFull);
    };
    let Ok(val_off) = u32::try_from(cur_len + key.len()) else {
      return Err(KvBatchPushErr::BatchFull);
    };
    self.arena.extend_from_slice(key);
    self.arena.extend_from_slice(val);
    self.span_li.push(KvSpan {
      key_off,
      key_len,
      val_off,
      val_len,
    });
    Ok(())
  }

  /// Iterates over borrowed `(&key, &val)` slices in insertion order.
  pub fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
    let arena = self.arena.as_slice();
    self.span_li.iter().map(move |span| {
      let ks = span.key_off as usize;
      let ke = ks + span.key_len as usize;
      let vs = span.val_off as usize;
      let ve = vs + span.val_len as usize;
      (&arena[ks..ke], &arena[vs..ve])
    })
  }
}

/// Compact key-level MVCC commit version token used by [`WriteCond::IfVersion`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct KeyVersion(pub u64);

impl KeyVersion {
  const LOGICAL_BITS: u32 = 18;
  const LOGICAL_MASK: u64 = (1_u64 << Self::LOGICAL_BITS) - 1;
  const MAX_PHYSICAL_MS: u64 = u64::MAX >> Self::LOGICAL_BITS;

  /// Wraps a raw encoded version token.
  #[inline]
  pub const fn new(raw: u64) -> Self {
    Self(raw)
  }

  /// Returns the raw encoded version token.
  #[inline]
  pub const fn get(self) -> u64 {
    self.0
  }

  /// Encodes an [`HlcTs`] commit timestamp into a compact [`KeyVersion`].
  #[inline]
  pub const fn from_hlc(ts: HlcTs) -> Option<Self> {
    if ts.physical_ms > Self::MAX_PHYSICAL_MS || (ts.logical as u64) > Self::LOGICAL_MASK {
      return None;
    }
    Some(Self((ts.physical_ms << Self::LOGICAL_BITS) | (ts.logical as u64)))
  }
}

/// Value paired with its exact committed [`KeyVersion`] for optimistic CAS updates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionedVal {
  /// Committed value bytes.
  pub val: Vec<u8>,
  /// Exact key version token at commit time.
  pub version: KeyVersion,
}

/// Exact shard ownership fence verified before mutations become visible.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ShardFence {
  /// Target shard identifier.
  pub shard: ShardId,
  /// Authorized owner node identifier.
  pub owner: NodeId,
  /// Exact authoritative shard epoch.
  pub epoch: Epoch,
}

impl ShardFence {
  /// Constructs a shard authorization fence.
  #[inline]
  pub const fn new(shard: ShardId, owner: NodeId, epoch: Epoch) -> Self {
    Self { shard, owner, epoch }
  }
}

/// Single key mutation payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOp {
  /// Inserts or overwrites a key with value bytes.
  Put(Vec<u8>),
  /// Deletes a key (tombstone in MVCC history).
  Delete,
}

/// Key-level precondition checked atomically before applying a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WriteCond {
  /// Apply unconditionally (subject to MVCC conflict check inside a txn).
  #[default]
  None,
  /// Fail with `KvErr::AlreadyExists` if the key already has a live value.
  IfAbsent,
  /// Fail with `KvErr::KeyNotFound` if the key does not have a live value.
  IfPresent,
  /// Fail with `KvErr::VersionMismatch` if the live key version does not equal `0`.
  IfVersion(KeyVersion),
}

/// Lock strength requested by [`crate::KvTxn::lock_keys`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockMode {
  /// Exclusive lock blocking concurrent shared and exclusive locks and writes.
  Exclusive,
  /// Shared lock allowing concurrent shared locks while blocking exclusive locks and writes.
  Shared,
}

/// Contention policy for [`crate::KvTxn::lock_keys`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockWaitPolicy {
  /// Wait until conflicting locks clear or `deadline` expires.
  Block,
  /// Fail immediately with `KvErr::KeyLocked` if any key has a conflicting lock.
  NoWait,
}

/// One conditional write entry in a batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteItem {
  /// Target key bytes.
  pub key: Vec<u8>,
  /// Put or delete mutation.
  pub op: WriteOp,
  /// Optional precondition protecting against overwrite or stale CAS version.
  pub cond: WriteCond,
}

/// Commit execution path chosen for a transaction write set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitMode {
  /// Fast path: all writes land in a single shard without cross-shard 2PC.
  SingleShard,
  /// On-demand two-phase commit spanning multiple shards.
  CrossShard2pc,
}

/// Result returned when a transaction commits successfully.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitRes {
  /// Authoritative HLC commit timestamp assigned to all writes.
  pub commit_ts: HlcTs,
  /// Execution path taken by the commit.
  pub mode: CommitMode,
}

/// Change-data-capture operation kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CdcOp {
  /// Key inserted or updated.
  Put,
  /// Key deleted.
  Delete,
}

/// Resumable lexicographical cursor over a [`crate::CdcSource`] stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct CdcCursor {
  /// Commit timestamp of the transaction.
  pub commit_ts: HlcTs,
  /// Deterministic 1-based intra-commit sequence (`0` precedes all events at `commit_ts`).
  pub seq: u32,
}

impl CdcCursor {
  /// Cursor positioned before every committed event.
  pub const ZERO: Self = Self {
    commit_ts: HlcTs::ZERO,
    seq: 0,
  };

  /// Constructs a cursor at `(commit_ts, seq)`.
  #[inline]
  pub const fn new(commit_ts: HlcTs, seq: u32) -> Self {
    Self { commit_ts, seq }
  }

  /// Cursor positioned after every possible event at `commit_ts`.
  #[inline]
  pub const fn after_commit(commit_ts: HlcTs) -> Self {
    Self {
      commit_ts,
      seq: u32::MAX,
    }
  }
}

/// Single committed change emitted by [`crate::CdcSource`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcEvent {
  /// Commit timestamp of the transaction that produced this change.
  pub commit_ts: HlcTs,
  /// Deterministic 1-based intra-commit sequence number for resumable pagination.
  pub seq: u32,
  /// Transaction origin source tag (`0` for local writes, non-zero for inbound replication).
  pub txn_source: u8,
  /// Operation kind.
  pub op: CdcOp,
  /// Changed key bytes.
  pub key: Vec<u8>,
  /// New value bytes for `Put`, or `None` for `Delete`.
  pub val: Option<Vec<u8>>,
}

impl CdcEvent {
  /// Returns the resumable [`CdcCursor`] identifying this event.
  #[inline]
  pub const fn cursor(&self) -> CdcCursor {
    CdcCursor {
      commit_ts: self.commit_ts,
      seq: self.seq,
    }
  }
}

/// Paginated CDC poll response carrying events and the resumable next cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcPage {
  /// Committed events strictly after the caller's `after` cursor, ordered by `(commit_ts, seq)`.
  pub event_li: Vec<CdcEvent>,
  /// Resumable cursor at the end of the scanned window (unchanged when nothing was scanned).
  pub next_cursor: CdcCursor,
  /// Whether additional committed events existed beyond `limit` at poll time.
  pub has_more: bool,
}

/// Aggregated tenant resource usage snapshot pushed to [`crate::UsageSink`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TenantUsage {
  /// Tenant identifier.
  pub tenant_id: TenantId,
  /// Logical bytes read during the reporting interval.
  pub read_byte: u64,
  /// Logical bytes written during the reporting interval.
  pub write_byte: u64,
  /// Number of key/value operations served.
  pub op_count: u64,
}
