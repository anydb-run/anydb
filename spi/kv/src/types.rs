//! Value types shared across KV, transaction, CDC, and usage traits.

use anydb_spi_type::{Epoch, TenantId};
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

/// Byte span of one key/value entry inside [`KvBatch::arena`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct KvSpan {
  key_off: u32,
  key_len: u32,
  val_off: u32,
  val_len: u32,
}

/// Reusable contiguous byte arena storing scanned key/value pairs without per-row allocations.
#[derive(Debug, Clone, Default)]
pub struct KvBatch {
  arena: Vec<u8>,
  span_li: Vec<KvSpan>,
}

impl KvBatch {
  /// Creates an empty batch buffer.
  #[inline]
  pub const fn new() -> Self {
    Self {
      arena: Vec::new(),
      span_li: Vec::new(),
    }
  }

  /// Creates an empty batch buffer with pre-reserved byte and entry capacities.
  pub fn with_capacity(byte_cap: usize, entry_cap: usize) -> Self {
    Self {
      arena: Vec::with_capacity(byte_cap),
      span_li: Vec::with_capacity(entry_cap),
    }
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

  /// Appends one key/value pair into the contiguous arena.
  pub fn push_pair(&mut self, key: &[u8], val: &[u8]) {
    let key_off = self.arena.len();
    self.arena.extend_from_slice(key);
    let val_off = self.arena.len();
    self.arena.extend_from_slice(val);
    if let (Ok(key_off), Ok(key_len), Ok(val_off), Ok(val_len)) = (
      u32::try_from(key_off),
      u32::try_from(key.len()),
      u32::try_from(val_off),
      u32::try_from(val.len()),
    ) {
      self.span_li.push(KvSpan {
        key_off,
        key_len,
        val_off,
        val_len,
      });
    }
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

/// Single key mutation payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOp {
  /// Inserts or overwrites a key with value bytes.
  Put(Vec<u8>),
  /// Deletes a key (tombstone in MVCC history).
  Delete,
}

/// Precondition checked atomically before applying a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WriteCond {
  /// Apply unconditionally (subject to MVCC conflict check inside a txn).
  #[default]
  None,
  /// Fail with `KvErr::AlreadyExists` if the key already has a live value.
  IfAbsent,
  /// Fail with `KvErr::KeyNotFound` if the key does not have a live value.
  IfPresent,
  /// Fail with `KvErr::StaleEpoch` if the shard epoch is strictly below `0`.
  EpochAtLeast(Epoch),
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
  /// Optional precondition protecting against overwrite or stale routing.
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

/// Single committed change emitted by [`crate::CdcSource`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcEvent {
  /// Commit timestamp of the transaction that produced this change.
  pub commit_ts: HlcTs,
  /// Operation kind.
  pub op: CdcOp,
  /// Changed key bytes.
  pub key: Vec<u8>,
  /// New value bytes for `Put`, or `None` for `Delete`.
  pub val: Option<Vec<u8>>,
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
