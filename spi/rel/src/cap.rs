//! Pluggable relational capability traits: index, auto-id, and CDC.

use core::future::Future;

use anydb_spi_kv::CdcCursor;
use anydb_spi_type::{ColId, Datum, IndexId, TableId};

use crate::{
  cdc::CdcBuf,
  error::{RelErr, RelResult},
  row::{Handle, IndexRange, ShardKey},
  txn::RelTxn,
};

/// Secondary index reads use this transaction’s snapshot and staged writes.
pub trait RelIndex: RelTxn {
  /// Looks up all row handles matching `key_li` on `index` within explicit `shard`.
  ///
  /// Callers must pass the authoritative shard (`ShardKey::empty()` for non-colocated tables
  /// and the partition shard for colocated tables); implementations must not maintain a mutable
  /// shard registry or silently fall back to an empty shard guess on colocated tables.
  fn lookup(
    &self,
    table: TableId,
    shard: &ShardKey,
    index: IndexId,
    key_li: &[Datum<'_>],
  ) -> impl Future<Output = RelResult<Vec<Handle>>>;

  /// Scans row handles covered by `range` on `index`.
  fn range(
    &self,
    table: TableId,
    index: IndexId,
    range: &IndexRange,
  ) -> impl Future<Output = RelResult<Vec<Handle>>>;
}

/// Half-open monotonic auto-increment allocation `[start, end)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IdRange {
  start: i64,
  end: i64,
}

impl IdRange {
  /// Constructs a validated half-open allocation `[start, start + budget)`.
  ///
  /// Returns [`RelErr::AutoIdExhausted`] if `start + budget` overflows `i64`.
  #[inline]
  pub const fn new(start: i64, budget: u32) -> RelResult<Self> {
    let Some(end) = start.checked_add(budget as i64) else {
      return Err(RelErr::AutoIdExhausted);
    };
    Ok(Self { start, end })
  }

  /// Inclusive first allocated identifier.
  #[inline]
  pub const fn start(&self) -> i64 {
    self.start
  }

  /// Exclusive upper bound (`end >= start`).
  #[inline]
  pub const fn end(&self) -> i64 {
    self.end
  }

  /// Number of identifiers contained in this range.
  #[inline]
  pub const fn len(&self) -> u64 {
    self.end.abs_diff(self.start)
  }

  /// Whether this range holds zero identifiers.
  #[inline]
  pub const fn is_empty(&self) -> bool {
    self.end <= self.start
  }
}

/// Monotonic segment allocator for auto-increment columns.
pub trait RelAutoId {
  /// Reserves `budget` consecutive identifiers for `(table, col)`.
  ///
  /// A positive reservation commits independently and survives caller rollback.
  /// A zero budget observes the current watermark without advancing it.
  fn fetch_range(
    &self,
    table: TableId,
    col: ColId,
    budget: u32,
  ) -> impl Future<Output = RelResult<IdRange>>;
}

/// Relational change-data-capture polling contract.
pub trait RelCdc {
  /// Clears `out` and fills it with decoded events from at most `limit` raw KV records after `after`.
  ///
  /// Updates `out.next_cursor()` and `out.has_more()` even when filtering or `CdcMode::Gate`
  /// collapse yields fewer emitted events than `limit`, preventing stalled cursors or silent skips
  /// within large commits.
  ///
  /// Returns the number of row and index events written into `out`.
  fn poll_into(
    &self,
    after: CdcCursor,
    limit: usize,
    out: &mut CdcBuf,
  ) -> impl Future<Output = RelResult<usize>>;
}
