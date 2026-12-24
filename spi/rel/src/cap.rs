//! Pluggable relational capability traits: index, unique, auto-id, partition, FTS, DDL, and CDC.

use core::future::Future;

use anydb_spi_kv::CdcCursor;
use anydb_spi_type::{
  ColId, Datum, DeadlineMs, IndexId, JobId, OwnedDatum, PartitionId, RowRef, TableId,
};

use crate::{
  cdc::CdcBuf,
  error::{RelErr, RelResult},
  meta::{ColumnMeta, DdlJobState, IndexMeta, SchemaFence, SchemaState, TableMeta},
  row::{Handle, IndexRange},
  txn::RelTxn,
};

/// Default batch size (rows) for one online DDL backfill step.
pub const DEFAULT_DDL_BATCH_ROW: usize = 256;

/// Secondary index point and range lookup capability layered over [`RelTxn`].
pub trait RelIndex {
  /// Looks up all row handles matching `key_li` on `index`.
  fn lookup<T: RelTxn>(
    &self,
    txn: &T,
    table: TableId,
    index: IndexId,
    key_li: &[Datum<'_>],
  ) -> impl Future<Output = RelResult<Vec<Handle>>>;

  /// Scans row handles covered by `range` on `index`.
  fn range<T: RelTxn>(
    &self,
    txn: &T,
    table: TableId,
    index: IndexId,
    range: &IndexRange,
  ) -> impl Future<Output = RelResult<Vec<Handle>>>;
}

/// Outcome of checking a unique index constraint against a candidate handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UniqueVerdict {
  /// No live entry occupies this unique key.
  Free,
  /// The key is already occupied by the caller's own handle (valid for update).
  SameHandle,
  /// Another distinct handle already owns this unique key.
  Conflict,
}

/// Unique constraint verification capability layered over [`RelTxn`].
pub trait RelUniqueConstraint {
  /// Checks whether `key_li` on `index` is free, owned by `handle`, or conflicting.
  fn check<T: RelTxn>(
    &self,
    txn: &T,
    table: TableId,
    index: IndexId,
    key_li: &[Datum<'_>],
    handle: &Handle,
  ) -> impl Future<Output = RelResult<UniqueVerdict>>;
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
  fn fetch_range<T: RelTxn>(
    &self,
    txn: &mut T,
    table: TableId,
    col: ColId,
    budget: u32,
  ) -> impl Future<Output = RelResult<IdRange>>;
}

/// Engine-neutral predicate passed to [`RelPartition::prune`].
#[derive(Debug, Clone, PartialEq)]
pub enum Predicate {
  /// Unconstrained scan matching all partitions.
  All,
  /// Equality predicate `col = val`.
  Eq {
    /// Target column identifier.
    col: ColId,
    /// Constant value to match.
    val: OwnedDatum,
  },
  /// Optional inclusive lower and exclusive upper bound on `col`.
  Range {
    /// Target column identifier.
    col: ColId,
    /// Inclusive lower bound, if present.
    lower: Option<OwnedDatum>,
    /// Exclusive upper bound, if present.
    upper: Option<OwnedDatum>,
  },
  /// Membership predicate `col IN (val_li)`.
  In {
    /// Target column identifier.
    col: ColId,
    /// Candidate constant values.
    val_li: Vec<OwnedDatum>,
  },
  /// Logical conjunction of predicates.
  And(Vec<Predicate>),
}

/// Pure directory-based partition pruning and routing contract.
pub trait RelPartition {
  /// Returns candidate partition identifiers that may match `pred`.
  fn prune(&self, meta: &TableMeta, pred: &Predicate) -> Vec<PartitionId>;

  /// Routes a concrete row to its owning partition identifier.
  fn route(&self, meta: &TableMeta, row: &RowRef<'_>) -> RelResult<PartitionId>;
}

/// Full-text search query specification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TsQuerySpec {
  /// Search terms normalized by the query planner.
  pub term_li: Vec<String>,
  /// When `true`, every term must match; otherwise any matching term qualifies.
  pub require_all: bool,
}

/// Single ranked document hit returned by [`RelFts::search`].
#[derive(Debug, Clone, PartialEq)]
pub struct DocHit {
  /// Matching row handle.
  pub handle: Handle,
  /// Relevance score (higher ranks first).
  pub score: f32,
}

/// Full-text inverted index search capability layered over [`RelTxn`].
pub trait RelFts {
  /// Searches `index` on `table` and returns up to `limit` ranked hits.
  fn search<T: RelTxn>(
    &self,
    txn: &T,
    table: TableId,
    index: IndexId,
    query: &TsQuerySpec,
    limit: usize,
  ) -> impl Future<Output = RelResult<Vec<DocHit>>>;
}

/// Submission specification for an online DDL state-machine job.
#[derive(Debug, Clone, PartialEq)]
pub struct DdlJobSpec {
  /// Optional caller-assigned job identifier.
  pub job_id: Option<JobId>,
  /// Target table identifier.
  pub table: TableId,
  /// Optional index descriptor for `CREATE INDEX` / `DROP INDEX`.
  pub index: Option<IndexMeta>,
  /// Optional column descriptor for `ADD COLUMN`.
  pub column: Option<ColumnMeta>,
  /// Target lifecycle state (typically [`SchemaState::Public`]).
  pub target_state: SchemaState,
  /// Estimated total row count to backfill during `WriteReorg`.
  pub total_row: u64,
}

/// Progress snapshot returned after one online DDL step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DdlProgress {
  /// Job identifier.
  pub job_id: JobId,
  /// Overall queue execution state.
  pub state: DdlJobState,
  /// Current online schema lifecycle state.
  pub schema_state: SchemaState,
  /// Number of historical rows backfilled so far.
  pub processed_row: u64,
  /// Total historical rows scheduled for backfill.
  pub total_row: u64,
  /// Current table version fence after this step.
  pub fence: SchemaFence,
  /// Whether the job reached completion.
  pub done: bool,
}

/// Non-blocking 5-state online DDL and schema fence controller.
pub trait RelDdl {
  /// Enqueues a new online DDL job and returns its identifier.
  fn submit(&self, job: DdlJobSpec) -> impl Future<Output = RelResult<JobId>>;

  /// Advances `job` by one state transition or up to `batch_row` backfill rows.
  fn step(&self, job: JobId, batch_row: usize) -> impl Future<Output = RelResult<DdlProgress>>;

  /// Waits until no active transaction observes a version older than `fence`.
  fn await_fence(
    &self,
    fence: SchemaFence,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = RelResult<()>>;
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
