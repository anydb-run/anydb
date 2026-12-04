//! Single-core host seams for partition scans, row moves, view refresh and the
//! incremental-maintenance lease.
//!
//! The traits are deliberately `!Send`: every implementation is owned by one
//! `hio` reactor. A planner hands a bounded window of [`ScanReq`] values to
//! [`PartitionHost::scan_window`], so the host may launch those scans
//! concurrently without the partition crate creating an unbounded RPC storm.
//!
//! The row-move, materialized-view and lease traits are separate so a host
//! implements only the capabilities it actually owns.

use core::future::Future;

use anydb_base::{ColId, KeyRange};

use crate::{error::Result, scheme::PartBound};

/// Direction a host must apply while scanning a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanOrder {
  /// Ascending key order.
  Asc,
  /// Descending key order.
  Desc,
}

/// One physical scan of one partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanReq {
  /// Physical table to scan.
  pub phys_table_id: i64,
  /// Logical row-key range, or [`KeyRange::all`] for the whole table.
  pub range: KeyRange,
  /// Maximum rows to return, or `None` for the whole range.
  ///
  /// The host must return up to `limit` rows without paging: either the
  /// returned page reaches the range end, or it contains exactly `limit` rows.
  pub limit: Option<u32>,
  /// Ordering the host must honor for ordered early stop.
  pub order: Option<ScanOrder>,
}

impl ScanReq {
  /// Whole-partition scan without a row limit.
  pub fn full(phys_table_id: i64) -> Self {
    Self {
      phys_table_id,
      range: KeyRange::all(),
      limit: None,
      order: None,
    }
  }
}

/// One row returned by a physical scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanRow {
  /// Physical row key.
  pub key: Vec<u8>,
  /// Encoded Row v2 payload.
  pub value: Vec<u8>,
}

/// Result of one physical scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanPartOutcome {
  /// Physical table that was scanned.
  pub phys_table_id: i64,
  /// Rows in host order.
  pub row_li: Vec<ScanRow>,
  /// Whether the scan reached the end of its range.
  ///
  /// A short page (`row_li.len() < limit`) must set this to `true`; the ordered
  /// append planner treats a short non-exhausted page as a host contract
  /// violation.
  pub exhausted: bool,
}

/// One secondary-index entry of a row image.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexKey {
  /// Index identifier.
  pub index_id: i64,
  /// Fully encoded physical index key.
  pub key: Vec<u8>,
}

/// One row plus every index entry that must move with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowImage {
  /// Physical row key.
  pub key: Vec<u8>,
  /// Encoded Row v2 payload.
  pub value: Vec<u8>,
  /// Secondary-index entries of this row.
  pub index_li: Vec<IndexKey>,
}

/// A unique or primary key that the destination partition must re-check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UniqueIndexSpec {
  /// Index identifier.
  pub index_id: i64,
  /// Key columns in index order.
  pub key_col_li: Vec<ColId>,
  /// Whether SQL `NULL`s compare equal in this index.
  pub nulls_not_distinct: bool,
}

/// One uniqueness probe in the destination partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UniqueProbe {
  /// Physical destination table.
  pub phys_table_id: i64,
  /// Constraint being validated.
  pub index: UniqueIndexSpec,
  /// Encoded unique key to look up.
  pub key: Vec<u8>,
  /// Source row key to ignore, used when both partitions share one physical
  /// table.
  pub exclude_row_key: Option<Vec<u8>>,
}

/// Transaction options of a cross-partition move.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MoveTxnReq {
  /// Physical source table.
  pub src_phys_table_id: i64,
  /// Physical destination table.
  pub dst_phys_table_id: i64,
  /// Whether one-phase commit is forbidden.
  pub forbid_one_pc: bool,
}

/// Commit shape chosen by the storage backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitShape {
  /// Prewrite and commit were fused into one round.
  OnePc,
  /// Client-selected commit timestamp after a successful prewrite.
  AsyncCommit,
  /// Classic two-phase commit.
  TwoPc,
}

/// Commit request of a row move.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitReq {
  /// Whether one-phase commit is forbidden.
  pub forbid_one_pc: bool,
}

/// PostgreSQL row-trigger event emitted by a cross-partition move.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerKind {
  /// `BEFORE UPDATE` for the old row.
  BeforeUpdate,
  /// `BEFORE DELETE` for the old row.
  BeforeDelete,
  /// `AFTER DELETE` for the old row.
  AfterDelete,
  /// `BEFORE INSERT` for the new row.
  BeforeInsert,
  /// `AFTER INSERT` for the new row.
  AfterInsert,
  /// `RETURNING` output row.
  Returning,
}

/// One trigger event with the row it observes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerEvent {
  /// Event kind.
  pub kind: TriggerKind,
  /// Physical table the row belongs to.
  pub phys_table_id: i64,
  /// Physical row key.
  pub key: Vec<u8>,
  /// Encoded Row v2 payload.
  pub value: Vec<u8>,
  /// Proposed new value of a `BEFORE UPDATE` event.
  ///
  /// Row triggers may observe the proposed row, mirroring PostgreSQL's OLD and
  /// NEW records. Row rewriting from a trigger is not supported.
  pub new_value: Option<Vec<u8>>,
}

/// Physical range destruction used by `DROP PARTITION` and full refresh.
pub trait DestroyHost {
  /// Destroys every key of one physical table in one TiKV range operation.
  fn destroy_range(&mut self, phys_table_id: i64) -> impl Future<Output = Result<()>>;
}

/// Scan, detach and default-partition probes for the partition directory.
pub trait PartitionHost: DestroyHost {
  /// Runs one bounded window of scans.
  ///
  /// The caller guarantees `req_li.len() <= FanoutBudget::max_in_flight`, so
  /// the implementation may run the window concurrently.
  fn scan_window(&self, req_li: Vec<ScanReq>)
  -> impl Future<Output = Result<Vec<ScanPartOutcome>>>;

  /// Counts the rows of a default partition that a new bound would capture.
  fn scan_matching(
    &self,
    phys_table_id: i64,
    bound: &PartBound,
  ) -> impl Future<Output = Result<u64>>;

  /// Counts transactions still reading or writing a partition as of `fence_ts`.
  fn drain_partition(&self, phys_table_id: i64, fence_ts: u64)
  -> impl Future<Output = Result<u64>>;
}

/// Transactional row movement between two physical tables.
///
/// Every method runs inside the transaction opened by
/// [`MoveHost::begin_move`]; the coordinator always finishes with exactly one
/// `commit_move` or `rollback_move`.
pub trait MoveHost {
  /// Opens one Percolator transaction for a row move.
  fn begin_move(&mut self, req: MoveTxnReq) -> impl Future<Output = Result<()>>;

  /// Acquires a pessimistic single-key lock on the old row.
  ///
  /// Returns the locked value, or `None` when the row disappeared.
  fn lock_row(
    &mut self,
    phys_table_id: i64,
    key: &[u8],
  ) -> impl Future<Output = Result<Option<Vec<u8>>>>;

  /// Deletes one physical row.
  fn delete_row(&mut self, phys_table_id: i64, key: &[u8]) -> impl Future<Output = Result<()>>;

  /// Inserts one physical row.
  fn insert_row(
    &mut self,
    phys_table_id: i64,
    key: &[u8],
    value: &[u8],
  ) -> impl Future<Output = Result<()>>;

  /// Deletes one physical index entry.
  fn delete_index(
    &mut self,
    phys_table_id: i64,
    index_id: i64,
    key: &[u8],
  ) -> impl Future<Output = Result<()>>;

  /// Inserts one physical index entry.
  fn insert_index(
    &mut self,
    phys_table_id: i64,
    index_id: i64,
    key: &[u8],
  ) -> impl Future<Output = Result<()>>;

  /// Probes one unique index in the destination table.
  ///
  /// Returns `true` when a conflicting entry exists.
  fn unique_probe(&mut self, req: UniqueProbe) -> impl Future<Output = Result<bool>>;

  /// Fires one row trigger in PostgreSQL order.
  fn fire_trigger(&mut self, event: TriggerEvent) -> impl Future<Output = Result<()>>;

  /// Commits the move transaction.
  fn commit_move(&mut self, req: CommitReq) -> impl Future<Output = Result<CommitShape>>;

  /// Rolls the move transaction back.
  fn rollback_move(&mut self) -> impl Future<Output = Result<()>>;
}

/// One physical-table swap performed by a full materialized-view refresh.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SwapPhysReq {
  /// Materialized view identifier.
  pub view_id: u64,
  /// Physical table currently visible to readers.
  pub old_phys_table_id: i64,
  /// Staging table that becomes visible.
  pub new_phys_table_id: i64,
}

/// A snapshot scan keyed by one unique index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotReq {
  /// Physical table holding the snapshot.
  pub phys_table_id: i64,
  /// Unique identity of the snapshot rows.
  pub index: UniqueIndexSpec,
}

/// One row of a materialized-view snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRow {
  /// Encoded unique key.
  pub key: Vec<u8>,
  /// Encoded Row v2 payload.
  pub value: Vec<u8>,
}

/// Minimal symmetric difference applied in one transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiffReq {
  /// Materialized view identifier.
  pub view_id: u64,
  /// Physical table the diff was computed against.
  ///
  /// The host rejects the diff when the visible table changed, so two
  /// overlapping concurrent refreshes cannot apply stale results.
  pub expected_phys_table_id: i64,
  /// Unique keys to delete.
  pub delete_key_li: Vec<Vec<u8>>,
  /// Rows whose payload changed.
  pub update_li: Vec<SnapshotRow>,
  /// Rows absent from the old snapshot.
  pub insert_li: Vec<SnapshotRow>,
}

/// Number of rows touched by the symmetric difference.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DiffOutcome {
  /// Deleted rows.
  pub deleted: u64,
  /// Updated rows.
  pub updated: u64,
  /// Inserted rows.
  pub inserted: u64,
}

/// Physical-table swap, snapshot scan and diff application for views.
pub trait MatViewHost: DestroyHost {
  /// Atomically publishes the staging table as the visible view storage.
  fn swap_phys_table(&mut self, req: SwapPhysReq) -> impl Future<Output = Result<()>>;

  /// Scans every row of one snapshot in unique-key order.
  ///
  /// Both scans of one concurrent refresh must observe the same stable snapshot;
  /// the host pins one read timestamp for the duration of the refresh.
  fn scan_row_li(&self, req: SnapshotReq) -> impl Future<Output = Result<Vec<SnapshotRow>>>;

  /// Applies the symmetric difference inside one transaction.
  ///
  /// The host must verify that the visible table still equals
  /// [`DiffReq::expected_phys_table_id`] and serialize overlapping refreshes.
  fn apply_diff(&mut self, req: DiffReq) -> impl Future<Output = Result<DiffOutcome>>;
}

/// Compare-and-put access to the `SYS_IVM_LEASE` rows.
pub trait IvmHost {
  /// Reads the raw stored lease row.
  fn read_lease(&self, key: &[u8]) -> impl Future<Output = Result<Option<Vec<u8>>>>;

  /// Writes `value` only when the stored row still equals `expect`.
  ///
  /// `expect` is `None` when the row must be absent. Returns `false` when the
  /// compare-and-put lost a race, so the coordinator can fence the writer.
  fn put_lease(
    &mut self,
    key: &[u8],
    value: &[u8],
    expect: Option<&[u8]>,
  ) -> impl Future<Output = Result<bool>>;
}
