//! Single-core host seams for partition scans, row moves, view refresh and the
//! incremental-maintenance lease.
//!
//! The traits are deliberately `!Send`: every implementation is owned by one
//! `hio` reactor. A planner hands a bounded window of [`ScanReq`] values to
//! [`PartitionHost::scan_window`], so the host may launch those scans
//! concurrently without the partition crate creating an unbounded RPC storm.
//!
//! The row-move, materialized-view and lease traits are separate so a host
//! implements only the capabilities it actually owns. Every durable transition
//! is a host CATS/CAS: the partition crate never keeps authoritative state of
//! its own.

use core::future::Future;

use anydb_base::{ColId, KeyRange, TimeoutBudget};

use crate::{
  error::Result,
  scheme::{PartBound, PartitionMeta, PartitionState},
};

/// Direction a host must apply while scanning a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanOrder {
  /// Ascending key order.
  Asc,
  /// Descending key order.
  Desc,
}

/// One ordering column of an ordered scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderCol {
  /// Column the host must sort by.
  pub col_id: ColId,
  /// Direction of that column.
  pub order: ScanOrder,
}

/// One physical scan of one partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanReq {
  /// Physical table to scan.
  pub phys_table_id: i64,
  /// Logical row-key range, or [`KeyRange::all`] for the whole table.
  pub range: KeyRange,
  /// Maximum rows to return, or `None` for the whole range.
  pub limit: Option<u32>,
  /// Per-column ordering the host must honor for ordered early stop.
  pub order_col_li: Vec<OrderCol>,
  /// Statement budget bounding the scan.
  pub budget: TimeoutBudget,
}

impl ScanReq {
  /// Whole-partition scan without a row limit.
  pub fn full(phys_table_id: i64, budget: TimeoutBudget) -> Self {
    Self {
      phys_table_id,
      range: KeyRange::all(),
      limit: None,
      order_col_li: Vec::new(),
      budget,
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
  pub exhausted: bool,
}

/// One secondary-index entry of a row image.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexKey {
  /// Index identifier.
  pub index_id: i64,
  /// Fully encoded physical index key.
  pub key: Vec<u8>,
  /// Encoded index value moved with the key.
  pub value: Vec<u8>,
  /// Whether any key column is SQL `NULL`.
  ///
  /// A `NULLS DISTINCT` unique index never asserts `NotExist` for such a key,
  /// because every `NULL` tuple is distinct from every other one.
  pub has_null: bool,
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
  /// Whether the index spans every partition of the table.
  ///
  /// A leaf-local unique constraint never needs a partition key column, while
  /// a partitioned unique index must contain every partition key column.
  pub partitioned: bool,
}

/// Row-trigger event emitted by a cross-partition move.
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
  /// `AFTER UPDATE` for a same-partition update.
  AfterUpdate,
  /// `RETURNING` output row.
  Returning,
}

/// One trigger event borrowing the row it observes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TriggerEvent<'a> {
  /// Event kind.
  pub kind: TriggerKind,
  /// Physical table the row belongs to.
  pub phys_table_id: i64,
  /// Physical row key.
  pub key: &'a [u8],
  /// Encoded Row v2 payload.
  pub value: &'a [u8],
  /// Proposed new value of a `BEFORE UPDATE` event.
  pub new_value: Option<&'a [u8]>,
}

/// Deferred range destruction handed to the durable `SYS_GC_TASK` queue.
///
/// The host writes the task inside the same catalog transaction that detaches
/// the range, with `drop_ts = 0` and `drop_start_ts` set to the transaction
/// start; the final commit timestamp is written back after the commit.
pub trait DestroyHost {
  /// Enqueues one physical table range for safe-point gated destruction.
  fn enqueue_destroy(
    &mut self,
    phys_table_id: i64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;
}

/// Catalogue transition of one partition level.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionCatalogReq<'a> {
  /// Child indexes from the root to the partition.
  pub path: &'a [usize],
  /// Durable phase to publish.
  pub state: PartitionState,
  /// Tenant owning the partition.
  pub tenant_id: u64,
  /// Database owning the partition.
  pub db_id: u64,
  /// Logical root table identifier.
  pub root_table_id: u64,
  /// Schema epoch the transition advances to.
  pub schema_epoch: u64,
  /// Schema epoch the caller observed before staging the transition.
  pub expected_schema_epoch: u64,
  /// Durable partition metadata published with the transition.
  pub partition_meta: Option<PartitionMeta>,
  /// Bound published with the transition, so the host persists the routing
  /// boundary in the same catalog write instead of reconstructing it.
  pub bound: Option<PartBound>,
  /// Physical tables whose ranges are destroyed atomically with the transition.
  pub destroy_phys_li: Vec<i64>,
}

/// Scan, detach and default-partition probes for the partition directory.
pub trait PartitionHost: DestroyHost {
  /// Runs one bounded window of scans.
  fn scan_window(
    &self,
    req_li: Vec<ScanReq>,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Vec<ScanPartOutcome>>>;

  /// Counts the rows of a default partition captured by any of `bound_li`.
  fn scan_matching_any(
    &self,
    phys_table_id: i64,
    bound_li: &[PartBound],
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<u64>>;

  /// Number of live nodes that have not yet applied `schema_ver`.
  ///
  /// A zero result means every node converged (or its lease expired), which is
  /// the F1 barrier that replaces cluster-wide active-transaction counting.
  fn schema_barrier(
    &self,
    schema_ver: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<u64>>;

  /// Persists one partition catalogue transition and returns its commit TSO.
  fn commit_catalog(
    &mut self,
    req: PartitionCatalogReq<'_>,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<u64>>;
}

/// Transactional row movement inside the caller's Percolator transaction.
///
/// The coordinator creates one savepoint, performs every mutation, and rolls
/// back to that savepoint on a row error. It never opens or commits its own
/// transaction, so a multi-row `UPDATE` and an explicit `BEGIN ... ROLLBACK`
/// keep their statement and transaction atomicity.
pub trait MoveHost {
  /// Creates a statement savepoint inside the caller's transaction.
  fn savepoint(&mut self, budget: TimeoutBudget) -> impl Future<Output = Result<()>>;

  /// Rolls the caller's transaction back to the last savepoint.
  fn rollback_to_savepoint(&mut self, budget: TimeoutBudget) -> impl Future<Output = Result<()>>;

  /// Releases the last savepoint after the move succeeds.
  fn release_savepoint(&mut self, budget: TimeoutBudget) -> impl Future<Output = Result<()>>;

  /// Verifies the catalog epoch the statement was planned against.
  fn verify_catalog_epoch(
    &mut self,
    epoch: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Acquires a pessimistic single-key lock on the old row.
  fn lock_row(
    &mut self,
    phys_table_id: i64,
    key: &[u8],
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<Vec<u8>>>>;

  /// Deletes one physical row.
  fn delete_row(
    &mut self,
    phys_table_id: i64,
    key: &[u8],
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Inserts one physical row.
  fn insert_row(
    &mut self,
    phys_table_id: i64,
    key: &[u8],
    value: &[u8],
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Deletes one physical index entry.
  fn delete_index(
    &mut self,
    phys_table_id: i64,
    index_id: i64,
    key: &[u8],
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Inserts one physical index entry, carrying both its key and value.
  ///
  /// When `assert_not_exist` is set the host must use `Op::Insert`
  /// (`Assertion::NotExist`), so a concurrent writer of the same unique key
  /// loses the race inside TiKV instead of silently overwriting it.
  fn insert_index(
    &mut self,
    phys_table_id: i64,
    index: &IndexKey,
    assert_not_exist: bool,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Fires one row trigger.
  fn fire_trigger(
    &mut self,
    event: TriggerEvent<'_>,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;
}
