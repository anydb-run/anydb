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

/// Catalogue transition of one partition level.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionCatalogReq<'a> {
  /// Child indexes from the root to the partition.
  pub path: &'a [usize],
  /// Durable phase to publish.
  pub state: PartitionState,
  /// Org owning the partition.
  pub org_id: u64,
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
pub trait PartitionHost {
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

  /// Persists one partition catalogue transition and returns its authoritative
  /// commit TSO.
  ///
  /// When committing [`PartitionState::PendingDetach`], the host must persist
  /// the same authoritative fence timestamp that it returns so crash recovery
  /// converges on the identical schema barrier.
  fn commit_catalog(
    &mut self,
    req: PartitionCatalogReq<'_>,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<u64>>;
}
