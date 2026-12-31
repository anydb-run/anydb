//! Per-core foreground/background object I/O pressure wiring (`SY1_43`).
//!
//! One [`SharedIoBudget`] handle is owned by the local object storage boot on each core,
//! carried explicitly by the local object store adapters, charged by their foreground
//! read/write/stream request paths, and cloned into the background EC healer so its adaptive
//! rate pacer reacts to live foreground load.

use anydb_obj_heal::{ForegroundIoGuard, SharedIoBudget};

/// Fixed foreground admission cost charged per object I/O request, mirroring the core I/O scheduler.
const FOREGROUND_BASE_COST: u64 = 4_096;
/// Per-byte foreground read cost unit.
const FOREGROUND_READ_UNIT: u64 = 1;
/// Per-byte foreground write cost unit.
const FOREGROUND_WRITE_UNIT: u64 = 2;

/// Computes the foreground read admission cost for `byte_cnt` payload bytes.
#[must_use]
pub(crate) fn read_io_cost(byte_cnt: u64) -> u64 {
  FOREGROUND_BASE_COST.saturating_add(byte_cnt.saturating_mul(FOREGROUND_READ_UNIT))
}

/// Computes the foreground write admission cost for `byte_cnt` payload bytes.
#[must_use]
pub(crate) fn write_io_cost(byte_cnt: u64) -> u64 {
  FOREGROUND_BASE_COST.saturating_add(byte_cnt.saturating_mul(FOREGROUND_WRITE_UNIT))
}

/// Enters a scoped foreground I/O charge on the explicitly bound shared budget, if any.
#[must_use]
pub(crate) fn enter_foreground_io(
  budget: Option<&SharedIoBudget>,
  cost: u64,
) -> Option<ForegroundIoGuard> {
  budget.map(|budget| budget.enter_foreground(cost))
}
