//! Scalar raw usage delta crossing engine workers and the Infra collector.

use core::mem::{size_of, take};
use std::{cell::RefCell, rc::Rc};

use crate::{DatabaseId, OrgId};

/// Scalar raw billing delta emitted by any engine worker core.
///
/// The value is a plain scalar record so hot paths accumulate it without heap
/// allocation, locking or clock sampling.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(C)]
pub struct RawUsageDelta {
  /// Committed user rows read from storage.
  pub read_row_cnt: u64,
  /// Committed user rows written to storage.
  pub write_row_cnt: u64,
  /// Signed logical storage byte change.
  pub storage_byte_delta: i64,
  /// Logical read bytes reported by storage responses.
  pub read_byte: u64,
  /// Logical write bytes written by storage requests.
  pub write_byte: u64,
  /// Thread CPU nanoseconds consumed by Lua, excluding suspended polls.
  pub lua_cpu_ns: u64,
}

impl RawUsageDelta {
  /// Builds one raw usage delta from its row and storage counters.
  #[inline]
  #[must_use]
  pub const fn new(read_row_cnt: u64, write_row_cnt: u64, storage_byte_delta: i64) -> Self {
    Self {
      read_row_cnt,
      write_row_cnt,
      storage_byte_delta,
      read_byte: 0,
      write_byte: 0,
      lua_cpu_ns: 0,
    }
  }

  /// Attaches logical read and write bytes without allocating.
  #[inline]
  #[must_use]
  pub const fn with_io_byte(mut self, read_byte: u64, write_byte: u64) -> Self {
    self.read_byte = read_byte;
    self.write_byte = write_byte;
    self
  }

  /// Adds another delta into this one with saturating arithmetic.
  #[inline]
  pub fn add(&mut self, other: Self) {
    self.read_row_cnt = self.read_row_cnt.saturating_add(other.read_row_cnt);
    self.write_row_cnt = self.write_row_cnt.saturating_add(other.write_row_cnt);
    self.storage_byte_delta = self
      .storage_byte_delta
      .saturating_add(other.storage_byte_delta);
    self.read_byte = self.read_byte.saturating_add(other.read_byte);
    self.write_byte = self.write_byte.saturating_add(other.write_byte);
    self.lua_cpu_ns = self.lua_cpu_ns.saturating_add(other.lua_cpu_ns);
  }

  /// Whether every counter is zero.
  #[inline]
  #[must_use]
  pub const fn is_zero(self) -> bool {
    self.read_row_cnt == 0
      && self.write_row_cnt == 0
      && self.storage_byte_delta == 0
      && self.read_byte == 0
      && self.write_byte == 0
      && self.lua_cpu_ns == 0
  }
}

const _: () = assert!(size_of::<RawUsageDelta>() == 48);

/// Low-frequency metadata change emitted by catalog and org control-plane writes.
///
/// Metadata deltas are kept apart from high-frequency DML raw usage so the DML
/// hot path stays branch-free and allocation-free.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(C)]
pub struct MetaUsageDelta {
  /// Signed logical metadata byte change.
  pub meta_byte_delta: i64,
  /// Signed database descriptor count change.
  pub db_cnt_delta: i64,
  /// Signed table descriptor count change.
  pub table_cnt_delta: i64,
  /// Signed object descriptor count change.
  pub obj_cnt_delta: i64,
}

impl MetaUsageDelta {
  /// Builds one metadata delta from its four scalar counters.
  #[inline]
  #[must_use]
  pub const fn new(
    meta_byte_delta: i64,
    db_cnt_delta: i64,
    table_cnt_delta: i64,
    obj_cnt_delta: i64,
  ) -> Self {
    Self {
      meta_byte_delta,
      db_cnt_delta,
      table_cnt_delta,
      obj_cnt_delta,
    }
  }

  /// Adds another metadata delta with saturating arithmetic.
  #[inline]
  pub fn add(&mut self, other: Self) {
    self.meta_byte_delta = self.meta_byte_delta.saturating_add(other.meta_byte_delta);
    self.db_cnt_delta = self.db_cnt_delta.saturating_add(other.db_cnt_delta);
    self.table_cnt_delta = self.table_cnt_delta.saturating_add(other.table_cnt_delta);
    self.obj_cnt_delta = self.obj_cnt_delta.saturating_add(other.obj_cnt_delta);
  }

  /// Whether every counter is zero.
  #[inline]
  #[must_use]
  pub const fn is_zero(self) -> bool {
    self.meta_byte_delta == 0
      && self.db_cnt_delta == 0
      && self.table_cnt_delta == 0
      && self.obj_cnt_delta == 0
  }
}

const _: () = assert!(size_of::<MetaUsageDelta>() == 32);

/// One committed metadata delta attributed to its owning org and database.
pub type MetaUsageEntry = (OrgId, DatabaseId, MetaUsageDelta);

/// Explicit buffer of committed metadata deltas shared by writers and their owner.
///
/// Catalog, org, DDL and analyze paths record into the context they were
/// constructed with, and the engine core drains it at usage flush time. Clones
/// share the same buffer, so a writer can hand a context to a transient helper
/// without transferring ownership.
#[derive(Debug, Clone, Default)]
pub struct MetaUsageCtx {
  pending: Rc<RefCell<Vec<MetaUsageEntry>>>,
}

impl MetaUsageCtx {
  /// Creates an empty metadata usage context.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Appends one committed metadata delta, skipping zero deltas.
  pub fn record(&self, org_id: OrgId, db_id: DatabaseId, delta: MetaUsageDelta) {
    if delta.is_zero() {
      return;
    }
    self.pending.borrow_mut().push((org_id, db_id, delta));
  }

  /// Whether no metadata delta is pending.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.pending.borrow().is_empty()
  }

  /// Takes every pending metadata delta in commit order.
  #[must_use]
  pub fn take(&self) -> Vec<MetaUsageEntry> {
    let mut pending = self.pending.borrow_mut();
    take(&mut *pending)
  }
}
