//! Fixed-size multi-engine billing usage slice crossed via `hio::chan`.

use core::mem::size_of;

use crate::{
  engine::EngineKind,
  id::{DatabaseId, RoleId, TenantId},
};

/// Bit of [`UsageSlice::flag`] marking non-billable internal accounting.
pub const FLAG_INTERNAL: u8 = 1;

/// Per-tenant, per-database, per-role billing delta emitted by any engine worker core.
///
/// Kept `Copy` and fixed-size so hot paths accumulate metrics without heap
/// allocation and hand slices across cores through `hio::chan` rings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(C)]
pub struct UsageSlice {
  engine_tag: u8,
  flag: u8,
  pad: [u8; 6],
  /// Cluster node identifier.
  pub node_id: u64,
  /// Tenant identifier (`u64`).
  pub tenant_id: u64,
  /// Database identifier (`u64`) inside the target engine.
  pub db_id: u64,
  /// Authenticated role or ACL user identifier (`u64`).
  pub role_id: u64,
  /// Worker core CPU time in microseconds.
  pub sql_cpu_us: u64,
  /// TiKV storage/coprocessor CPU time in microseconds.
  pub tikv_cpu_us: u64,
  /// Logical read RPC or KV lookup count.
  pub read_op_cnt: u64,
  /// Logical write/mutation count.
  pub write_op_cnt: u64,
  /// Bytes scanned or read from storage.
  pub processed_byte_cnt: u64,
  /// Bytes written to storage.
  pub write_byte_cnt: u64,
  /// Wire bytes exchanged with the client.
  pub net_byte_cnt: u64,
  /// Net change in logical user storage bytes.
  pub logical_byte_delta: i64,
  /// Aggregation window start timestamp in Unix milliseconds.
  pub window_start_ms: u64,
}

impl UsageSlice {
  /// Creates a zeroed billing slice scoped to an engine, tenant, database and role.
  #[inline]
  #[must_use]
  pub const fn new(
    engine: EngineKind,
    node_id: u64,
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
  ) -> Self {
    Self {
      engine_tag: engine as u8,
      flag: 0,
      pad: [0; 6],
      node_id,
      tenant_id: tenant_id.get(),
      db_id: db_id.get(),
      role_id: role_id.get(),
      sql_cpu_us: 0,
      tikv_cpu_us: 0,
      read_op_cnt: 0,
      write_op_cnt: 0,
      processed_byte_cnt: 0,
      write_byte_cnt: 0,
      net_byte_cnt: 0,
      logical_byte_delta: 0,
      window_start_ms: 0,
    }
  }

  /// Engine that emitted this billing slice.
  #[inline]
  #[must_use]
  pub const fn engine(&self) -> Option<EngineKind> {
    EngineKind::from_tag(self.engine_tag)
  }

  /// Marks this slice as non-billable internal accounting.
  #[inline]
  #[must_use]
  pub const fn with_internal(mut self, internal: bool) -> Self {
    if internal {
      self.flag |= FLAG_INTERNAL;
    } else {
      self.flag &= !FLAG_INTERNAL;
    }
    self
  }

  /// Whether this slice tracks internal, non-billable work.
  #[inline]
  #[must_use]
  pub const fn is_internal(&self) -> bool {
    self.flag & FLAG_INTERNAL != 0
  }

  /// Whether no billable resource counter was touched.
  #[inline]
  #[must_use]
  pub const fn is_zero(&self) -> bool {
    self.sql_cpu_us == 0
      && self.tikv_cpu_us == 0
      && self.read_op_cnt == 0
      && self.write_op_cnt == 0
      && self.processed_byte_cnt == 0
      && self.write_byte_cnt == 0
      && self.net_byte_cnt == 0
      && self.logical_byte_delta == 0
  }

  /// Folds another slice matching the same bucket into `self`.
  #[inline]
  pub fn merge(&mut self, other: Self) {
    self.sql_cpu_us = self.sql_cpu_us.saturating_add(other.sql_cpu_us);
    self.tikv_cpu_us = self.tikv_cpu_us.saturating_add(other.tikv_cpu_us);
    self.read_op_cnt = self.read_op_cnt.saturating_add(other.read_op_cnt);
    self.write_op_cnt = self.write_op_cnt.saturating_add(other.write_op_cnt);
    self.processed_byte_cnt = self
      .processed_byte_cnt
      .saturating_add(other.processed_byte_cnt);
    self.write_byte_cnt = self.write_byte_cnt.saturating_add(other.write_byte_cnt);
    self.net_byte_cnt = self.net_byte_cnt.saturating_add(other.net_byte_cnt);
    self.logical_byte_delta = self
      .logical_byte_delta
      .saturating_add(other.logical_byte_delta);
  }
}

const _: () = assert!(size_of::<UsageSlice>() == 112);
