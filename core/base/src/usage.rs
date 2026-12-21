//! Scalar raw usage delta crossing engine workers and the Infra collector.

use core::mem::size_of;

/// Three-dimensional raw billing delta emitted by any engine worker core.
///
/// The value is a plain scalar triple so hot paths accumulate it without heap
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
}

impl RawUsageDelta {
  /// Builds one raw usage delta from its three counters.
  #[inline]
  #[must_use]
  pub const fn new(read_row_cnt: u64, write_row_cnt: u64, storage_byte_delta: i64) -> Self {
    Self {
      read_row_cnt,
      write_row_cnt,
      storage_byte_delta,
    }
  }

  /// Adds another delta into this one with saturating arithmetic.
  #[inline]
  pub fn add(&mut self, other: Self) {
    self.read_row_cnt = self.read_row_cnt.saturating_add(other.read_row_cnt);
    self.write_row_cnt = self.write_row_cnt.saturating_add(other.write_row_cnt);
    self.storage_byte_delta = self
      .storage_byte_delta
      .saturating_add(other.storage_byte_delta);
  }

  /// Whether every counter is zero.
  #[inline]
  #[must_use]
  pub const fn is_zero(self) -> bool {
    self.read_row_cnt == 0 && self.write_row_cnt == 0 && self.storage_byte_delta == 0
  }
}

const _: () = assert!(size_of::<RawUsageDelta>() == 24);
