//! Billing usage handoff between a SQL worker and the Infra core.

use core::mem::size_of;

/// One worker's billing slice, moved as a plain `Copy` value through
/// `hio::chan` so the hot path never allocates on the way to the Infra core.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(C)]
pub struct UsageFlushMsg {
  /// Node that observed the usage.
  pub node_id: u32,
  /// Tenant owning the usage.
  pub tenant_id: u64,
  /// Database owning the usage.
  pub db_id: u64,
  /// Monotonic SQL CPU microseconds.
  pub sql_cpu_us: u64,
  /// TiKV CPU microseconds attributed by `ExecDetailsV2`.
  pub tikv_cpu_us: u64,
  /// Keys scanned or written by TiKV.
  pub processed_key_cnt: u64,
  /// Bytes read from TiKV.
  pub processed_byte_cnt: u64,
  /// Bytes written to TiKV.
  pub write_byte_cnt: u64,
  /// Statement count folded into this slice.
  pub request_cnt: u64,
  /// Wall-clock start of the window, in milliseconds.
  pub window_start_ms: u64,
}

impl UsageFlushMsg {
  /// Whether the slice carries no billable work.
  #[inline]
  pub const fn is_zero(&self) -> bool {
    self.sql_cpu_us == 0
      && self.tikv_cpu_us == 0
      && self.processed_key_cnt == 0
      && self.processed_byte_cnt == 0
      && self.write_byte_cnt == 0
      && self.request_cnt == 0
  }

  /// Folds another slice of the same tenant and window into this one.
  pub fn merge(&mut self, other: Self) {
    self.sql_cpu_us = self.sql_cpu_us.saturating_add(other.sql_cpu_us);
    self.tikv_cpu_us = self.tikv_cpu_us.saturating_add(other.tikv_cpu_us);
    self.processed_key_cnt = self
      .processed_key_cnt
      .saturating_add(other.processed_key_cnt);
    self.processed_byte_cnt = self
      .processed_byte_cnt
      .saturating_add(other.processed_byte_cnt);
    self.write_byte_cnt = self.write_byte_cnt.saturating_add(other.write_byte_cnt);
    self.request_cnt = self.request_cnt.saturating_add(other.request_cnt);
  }
}

// The flush message crosses a core boundary through an `hio::chan` ring, so its
// layout must stay fixed and trivially copyable.
const _: () = assert!(size_of::<UsageFlushMsg>() == 80);
