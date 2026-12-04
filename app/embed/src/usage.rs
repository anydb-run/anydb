//! Billing usage handoff between a SQL worker and the Infra core.

use core::mem::size_of;

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId, UsageSlice};

/// One worker's billing slice, moved as a plain `Copy` value through
/// `hio::chan` so the hot path never allocates on the way to the Infra core.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(C)]
pub struct UsageFlushMsg {
  /// Node that observed the usage.
  pub node_id: u32,
  /// Engine discriminant that emitted the slice.
  pub engine_tag: u8,
  /// Tenant owning the usage.
  pub tenant_id: u64,
  /// Database owning the usage.
  pub db_id: u64,
  /// Authenticated role identifier.
  pub role_id: u64,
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

impl From<UsageFlushMsg> for UsageSlice {
  fn from(msg: UsageFlushMsg) -> Self {
    let engine = EngineKind::from_tag(msg.engine_tag).unwrap_or(EngineKind::Pg);
    let mut slice = UsageSlice::new(
      engine,
      msg.node_id,
      TenantId::new(msg.tenant_id),
      DatabaseId::new(msg.db_id),
      RoleId::new(msg.role_id),
    );
    slice.sql_cpu_us = msg.sql_cpu_us;
    slice.tikv_cpu_us = msg.tikv_cpu_us;
    slice.read_op_cnt = msg.processed_key_cnt;
    slice.processed_byte_cnt = msg.processed_byte_cnt;
    slice.write_byte_cnt = msg.write_byte_cnt;
    slice.window_start_ms = msg.window_start_ms;
    slice
  }
}

// The flush message crosses a core boundary through an `hio::chan` ring, so its
// layout must stay fixed and trivially copyable.
const _: () = assert!(size_of::<UsageFlushMsg>() == 88);
