//! Chaos configuration and counters for extended `openos` mock contracts.

/// Upper bound of percentage parameters.
const PCT_MAX: u8 = 100;
/// Default maximum transferable handles retained simultaneously across UDS pipes.
const DEFAULT_HANDLE_QUOTA_CAP: usize = 64;
/// Default largest prefix exposed by an injected short vector transfer.
const DEFAULT_VEC_SHORT_MAX_LEN: usize = 64;

/// Direction of one vector file transfer subject to fault injection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VecDir {
  /// Scatter read from a file.
  Read,
  /// Gather write to a file.
  Write,
}

const fn clamp_pct(val: u8) -> u8 {
  if val > PCT_MAX { PCT_MAX } else { val }
}

/// Fault-injection rates for [`hio_trait::WatchDriver`], [`hio_trait::FsExtDriver`] and [`hio_trait::UdsHandlePassDriver`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtChaosCfg {
  /// Percentage of `dir_watch_next` drains that trigger queue overflow.
  pub watch_overflow_pct: u8,
  /// Percentage of `dir_watch_next` drains that reorder pending events.
  pub watch_reorder_pct: u8,
  /// Percentage of `file_try_lock_range` calls that inject a transient conflict.
  pub lock_conflict_pct: u8,
  /// Maximum simultaneously queued passable handles before returning `OutOfMemory`.
  pub handle_quota_cap: usize,
  /// Percentage of `uds_recv_with_handle` calls that simulate `MSG_CTRUNC` truncation.
  pub cmsg_trunc_pct: u8,
  /// Percentage of vector file reads that return a short prefix.
  pub vec_short_read_pct: u8,
  /// Percentage of vector file writes that persist a short prefix.
  pub vec_short_write_pct: u8,
  /// Percentage of vector file writes torn by a simulated power loss.
  pub torn_write_pct: u8,
  /// Largest prefix, in bytes, exposed by one injected short vector transfer.
  pub vec_short_max_len: usize,
}

impl ExtChaosCfg {
  /// Calm configuration with zero faults and default handle quota cap (`64`).
  #[inline]
  pub const fn new() -> Self {
    Self {
      watch_overflow_pct: 0,
      watch_reorder_pct: 0,
      lock_conflict_pct: 0,
      handle_quota_cap: DEFAULT_HANDLE_QUOTA_CAP,
      cmsg_trunc_pct: 0,
      vec_short_read_pct: 0,
      vec_short_write_pct: 0,
      torn_write_pct: 0,
      vec_short_max_len: DEFAULT_VEC_SHORT_MAX_LEN,
    }
  }

  /// Sets directory watch overflow fault rate.
  #[inline]
  pub const fn with_watch_overflow_pct(mut self, val: u8) -> Self {
    self.watch_overflow_pct = clamp_pct(val);
    self
  }

  /// Sets directory watch event reorder rate.
  #[inline]
  pub const fn with_watch_reorder_pct(mut self, val: u8) -> Self {
    self.watch_reorder_pct = clamp_pct(val);
    self
  }

  /// Sets maximum simultaneously live passed handles across UDS endpoints.
  #[inline]
  pub const fn with_handle_quota_cap(mut self, cap: usize) -> Self {
    self.handle_quota_cap = cap;
    self
  }

  /// Sets `MSG_CTRUNC` control message truncation fault rate.
  #[inline]
  pub const fn with_cmsg_trunc_pct(mut self, val: u8) -> Self {
    self.cmsg_trunc_pct = clamp_pct(val);
    self
  }

  /// Sets the short vector read rate.
  #[inline]
  pub const fn with_vec_short_read_pct(mut self, val: u8) -> Self {
    self.vec_short_read_pct = clamp_pct(val);
    self
  }

  /// Sets the short vector write rate.
  #[inline]
  pub const fn with_vec_short_write_pct(mut self, val: u8) -> Self {
    self.vec_short_write_pct = clamp_pct(val);
    self
  }

  /// Sets the torn vector write rate caused by a simulated power loss.
  #[inline]
  pub const fn with_torn_write_pct(mut self, val: u8) -> Self {
    self.torn_write_pct = clamp_pct(val);
    self
  }

  /// Sets the largest prefix of one injected short vector transfer.
  #[inline]
  pub const fn with_vec_short_max_len(mut self, val: usize) -> Self {
    self.vec_short_max_len = val;
    self
  }
}

impl Default for ExtChaosCfg {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Telemetry counters recorded for extended `openos` mock fault paths.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExtChaosStat {
  /// Total `DirEventKind::Overflow` events emitted.
  pub watch_overflow_cnt: u64,
  /// Total lock acquisitions rejected due to contention or chaos injection.
  pub lock_conflict_cnt: u64,
  /// Total `MSG_CTRUNC` control message truncation faults injected.
  pub cmsg_trunc_cnt: u64,
  /// Number of passed handles currently queued inside mock UDS pipes.
  pub active_pass_handle_cnt: usize,
  /// Vector file reads truncated to a short prefix.
  pub vec_short_read_cnt: u64,
  /// Vector file writes truncated to a short prefix.
  pub vec_short_write_cnt: u64,
  /// Vector file writes torn by a simulated power loss.
  pub torn_write_cnt: u64,
}
