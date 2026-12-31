//! Deterministic fault injection configuration, engine and counters.

use core::num::NonZeroU32;

use fastrand::Rng;
use hio_trait::{ErrorKind, IoError};

use crate::clock::NS_PER_MS;

/// Raw code carried by an injected managed-buffer exhaustion.
///
/// 105 is Linux `ENOBUFS`, reused here as a private marker: an [`IoError`]
/// keeps the marker without allocating, and no real mock failure carries a raw
/// code, so `is_enobufs` cannot match anything else.
pub(crate) const MOCK_ENOBUFS_CODE: i32 = 105;

/// Builds an injected managed-buffer exhaustion without allocating.
pub(crate) const fn enobufs() -> IoError {
  IoError::from_os(ErrorKind::OutOfMemory, MOCK_ENOBUFS_CODE)
}

/// Upper bound of the percentage fields.
const PCT_MAX: u8 = 100;

/// Default high-water mark of one stream pipe direction, in bytes.
///
/// A real TCP send window is of this order, so a write past the mark is cut
/// to the room left and reports a short count instead of growing the ring
/// without bound. Only a completely full pipe reports `WouldBlock`, which the
/// driver absorbs as a retry tick.
pub(crate) const PIPE_CAP: usize = 1024 * 1024;

/// Clamps a percentage to [`PCT_MAX`] in a constant context.
const fn clamp_pct(val: u8) -> u8 {
  if val > PCT_MAX { PCT_MAX } else { val }
}

/// Fault rates of the deterministic chaos engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChaosCfg {
  /// Seed of the reproducible random stream.
  pub seed: u64,
  /// Percentage of completions delivered out of submission order.
  pub reorder_pct: u8,
  /// Percentage of transfers truncated to a shorter length.
  pub short_io_pct: u8,
  /// Largest short length, in bytes.
  pub short_max_len: usize,
  /// Percentage of managed buffer allocations that fail with `ENOBUFS`.
  pub enobufs_pct: u8,
  /// Largest simulated delay, in ticks, before a zero-copy notification.
  ///
  /// Non-zero so the notification is always delivered after at least one tick,
  /// and the sampling range can never be empty.
  pub zc_notif_delay_max: NonZeroU32,
  /// Percentage of operations that leave a late stale completion behind.
  pub stale_cqe_pct: u8,
  /// Run one idle page reclamation every this many ticks; zero disables it.
  pub reclaim_every_tick: u32,
  /// High-water mark of one stream pipe direction, in bytes.
  ///
  /// A stream write past the mark is cut to the available room and returns a
  /// short count; only a full pipe reports `WouldBlock`.
  pub pipe_cap: usize,
}

impl ChaosCfg {
  /// A calm configuration: no fault is injected.
  #[inline]
  pub const fn new(seed: u64) -> Self {
    Self {
      seed,
      reorder_pct: 0,
      short_io_pct: 0,
      short_max_len: 1,
      enobufs_pct: 0,
      zc_notif_delay_max: NonZeroU32::MIN,
      stale_cqe_pct: 0,
      reclaim_every_tick: 0,
      pipe_cap: PIPE_CAP,
    }
  }

  /// A high-rate deterministic stress configuration.
  #[inline]
  pub const fn stress(seed: u64) -> Self {
    Self {
      seed,
      reorder_pct: 40,
      short_io_pct: 35,
      short_max_len: 64,
      enobufs_pct: 15,
      zc_notif_delay_max: NonZeroU32::MIN.saturating_add(2),
      stale_cqe_pct: 30,
      reclaim_every_tick: 16,
      pipe_cap: PIPE_CAP,
    }
  }

  /// Sets the reorder percentage.
  #[inline]
  pub const fn with_reorder_pct(mut self, val: u8) -> Self {
    self.reorder_pct = clamp_pct(val);
    self
  }

  /// Sets the short-transfer percentage.
  #[inline]
  pub const fn with_short_io_pct(mut self, val: u8) -> Self {
    self.short_io_pct = clamp_pct(val);
    self
  }

  /// Sets the largest short-transfer length.
  #[inline]
  pub const fn with_short_max_len(mut self, val: usize) -> Self {
    self.short_max_len = val;
    self
  }

  /// Sets the `ENOBUFS` percentage.
  #[inline]
  pub const fn with_enobufs_pct(mut self, val: u8) -> Self {
    self.enobufs_pct = clamp_pct(val);
    self
  }

  /// Sets the largest zero-copy notification delay.
  #[inline]
  pub const fn with_zc_notif_delay_max(mut self, val: NonZeroU32) -> Self {
    self.zc_notif_delay_max = val;
    self
  }

  /// Sets the stale-completion percentage.
  #[inline]
  pub const fn with_stale_cqe_pct(mut self, val: u8) -> Self {
    self.stale_cqe_pct = clamp_pct(val);
    self
  }

  /// Sets the idle reclamation period in ticks.
  #[inline]
  pub const fn with_reclaim_every_tick(mut self, val: u32) -> Self {
    self.reclaim_every_tick = val;
    self
  }

  /// Sets the stream pipe high-water mark, in bytes.
  #[inline]
  pub const fn with_pipe_cap(mut self, val: usize) -> Self {
    self.pipe_cap = val;
    self
  }
}

impl Default for ChaosCfg {
  #[inline]
  fn default() -> Self {
    Self::new(0)
  }
}

/// Counters collected by the chaos engine.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChaosStat {
  /// Operations submitted to the in-flight list.
  pub submit_cnt: u64,
  /// Operations completed.
  pub complete_cnt: u64,
  /// Completions reordered.
  pub reorder_cnt: u64,
  /// Transfers truncated to a short length.
  pub short_io_cnt: u64,
  /// Injected managed-buffer exhaustion events.
  pub enobufs_cnt: u64,
  /// Zero-copy first completions carrying `MORE`.
  pub zc_more_cnt: u64,
  /// Zero-copy notification completions.
  pub zc_notif_cnt: u64,
  /// Futures dropped while an operation was still in flight.
  pub cancel_cnt: u64,
  /// Orphaned slots released by a completion.
  pub orphan_drop_cnt: u64,
  /// Stale completions injected.
  pub stale_cqe_injected_cnt: u64,
  /// Stale completions discarded after their slot was recycled.
  pub stale_cqe_ignored_cnt: u64,
  /// Idle pages returned to the allocator.
  pub reclaim_page_cnt: u64,
}

/// Reproducible fault-injection state.
pub(crate) struct ChaosEngine {
  pub(crate) cfg: ChaosCfg,
  pub(crate) rng: Rng,
  pub(crate) stat: ChaosStat,
}

impl ChaosEngine {
  /// Creates an engine with a stream seeded from `cfg.seed`.
  pub(crate) fn new(cfg: ChaosCfg) -> Self {
    Self {
      cfg,
      rng: Rng::with_seed(cfg.seed),
      stat: ChaosStat::default(),
    }
  }

  /// Rolls a percentage chance.
  #[inline]
  pub(crate) fn roll_pct(&mut self, pct: u8) -> bool {
    match pct {
      0 => false,
      PCT_MAX..=u8::MAX => true,
      _ => self.rng.u8(0..PCT_MAX) < pct,
    }
  }

  /// Picks an index below `len`, or zero when there is no choice.
  #[inline]
  pub(crate) fn pick_idx(&mut self, len: usize) -> usize {
    if len <= 1 { 0 } else { self.rng.usize(0..len) }
  }

  /// Picks a short length in `1..=max_len`.
  #[inline]
  pub(crate) fn short_len(&mut self, max_len: usize) -> usize {
    if max_len <= 1 {
      1
    } else {
      1 + self.rng.usize(0..max_len)
    }
  }

  /// Picks a zero-copy notification delay in ticks.
  #[inline]
  pub(crate) fn notif_delay(&mut self) -> u32 {
    1 + self.rng.u32(0..self.cfg.zc_notif_delay_max.get())
  }

  /// Picks a stale completion delay in the range one to three ticks.
  #[inline]
  pub(crate) fn stale_delay(&mut self) -> u64 {
    u64::from(1 + self.rng.u32(0..3)) * NS_PER_MS
  }
}

/// Reports whether `err` is an injected managed-buffer exhaustion.
pub fn is_enobufs(err: &IoError) -> bool {
  err.kind() == ErrorKind::OutOfMemory && err.raw_os_error() == Some(MOCK_ENOBUFS_CODE)
}
