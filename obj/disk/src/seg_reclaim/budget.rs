//! Reclamation pass budget and cumulative statistics types for `ST1_12`.

/// Default relocation byte cap for urgent synchronous foreground reclamation.
const FOREGROUND_RECLAIM_MAX_BYTES: u64 = 4 * 1024 * 1024;
/// Default relocation item cap for urgent synchronous foreground reclamation.
const FOREGROUND_RECLAIM_MAX_ITEMS: usize = 1024;

/// Bounded execution budget for one segment reclamation pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReclaimBudget {
  /// Maximum total live frame bytes to relocate in one pass (`u64::MAX` for unbounded).
  pub max_relocate_bytes: u64,
  /// Maximum total live objects to relocate in one pass (`usize::MAX` for unbounded).
  pub max_relocate_items: usize,
  /// Maximum victim segments to process in one pass (`usize::MAX` for unbounded).
  pub max_victims: usize,
  /// Target free segment count to reach before stopping early (`0` = reclaim at least one).
  pub target_free_segs: usize,
  /// Whether to await active reader pins draining instead of skipping pinned victims.
  pub wait_for_pins: bool,
}

impl ReclaimBudget {
  const fn default_cfg() -> Self {
    Self {
      max_relocate_bytes: FOREGROUND_RECLAIM_MAX_BYTES,
      max_relocate_items: FOREGROUND_RECLAIM_MAX_ITEMS,
      max_victims: 4,
      target_free_segs: 1,
      wait_for_pins: false,
    }
  }

  /// Bounded urgent budget for foreground writes when zero free segments remain.
  #[must_use]
  pub const fn foreground_urgent() -> Self {
    Self {
      max_relocate_bytes: FOREGROUND_RECLAIM_MAX_BYTES,
      max_relocate_items: FOREGROUND_RECLAIM_MAX_ITEMS,
      max_victims: 1,
      target_free_segs: 1,
      wait_for_pins: false,
    }
  }

  /// Budget that reclaims at least one segment with unbounded per-segment evacuation work.
  #[must_use]
  pub const fn one_segment() -> Self {
    Self {
      max_relocate_bytes: u64::MAX,
      max_relocate_items: usize::MAX,
      max_victims: usize::MAX,
      target_free_segs: 1,
      wait_for_pins: false,
    }
  }
}

impl Default for ReclaimBudget {
  fn default() -> Self {
    Self::default_cfg()
  }
}

/// Cumulative counters emitted by one segment reclamation pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReclaimStats {
  /// Total segments transitioned to `Free` with incremented `seg_gen`.
  pub segments_reclaimed: usize,
  /// Dead segments reclaimed with zero live-object relocations.
  pub zero_copy_reclaimed: usize,
  /// Total live objects relocated out of victim segments.
  pub items_relocated: usize,
  /// Total frame bytes relocated out of victim segments.
  pub bytes_relocated: u64,
  /// Segments left in `Evacuating` because the per-pass budget was reached.
  pub partial_evacuations: usize,
  /// Candidate segments skipped because active reader pins remained `> 0`.
  pub pinned_skips: usize,
}
