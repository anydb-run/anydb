//! Dispatch ordering policy of a selector.

/// Consecutive sweeps the previous winner may win before the rotation is forced.
///
/// Every extra retry saves `total - 1` claim attempts on a fan-in whose one busy
/// channel is refilled by its own producer, and costs at most one delayed sweep
/// for the other ready channels.
const SKEW_MAX: u8 = 2;

/// Dispatch ordering policy when multiple selected channels are ready simultaneously.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SelectMode {
  /// Round-robin scanning advancing past the last winning slot, retrying the
  /// previous winner first up to `SKEW_MAX` times, so a fan-in with one busy
  /// channel does not spend a full sweep on empty slots per item. A ready slot
  /// is still served within `SKEW_MAX + 2` sweeps, so no channel starves.
  #[default]
  Rr,
  /// Pseudo-random starting index preventing producer skew starvation.
  Rand,
  /// Always checks channels in lowest-slot-index priority order.
  Bias,
}

impl SelectMode {
  /// Longest run of previous-winner retries before the rotation is forced.
  ///
  /// The forced rotation serves [`SelectMode::Rr`]'s fairness bound. `Bias`
  /// promises lowest-slot priority and never rotates away from it, so forcing a
  /// rotation there only rescans the empty prefix the hint just skipped: on the
  /// four-channel scene that costs 0.5 extra slot probes per message.
  #[inline]
  pub(super) const fn skew_cap(self) -> u8 {
    match self {
      Self::Bias => u8::MAX,
      Self::Rr | Self::Rand => SKEW_MAX,
    }
  }
}
