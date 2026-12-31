//! Cross-platform user-space I/O priority class definitions.

use core::num::NonZeroU32;

use hio_trait::DEFAULT_IO_SHARE;

/// Maximum number of I/O scheduling classes registered per core.
pub const MAX_IO_CLASS: usize = 8;

/// Identifier of an I/O priority class within `0..MAX_IO_CLASS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IoClass(u8);

impl IoClass {
  /// Foreground low-latency random reads and point lookups.
  pub const LATENCY: Self = Self(0);
  /// Sequential WAL writes and memtable streaming flushes.
  pub const STREAMING: Self = Self(1);
  /// Background compaction reads/writes and cold maintenance.
  pub const BACKGROUND: Self = Self(2);

  /// Returns the zero-based raw class identifier.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self.0
  }

  /// Returns the zero-based table index.
  #[inline]
  pub const fn index(self) -> usize {
    self.0 as usize
  }
}

/// Direction of a scheduled disk I/O operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoOpKind {
  /// Positional or vectored read.
  Read,
  /// Positional or vectored write or durability flush.
  Write,
}

/// Per-class scheduler weighting and asymmetric read/write cost parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IoClassCfg {
  /// Relative fair share.
  pub share: NonZeroU32,
  /// Fixed baseline IOPS cost added per request regardless of byte length.
  pub base_cost: u64,
  /// Per-byte unit cost multiplier for reads.
  pub read_unit: u64,
  /// Per-byte unit cost multiplier for writes (typically higher than reads).
  pub write_unit: u64,
}

impl IoClassCfg {
  /// Creates a configuration with explicit share and asymmetric read/write byte multipliers.
  #[inline]
  pub const fn new(share: NonZeroU32, base_cost: u64, read_unit: u64, write_unit: u64) -> Self {
    Self {
      share,
      base_cost,
      read_unit,
      write_unit,
    }
  }

  /// Computes request cost units for `kind` transferring `byte_cnt` bytes.
  #[inline]
  pub(crate) const fn request_cost(&self, kind: IoOpKind, byte_cnt: usize) -> u64 {
    let unit = match kind {
      IoOpKind::Read => self.read_unit,
      IoOpKind::Write => self.write_unit,
    };
    self
      .base_cost
      .saturating_add((byte_cnt as u64).saturating_mul(unit))
  }
}

/// Fair share of the latency class.
const LATENCY_SHARE: NonZeroU32 = NonZeroU32::MIN.saturating_add(DEFAULT_IO_SHARE - 1);
/// Fair share of the streaming class.
const STREAMING_SHARE: NonZeroU32 = NonZeroU32::MIN.saturating_add(399);
/// Fair share of the background class.
const BACKGROUND_SHARE: NonZeroU32 = NonZeroU32::MIN.saturating_add(99);

/// Default weighting and asymmetric byte costs of the latency class.
pub(super) const LATENCY_CFG: IoClassCfg = IoClassCfg::new(LATENCY_SHARE, 4096, 1, 2);
/// Default weighting and asymmetric byte costs of the streaming class.
pub(super) const STREAMING_CFG: IoClassCfg = IoClassCfg::new(STREAMING_SHARE, 4096, 1, 2);
/// Default weighting and asymmetric byte costs of the background class.
pub(super) const BACKGROUND_CFG: IoClassCfg = IoClassCfg::new(BACKGROUND_SHARE, 4096, 2, 4);
