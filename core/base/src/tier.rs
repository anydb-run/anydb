//! Storage tier and write policy shared by the catalog, store and planner.
//!
//! The hot path pays nothing for the seam: [`TierPolicy`] is `Copy`, its hot
//! default is a compile-time constant, and every check is a single `const fn`
//! comparison. A deployment that never enables the cold tier keeps
//! [`TierPolicy::HOT_ONLY`] on every table and never branches into the cold
//! read path.

use crate::{StorageEpoch, Tso};

/// Physical placement of one table's rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum StorageTier {
  /// Rows live only in TiKV.
  #[default]
  Hot = 0,
  /// Rows are split between TiKV and archived cold segments.
  Hybrid = 1,
  /// Rows below the cold watermark live in archived cold segments.
  Cold = 2,
}

impl StorageTier {
  /// Raw discriminant stored in the catalog trailer.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }

  /// Decodes a raw discriminant.
  #[inline]
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::Hot),
      1 => Some(Self::Hybrid),
      2 => Some(Self::Cold),
      _ => None,
    }
  }
}

/// Write policy enforced at the table-store entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum TierWritePolicy {
  /// Ordinary reads and writes.
  #[default]
  ReadWrite = 0,
  /// New rows may be appended, existing rows cannot change.
  AppendOnly = 1,
  /// Every write is rejected with `25006`.
  ReadOnly = 2,
}

impl TierWritePolicy {
  /// Raw discriminant stored in the catalog trailer.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }

  /// Decodes a raw discriminant.
  #[inline]
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::ReadWrite),
      1 => Some(Self::AppendOnly),
      2 => Some(Self::ReadOnly),
      _ => None,
    }
  }
}

/// Placement and write policy of one table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TierPolicy {
  /// Physical placement.
  pub tier: StorageTier,
  /// Writes admitted by the table store.
  pub write_policy: TierWritePolicy,
  /// Idle seconds after which rows may move to the cold tier.
  pub cold_after_sec: u64,
  /// TiKV timestamp separating hot rows from archived rows.
  pub cold_watermark_ts: Tso,
  /// Storage generation of the current cold manifest.
  pub cold_epoch: StorageEpoch,
}

impl Default for TierPolicy {
  #[inline]
  fn default() -> Self {
    Self::HOT_ONLY
  }
}

impl TierPolicy {
  /// Every row stays hot and writable; the only policy a hot-only build uses.
  pub const HOT_ONLY: Self = Self {
    tier: StorageTier::Hot,
    write_policy: TierWritePolicy::ReadWrite,
    cold_after_sec: 0,
    cold_watermark_ts: Tso::ZERO,
    cold_epoch: StorageEpoch::FIRST,
  };

  /// Whether the table lives entirely in TiKV.
  #[inline]
  pub const fn is_hot_only(self) -> bool {
    matches!(self.tier, StorageTier::Hot)
  }

  /// Whether the table store admits a write.
  ///
  /// A cold table is read-only regardless of its nominal policy, and an
  /// explicit [`TierWritePolicy::ReadOnly`] wins on every tier.
  #[inline]
  pub const fn allows_write(self) -> bool {
    !matches!(self.tier, StorageTier::Cold)
      && !matches!(self.write_policy, TierWritePolicy::ReadOnly)
  }
}
