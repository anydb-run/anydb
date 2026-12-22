//! Lightweight open identifiers and engine masks.

use core::{
  fmt,
  num::NonZeroU64,
  ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign, BitXor, BitXorAssign, Not},
};

/// Identifier of one tenant container; root tenant is always `1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct TenantId(NonZeroU64);

impl TenantId {
  /// Root tenant identifier.
  pub const ROOT: Self = Self(NonZeroU64::MIN);

  /// Wraps a non-zero identifier.
  #[inline]
  pub const fn new(raw: u64) -> Option<Self> {
    match NonZeroU64::new(raw) {
      Some(id) => Some(Self(id)),
      None => None,
    }
  }

  /// Wraps an already checked non-zero identifier.
  #[inline]
  pub const fn from_nonzero(raw: NonZeroU64) -> Self {
    Self(raw)
  }

  /// Returns the raw identifier.
  #[inline]
  pub const fn get(self) -> u64 {
    self.0.get()
  }

  /// Returns the non-zero identifier.
  #[inline]
  pub const fn nonzero(self) -> NonZeroU64 {
    self.0
  }

  /// Whether this is the root tenant.
  #[inline]
  pub const fn is_root(self) -> bool {
    self.0.get() == Self::ROOT.0.get()
  }
}

impl Default for TenantId {
  #[inline]
  fn default() -> Self {
    Self::ROOT
  }
}

impl fmt::Display for TenantId {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.0.get(), f)
  }
}

macro_rules! define_id {
  ($name:ident, $doc:literal) => {
    #[doc = $doc]
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    #[repr(transparent)]
    pub struct $name(NonZeroU64);

    impl $name {
      /// Wraps a non-zero identifier.
      #[inline]
      pub const fn new(raw: u64) -> Option<Self> {
        match NonZeroU64::new(raw) {
          Some(id) => Some(Self(id)),
          None => None,
        }
      }

      /// Wraps an already checked non-zero identifier.
      #[inline]
      pub const fn from_nonzero(raw: NonZeroU64) -> Self {
        Self(raw)
      }

      /// Returns the raw identifier.
      #[inline]
      pub const fn get(self) -> u64 {
        self.0.get()
      }

      /// Returns the non-zero identifier.
      #[inline]
      pub const fn nonzero(self) -> NonZeroU64 {
        self.0
      }
    }

    impl fmt::Display for $name {
      fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0.get(), f)
      }
    }
  };
}

define_id!(
  PrincipalId,
  "Stable tenant-local login principal identifier."
);
define_id!(
  ResourceId,
  "Global logical resource identifier, also the S3 bucket id."
);
define_id!(
  CredentialId,
  "Stable identifier of one protocol credential binding."
);

/// Open engine identifier.
///
/// Built-in engines occupy `0..32`; third-party engines may use any value `>= 32`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct EngineId(u16);

impl EngineId {
  /// PostgreSQL engine.
  pub const PG: Self = Self(0);
  /// MariaDB engine.
  pub const MARIADB: Self = Self(1);
  /// Oracle engine.
  pub const ORACLE: Self = Self(2);
  /// Valkey engine.
  pub const VALKEY: Self = Self(3);
  /// S3 object storage engine.
  pub const S3: Self = Self(4);
  /// Worker engine.
  pub const WORKER: Self = Self(5);
  /// Internal control plane engine.
  pub const SYS: Self = Self(6);
  /// Cron scheduler engine.
  pub const CRON: Self = Self(7);
  /// Authoritative DNS engine.
  pub const DNS: Self = Self(8);
  /// Cloud mail engine.
  pub const MAIL: Self = Self(9);

  /// Wraps a raw engine identifier.
  #[inline]
  pub const fn new(raw: u16) -> Self {
    Self(raw)
  }

  /// Returns the raw engine identifier.
  #[inline]
  pub const fn get(self) -> u16 {
    self.0
  }
}

impl Default for EngineId {
  #[inline]
  fn default() -> Self {
    Self::PG
  }
}

impl fmt::Display for EngineId {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.0, f)
  }
}

/// Bit set of engines addressed by tenant gates and trigger rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct EngineMask(u64);

impl EngineMask {
  /// Empty mask.
  pub const EMPTY: Self = Self(0);
  /// Every bit set.
  pub const ALL: Self = Self(u64::MAX);

  /// Builds one-bit mask for `engine`, returning `None` for ids outside `0..64`.
  #[inline]
  pub const fn one(engine: EngineId) -> Option<Self> {
    if engine.get() >= 64 {
      None
    } else {
      Some(Self(1u64 << engine.get()))
    }
  }

  /// Builds a mask from raw bits.
  #[inline]
  pub const fn from_raw(raw: u64) -> Self {
    Self(raw)
  }

  /// Returns raw bits.
  #[inline]
  pub const fn raw(self) -> u64 {
    self.0
  }

  /// Whether `engine` is included.
  #[inline]
  pub const fn contains(self, engine: EngineId) -> bool {
    match Self::one(engine) {
      Some(bit) => self.0 & bit.0 != 0,
      None => false,
    }
  }

  /// Inserts `engine` when it fits the mask.
  #[inline]
  pub fn insert(&mut self, engine: EngineId) {
    if let Some(bit) = Self::one(engine) {
      self.0 |= bit.0;
    }
  }

  /// Removes `engine` when it fits the mask.
  #[inline]
  pub fn remove(&mut self, engine: EngineId) {
    if let Some(bit) = Self::one(engine) {
      self.0 &= !bit.0;
    }
  }

  /// Whether no bit is set.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Union of two masks.
  #[inline]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Intersection of two masks.
  #[inline]
  pub const fn intersect(self, other: Self) -> Self {
    Self(self.0 & other.0)
  }
}

impl Default for EngineMask {
  #[inline]
  fn default() -> Self {
    Self::ALL
  }
}

impl BitAnd for EngineMask {
  type Output = Self;

  #[inline]
  fn bitand(self, rhs: Self) -> Self::Output {
    Self(self.0 & rhs.0)
  }
}

impl BitAndAssign for EngineMask {
  #[inline]
  fn bitand_assign(&mut self, rhs: Self) {
    self.0 &= rhs.0;
  }
}

impl BitOr for EngineMask {
  type Output = Self;

  #[inline]
  fn bitor(self, rhs: Self) -> Self::Output {
    Self(self.0 | rhs.0)
  }
}

impl BitOrAssign for EngineMask {
  #[inline]
  fn bitor_assign(&mut self, rhs: Self) {
    self.0 |= rhs.0;
  }
}

impl BitXor for EngineMask {
  type Output = Self;

  #[inline]
  fn bitxor(self, rhs: Self) -> Self::Output {
    Self(self.0 ^ rhs.0)
  }
}

impl BitXorAssign for EngineMask {
  #[inline]
  fn bitxor_assign(&mut self, rhs: Self) {
    self.0 ^= rhs.0;
  }
}

impl Not for EngineMask {
  type Output = Self;

  #[inline]
  fn not(self) -> Self::Output {
    Self(!self.0)
  }
}
