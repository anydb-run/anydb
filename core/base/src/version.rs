//! TiKV PD Timestamp Oracle (TSO) primitives.
//!
//! Each TiKV TSO packs a 46-bit physical millisecond wall clock in the upper
//! bits and an 18-bit logical counter in the lower bits into one big-endian
//! sortable `u64`.

use core::{fmt, mem::size_of};

use crate::error::{Error, Result};

/// Byte length of an encoded TiKV [`Tso`].
pub(crate) const TSO_LEN: usize = size_of::<u64>();

/// Number of low-order bits allocated to the logical counter inside a [`Tso`].
pub const TSO_LOGICAL_BIT: u32 = 18;

/// Bitmask extracting the 18-bit logical counter from a [`Tso`].
pub(crate) const TSO_LOGICAL_MASK: u64 = (1_u64 << TSO_LOGICAL_BIT) - 1;

/// Physical-millisecond part of one raw TiKV TSO.
#[inline]
pub const fn tso_physical_ms(raw: u64) -> u64 {
  raw >> TSO_LOGICAL_BIT
}

/// Monotonic 64-bit TiKV Timestamp Oracle (TSO) assigned by PD.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct Tso(pub u64);

impl Tso {
  /// Sentinel TSO before any transaction commits.
  pub const ZERO: Self = Self(0);

  /// Wraps a raw 64-bit TSO integer.
  #[inline]
  pub const fn new(raw: u64) -> Self {
    Self(raw)
  }

  /// Composes a TSO from physical milliseconds and an 18-bit logical counter.
  #[inline]
  pub const fn compose(physical_ms: u64, logical: u64) -> Result<Self> {
    if logical > TSO_LOGICAL_MASK {
      return Err(Error::Tso("logical component exceeds 18 bits"));
    }
    if physical_ms > (u64::MAX >> TSO_LOGICAL_BIT) {
      return Err(Error::Tso("physical component overflows 46 bits"));
    }
    Ok(Self((physical_ms << TSO_LOGICAL_BIT) | logical))
  }

  /// Returns the raw 64-bit TSO value.
  #[inline]
  pub const fn get(self) -> u64 {
    self.0
  }

  /// Returns the physical-millisecond component of this TSO.
  #[inline]
  pub const fn physical_ms(self) -> u64 {
    tso_physical_ms(self.0)
  }

  /// Encodes the TSO in big-endian byte order.
  #[inline]
  pub const fn to_be_bytes(self) -> [u8; TSO_LEN] {
    self.0.to_be_bytes()
  }

  /// Decodes a TSO from an 8-byte big-endian slice.
  pub fn from_be_bytes(raw: &[u8]) -> Result<Self> {
    let arr: [u8; TSO_LEN] = raw
      .try_into()
      .map_err(|_| Error::Tso("tso must be 8 bytes"))?;
    Ok(Self(u64::from_be_bytes(arr)))
  }
}

impl fmt::Display for Tso {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.0, f)
  }
}

impl From<u64> for Tso {
  #[inline]
  fn from(raw: u64) -> Self {
    Self(raw)
  }
}

impl From<Tso> for u64 {
  #[inline]
  fn from(tso: Tso) -> Self {
    tso.0
  }
}
