//! Logical Timestamp Oracle (TSO) primitives.
//!
//! Each TSO packs a 46-bit physical millisecond wall clock in the upper
//! bits and an 18-bit logical counter in the lower bits into one big-endian
//! sortable `u64`.

use core::{fmt, mem::size_of};

use anydb_spi_type::{HlcTs, compose_tso_raw};
pub use anydb_spi_type::{TSO_LOGICAL_BIT, TSO_LOGICAL_MASK, tso_physical_ms, tso_to_hlc_u64};

use crate::error::{Error, Result};

/// Byte length of an encoded [`Tso`].
pub(crate) const TSO_LEN: usize = size_of::<u64>();

/// Monotonic 64-bit Timestamp Oracle (TSO).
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
    match compose_tso_raw(physical_ms, logical) {
      Ok(raw) => Ok(Self(raw)),
      Err(msg) => Err(Error::Tso(msg)),
    }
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

/// Converts a 64-bit [`Tso`] watermark into an [`HlcTs`].
#[inline]
#[must_use]
pub const fn tso_to_hlc(tso: Tso) -> HlcTs {
  tso_to_hlc_u64(tso.0)
}

/// Projects an [`HlcTs`] into a 64-bit [`Tso`] watermark (valid when `logical < (1 << 18)`).
#[inline]
pub fn hlc_to_tso(hlc: HlcTs) -> Result<Tso> {
  Tso::compose(hlc.physical_ms, u64::from(hlc.logical))
}

/// Projects an [`HlcTs`] into a raw 64-bit TSO watermark (valid when `logical < (1 << 18)`).
#[inline]
pub fn hlc_to_tso_u64(hlc: HlcTs) -> Result<u64> {
  hlc_to_tso(hlc).map(Tso::get)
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
