//! Canonical 80-bit hybrid logical clock (HLC) timestamp (`48-bit physical_ms` + `32-bit logical`).

use crate::error::{HlcResult, overflow_err, physical_overflow_err};

/// Maximum 48-bit physical millisecond timestamp (`2^48 - 1`, valid beyond year 10,889 CE).
pub const MAX_PHYSICAL_MS: u64 = (1_u64 << 48) - 1;

/// Fixed 80-bit wire length of a canonical [`HlcTs`] (`6 B physical_ms + 4 B logical`).
pub const HLC_WIRE_LEN: usize = 10;

/// Fixed 88-bit length of a descending MVCC key trailer (`!physical_ms: 6 B || !logical: 4 B || kind: 1 B`).
pub const MVCC_TRAILER_LEN: usize = 11;

/// Monotonic 80-bit hybrid logical clock timestamp.
///
/// Ordered lexicographically by `(physical_ms, logical)`.
/// Canonical serialization uses 48-bit `physical_ms` + 32-bit `logical` (10 bytes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct HlcTs {
  /// Physical wall-clock component in milliseconds (canonical range `0..=MAX_PHYSICAL_MS`).
  pub physical_ms: u64,
  /// Logical counter breaking ties within the same millisecond.
  pub logical: u32,
}

impl HlcTs {
  /// Zero timestamp representing the start of time.
  pub const ZERO: Self = Self {
    physical_ms: 0,
    logical: 0,
  };

  /// Maximum canonical 80-bit HLC timestamp.
  pub const MAX: Self = Self {
    physical_ms: MAX_PHYSICAL_MS,
    logical: u32::MAX,
  };

  /// Constructs an HLC timestamp from physical milliseconds and logical counter.
  #[inline]
  pub const fn new(physical_ms: u64, logical: u32) -> Self {
    Self {
      physical_ms,
      logical,
    }
  }

  /// Constructs an HLC timestamp, rejecting `physical_ms` values outside the 48-bit range.
  #[inline]
  pub const fn new_checked(physical_ms: u64, logical: u32) -> HlcResult<Self> {
    if physical_ms > MAX_PHYSICAL_MS {
      return Err(physical_overflow_err(physical_ms));
    }
    Ok(Self {
      physical_ms,
      logical,
    })
  }

  /// Returns `true` when `physical_ms` fits inside the canonical 48-bit width.
  #[inline]
  #[must_use]
  pub const fn is_valid_48bit(&self) -> bool {
    self.physical_ms <= MAX_PHYSICAL_MS
  }

  /// Encodes this timestamp into canonical 10-byte little-endian 80-bit representation:
  /// `physical_ms_le[0..6] || logical_le[0..4]`.
  #[inline]
  pub fn to_le_bytes(&self) -> HlcResult<[u8; HLC_WIRE_LEN]> {
    if self.physical_ms > MAX_PHYSICAL_MS {
      return Err(physical_overflow_err(self.physical_ms));
    }
    let ms = self.physical_ms.to_le_bytes();
    let lg = self.logical.to_le_bytes();
    Ok([
      ms[0], ms[1], ms[2], ms[3], ms[4], ms[5], lg[0], lg[1], lg[2], lg[3],
    ])
  }

  /// Decodes a canonical 10-byte little-endian 80-bit timestamp.
  #[inline]
  #[must_use]
  pub const fn from_le_bytes(raw: &[u8; HLC_WIRE_LEN]) -> Self {
    let physical_ms = u64::from_le_bytes([raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], 0, 0]);
    let logical = u32::from_le_bytes([raw[6], raw[7], raw[8], raw[9]]);
    Self {
      physical_ms,
      logical,
    }
  }

  /// Encodes this timestamp into canonical 10-byte big-endian 80-bit representation
  /// preserving ascending byte order: `physical_ms_be[2..8] || logical_be[0..4]`.
  #[inline]
  pub fn to_be_bytes(&self) -> HlcResult<[u8; HLC_WIRE_LEN]> {
    if self.physical_ms > MAX_PHYSICAL_MS {
      return Err(physical_overflow_err(self.physical_ms));
    }
    let ms = self.physical_ms.to_be_bytes();
    let lg = self.logical.to_be_bytes();
    Ok([
      ms[2], ms[3], ms[4], ms[5], ms[6], ms[7], lg[0], lg[1], lg[2], lg[3],
    ])
  }

  /// Decodes a canonical 10-byte big-endian 80-bit timestamp.
  #[inline]
  #[must_use]
  pub const fn from_be_bytes(raw: &[u8; HLC_WIRE_LEN]) -> Self {
    let physical_ms = u64::from_be_bytes([0, 0, raw[0], raw[1], raw[2], raw[3], raw[4], raw[5]]);
    let logical = u32::from_be_bytes([raw[6], raw[7], raw[8], raw[9]]);
    Self {
      physical_ms,
      logical,
    }
  }

  /// Encodes a compact 11-byte descending MVCC trailer (`!physical_ms: 6 B || !logical: 4 B || kind: 1 B`).
  #[inline]
  pub fn encode_mvcc_trailer(&self, kind: u8) -> HlcResult<[u8; MVCC_TRAILER_LEN]> {
    let be = self.to_be_bytes()?;
    Ok([
      !be[0], !be[1], !be[2], !be[3], !be[4], !be[5], !be[6], !be[7], !be[8], !be[9], kind,
    ])
  }

  /// Decodes a compact 11-byte descending MVCC trailer back into `(HlcTs, kind)`.
  #[inline]
  #[must_use]
  pub const fn decode_mvcc_trailer(raw: &[u8; MVCC_TRAILER_LEN]) -> (Self, u8) {
    let be = [
      !raw[0], !raw[1], !raw[2], !raw[3], !raw[4], !raw[5], !raw[6], !raw[7], !raw[8], !raw[9],
    ];
    (Self::from_be_bytes(&be), raw[10])
  }

  /// Advances this clock using a caller-supplied wall-clock reading `now_ms`.
  ///
  /// Rejects `now_ms > MAX_PHYSICAL_MS` or logical overflow without mutating `self`.
  #[inline]
  pub fn tick(&mut self, now_ms: u64) -> HlcResult<Self> {
    if now_ms > MAX_PHYSICAL_MS {
      return Err(physical_overflow_err(now_ms));
    }
    if self.physical_ms > MAX_PHYSICAL_MS {
      return Err(physical_overflow_err(self.physical_ms));
    }
    let next = if now_ms > self.physical_ms {
      Self::new(now_ms, 0)
    } else {
      let Some(logical) = self.logical.checked_add(1) else {
        return Err(overflow_err(self.physical_ms));
      };
      Self::new(self.physical_ms, logical)
    };
    *self = next;
    Ok(next)
  }

  /// Merges a remote timestamp with local state and wall-clock reading `now_ms`.
  ///
  /// Rejects physical > 48-bit or logical `u32::MAX` overflow without mutating `self`.
  #[inline]
  pub fn merge(&mut self, remote: Self, now_ms: u64) -> HlcResult<Self> {
    let max_ms = self.physical_ms.max(remote.physical_ms).max(now_ms);
    if max_ms > MAX_PHYSICAL_MS {
      return Err(physical_overflow_err(max_ms));
    }
    let prev_eq = max_ms == self.physical_ms;
    let rem_eq = max_ms == remote.physical_ms;
    let logical = if prev_eq || rem_eq {
      let base = match (prev_eq, rem_eq) {
        (true, true) => self.logical.max(remote.logical),
        (true, false) => self.logical,
        (false, true) => remote.logical,
        (false, false) => 0,
      };
      let Some(v) = base.checked_add(1) else {
        return Err(overflow_err(max_ms));
      };
      v
    } else {
      0
    };
    let next = Self::new(max_ms, logical);
    *self = next;
    Ok(next)
  }
}
