//! Explicit algorithm-tagged CRC32 (IEEE) and CRC32C (Castagnoli) checksums.

use core::fmt::{Display, Formatter, Result as FmtResult};

use crc32c_simd::{Crc32cHasher, crc32c};
use crc32fast::Hasher as Crc32Hasher;

use crate::error::{ObjErr, ObjResult};

/// Cyclic redundancy check algorithm explicitly persisted alongside digest values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum ChecksumAlg {
  /// IEEE 802.3 CRC32 (reflected poly `0xEDB8_8320`, `"123456789"` -> `0xcbf4_3926`).
  Crc32 = 1,
  /// Castagnoli CRC32C (reflected poly `0x82F6_3B78`, `"123456789"` -> `0xe306_9283`).
  #[default]
  Crc32c = 2,
}

impl ChecksumAlg {
  /// Returns the canonical on-disk and wire byte tag for this algorithm.
  #[inline]
  pub const fn tag(self) -> u8 {
    self as u8
  }

  /// Parses an algorithm tag byte, rejecting unknown or zero tags.
  #[inline]
  pub fn from_tag(tag: u8) -> ObjResult<Self> {
    match tag {
      1 => Ok(Self::Crc32),
      2 => Ok(Self::Crc32c),
      other => Err(ObjErr::UnknownChecksumAlg { tag: other }),
    }
  }

  /// Returns a stable lowercase identifier for diagnostics.
  #[inline]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Crc32 => "crc32",
      Self::Crc32c => "crc32c",
    }
  }

  /// Computes a tagged checksum over `data`.
  #[inline]
  pub fn compute(self, data: &[u8]) -> Checksum {
    Checksum::compute(self, data)
  }

  /// Creates an incremental hasher for this algorithm.
  #[inline]
  pub fn hasher(self) -> ChecksumHasher {
    ChecksumHasher::new(self)
  }
}

impl Display for ChecksumAlg {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(self.as_str())
  }
}

/// Algorithm-tagged 32-bit checksum value preventing CRC32/CRC32C confusion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Checksum {
  /// Algorithm used to compute `value`.
  pub alg: ChecksumAlg,
  /// Finalized 32-bit digest value.
  pub value: u32,
}

impl Checksum {
  /// Constructs a checksum from an explicit algorithm tag and digest value.
  #[inline]
  pub const fn new(alg: ChecksumAlg, value: u32) -> Self {
    Self { alg, value }
  }

  /// Computes an IEEE CRC32 checksum over `data`.
  #[inline]
  pub fn crc32(data: &[u8]) -> Self {
    Self {
      alg: ChecksumAlg::Crc32,
      value: crc32fast::hash(data),
    }
  }

  /// Computes a Castagnoli CRC32C checksum over `data`.
  #[inline]
  pub fn crc32c(data: &[u8]) -> Self {
    Self {
      alg: ChecksumAlg::Crc32c,
      value: crc32c(data),
    }
  }

  /// Computes a tagged checksum over `data` using `alg`.
  #[inline]
  pub fn compute(alg: ChecksumAlg, data: &[u8]) -> Self {
    match alg {
      ChecksumAlg::Crc32 => Self::crc32(data),
      ChecksumAlg::Crc32c => Self::crc32c(data),
    }
  }

  /// Verifies that recomputing `self.alg` over `data` equals `self.value`.
  #[inline]
  pub fn verify(self, data: &[u8]) -> ObjResult<()> {
    let actual = Self::compute(self.alg, data);
    if actual.value != self.value {
      return Err(ObjErr::Corrupt {
        expected: self.value,
        actual: actual.value,
      });
    }
    Ok(())
  }

  /// Verifies that `self.alg == expected_alg` and that `data` matches `self.value`.
  #[inline]
  pub fn verify_with_alg(self, expected_alg: ChecksumAlg, data: &[u8]) -> ObjResult<()> {
    if self.alg != expected_alg {
      return Err(ObjErr::ChecksumAlgMismatch {
        expected: expected_alg,
        actual: self.alg,
      });
    }
    self.verify(data)
  }

  /// Verifies exact algorithm and digest equality between two [`Checksum`] values.
  #[inline]
  pub fn verify_match(self, actual: Checksum) -> ObjResult<()> {
    if self.alg != actual.alg {
      return Err(ObjErr::ChecksumAlgMismatch {
        expected: self.alg,
        actual: actual.alg,
      });
    }
    if self.value != actual.value {
      return Err(ObjErr::Corrupt {
        expected: self.value,
        actual: actual.value,
      });
    }
    Ok(())
  }
}

impl Display for Checksum {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    write!(f, "{}:{:08x}", self.alg, self.value)
  }
}

/// Incremental hasher supporting both IEEE CRC32 and Castagnoli CRC32C.
#[derive(Clone)]
pub enum ChecksumHasher {
  /// Incremental IEEE CRC32 hasher.
  Crc32(Crc32Hasher),
  /// Incremental Castagnoli CRC32C hasher.
  Crc32c(Crc32cHasher),
}

impl ChecksumHasher {
  /// Creates a new incremental hasher for `alg`.
  #[inline]
  pub fn new(alg: ChecksumAlg) -> Self {
    match alg {
      ChecksumAlg::Crc32 => Self::Crc32(Crc32Hasher::new()),
      ChecksumAlg::Crc32c => Self::Crc32c(Crc32cHasher::new()),
    }
  }

  /// Returns the algorithm configured for this hasher.
  #[inline]
  pub const fn alg(&self) -> ChecksumAlg {
    match self {
      Self::Crc32(_) => ChecksumAlg::Crc32,
      Self::Crc32c(_) => ChecksumAlg::Crc32c,
    }
  }

  /// Feeds additional payload bytes into the running digest.
  #[inline]
  pub fn update(&mut self, data: &[u8]) {
    match self {
      Self::Crc32(h) => h.update(data),
      Self::Crc32c(h) => h.update(data),
    }
  }

  /// Consumes the hasher and returns the finalized tagged [`Checksum`].
  #[inline]
  pub fn finalize(self) -> Checksum {
    match self {
      Self::Crc32(h) => Checksum::new(ChecksumAlg::Crc32, h.finalize()),
      Self::Crc32c(h) => Checksum::new(ChecksumAlg::Crc32c, h.finalize()),
    }
  }

  /// Returns the current finalized [`Checksum`] without consuming the hasher.
  #[inline]
  pub fn finalize_clone(&self) -> Checksum {
    match self {
      Self::Crc32(h) => Checksum::new(ChecksumAlg::Crc32, h.clone().finalize()),
      Self::Crc32c(h) => Checksum::new(ChecksumAlg::Crc32c, h.finalize()),
    }
  }
}
