//! Unified `#![no_std]` checksum algorithm identifiers shared across storage, wire, and S3 paths.

#![forbid(unsafe_code)]

use core::fmt::{Display, Formatter, Result as FmtResult};

/// Canonical checksum algorithm tag shared across storage, object, and S3 protocols.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum ChecksumAlg {
  /// IEEE 802.3 CRC32 (`0xEDB8_8320`, 4 bytes).
  Crc32 = 1,
  /// Castagnoli CRC32C (`0x82F6_3B78`, 4 bytes).
  #[default]
  Crc32c = 2,
  /// SHA-1 (20 bytes).
  Sha1 = 3,
  /// SHA-256 (32 bytes).
  Sha256 = 4,
}

impl ChecksumAlg {
  /// Returns the canonical byte tag for this algorithm (`1..=4`).
  #[inline]
  #[must_use]
  pub const fn tag(self) -> u8 {
    self as u8
  }

  /// Parses an explicit byte tag (`1..=4`), rejecting unknown or zero tags.
  #[inline]
  #[must_use]
  pub const fn from_tag(tag: u8) -> Option<Self> {
    match tag {
      1 => Some(Self::Crc32),
      2 => Some(Self::Crc32c),
      3 => Some(Self::Sha1),
      4 => Some(Self::Sha256),
      _ => None,
    }
  }

  /// Parses an algorithm name (`CRC32`, `CRC32C`, `SHA1`, `SHA256`), case-insensitively after trimming.
  #[inline]
  #[must_use]
  pub fn parse(raw: &str) -> Option<Self> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("crc32") {
      Some(Self::Crc32)
    } else if trimmed.eq_ignore_ascii_case("crc32c") {
      Some(Self::Crc32c)
    } else if trimmed.eq_ignore_ascii_case("sha1") {
      Some(Self::Sha1)
    } else if trimmed.eq_ignore_ascii_case("sha256") {
      Some(Self::Sha256)
    } else {
      None
    }
  }

  /// Parses an `x-amz-checksum-*` header name into [`ChecksumAlg`].
  #[inline]
  #[must_use]
  pub fn from_header_name(name: &str) -> Option<Self> {
    let trimmed = name.trim();
    if trimmed.eq_ignore_ascii_case("x-amz-checksum-crc32") {
      Some(Self::Crc32)
    } else if trimmed.eq_ignore_ascii_case("x-amz-checksum-crc32c") {
      Some(Self::Crc32c)
    } else if trimmed.eq_ignore_ascii_case("x-amz-checksum-sha1") {
      Some(Self::Sha1)
    } else if trimmed.eq_ignore_ascii_case("x-amz-checksum-sha256") {
      Some(Self::Sha256)
    } else {
      None
    }
  }

  /// Canonical lowercase `x-amz-checksum-*` header name for this algorithm.
  #[inline]
  #[must_use]
  pub const fn header_name(self) -> &'static str {
    match self {
      Self::Crc32 => "x-amz-checksum-crc32",
      Self::Crc32c => "x-amz-checksum-crc32c",
      Self::Sha1 => "x-amz-checksum-sha1",
      Self::Sha256 => "x-amz-checksum-sha256",
    }
  }

  /// Canonical lowercase identifier for diagnostics.
  #[inline]
  #[must_use]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Crc32 => "crc32",
      Self::Crc32c => "crc32c",
      Self::Sha1 => "sha1",
      Self::Sha256 => "sha256",
    }
  }

  /// Expected raw digest width in bytes.
  #[inline]
  #[must_use]
  pub const fn digest_len(self) -> usize {
    match self {
      Self::Crc32 | Self::Crc32c => 4,
      Self::Sha1 => 20,
      Self::Sha256 => 32,
    }
  }
}

impl Display for ChecksumAlg {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(self.as_str())
  }
}
