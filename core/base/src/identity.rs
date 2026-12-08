//! Stateless multi-node identity primitives.
//!
//! Every lease table (`SYS_GC_LEASE`, `SYS_NODE_LEASE`, `SYS_DDL_LEASE`,
//! `SYS_ADVISORY_LOCK`, `SYS_SUB_LEASE`, `SYS_CONN_LEASE`, `SYS_IVM_LEASE`)
//! shares these two identifiers so a compute node never invents its own
//! ad-hoc owner type. A [`NodeId`] is a non-zero globally assigned 64-bit
//! identifier; a [`LeaseOwnerId`] is a 128-bit nonce regenerated on every
//! process start, which distinguishes a restarted node from the lease rows a
//! previous incarnation left behind.

use core::{fmt, num::NonZeroU64};
use std::{
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use crate::crypto::random_fill;

/// Globally assigned non-zero 64-bit compute node identifier.
///
/// The `NonZeroU64` niche keeps `Option<NodeId>` exactly eight bytes, so a
/// lease row never pays a separate discriminator for an absent owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct NodeId(NonZeroU64);

impl NodeId {
  /// Wraps a non-zero node identifier, or returns `None` for zero.
  #[inline]
  pub const fn new(raw: u64) -> Option<Self> {
    match NonZeroU64::new(raw) {
      Some(id) => Some(Self(id)),
      None => None,
    }
  }

  /// Returns the raw node identifier.
  #[inline]
  pub const fn get(self) -> u64 {
    self.0.get()
  }
}

impl fmt::Display for NodeId {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.0.get(), f)
  }
}

/// 128-bit lease owner nonce regenerated on every process start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct LeaseOwnerId([u8; 16]);

impl LeaseOwnerId {
  /// Wraps fixed owner bytes.
  #[inline]
  pub const fn new(raw: [u8; 16]) -> Self {
    Self(raw)
  }

  /// Returns the owner bytes.
  #[inline]
  pub const fn get(self) -> [u8; 16] {
    self.0
  }

  /// Borrows the owner bytes.
  #[inline]
  pub const fn as_bytes(&self) -> &[u8; 16] {
    &self.0
  }

  /// Generates a fresh owner nonce for this process start.
  ///
  /// One CSPRNG call fills the whole nonce. When the operating-system source is
  /// unavailable a clock-and-process mix keeps two concurrently started
  /// processes distinct instead of returning a fixed value.
  #[inline]
  pub fn generate() -> Self {
    let mut raw = [0_u8; 16];
    if !random_fill(&mut raw) {
      raw = fallback_nonce();
    }
    Self(raw)
  }
}

impl fmt::Display for LeaseOwnerId {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    for byte in self.0 {
      write!(f, "{byte:02x}")?;
    }
    Ok(())
  }
}

/// Clock-and-process fallback used only when the CSPRNG is unavailable.
fn fallback_nonce() -> [u8; 16] {
  let nano = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0_u128, |elapsed| elapsed.as_nanos());
  (nano ^ u128::from(process::id()).rotate_left(64)).to_le_bytes()
}
