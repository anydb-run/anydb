//! Stateless multi-node identity primitives.
//!
//! Every lease table (`SYS_GC_LEASE`, `SYS_NODE_LEASE`, `SYS_DDL_LEASE`,
//! `SYS_ADVISORY_LOCK`, `SYS_SUB_LEASE`, `SYS_CONN_LEASE`, `SYS_IVM_LEASE`)
//! shares these two identifiers so a compute node never invents its own
//! ad-hoc owner type. A [`NodeId`] is a non-zero globally assigned 64-bit
//! identifier; a [`LeaseOwnerId`] is a 128-bit nonce regenerated on every
//! process start, which distinguishes a restarted node from the lease rows a
//! previous incarnation left behind.

use core::{fmt, mem::size_of, num::NonZeroU64};

use crate::{crypto::random_fill, error::Result};

/// Bits of a wire pid carrying the compute node id.
pub const PID_NODE_BITS: u32 = 8;
/// Mask of the node-id field inside a wire pid.
pub const PID_NODE_MASK: u32 = (1 << PID_NODE_BITS) - 1;

/// Projects the full compute-node identifier into its PostgreSQL wire pid field.
#[inline]
pub const fn pid_node_field(node_id: u32) -> u32 {
  node_id & PID_NODE_MASK
}

/// Globally assigned non-zero 64-bit compute node identifier.
///
/// The `NonZeroU64` niche keeps `Option<NodeId>` exactly eight bytes, so a
/// lease row never pays a separate discriminator for an absent owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct NodeId(NonZeroU64);

const _: () = assert!(size_of::<Option<NodeId>>() == 8);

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
  /// # Errors
  ///
  /// Returns [`Error::Io`](crate::Error::Io) when the operating-system CSPRNG is unavailable.
  /// Process identity must never fall back to a predictable clock-and-process
  /// mix, so the caller has to refuse to start instead.
  #[inline]
  pub fn generate() -> Result<Self> {
    let mut raw = [0_u8; 16];
    random_fill(&mut raw)?;
    Ok(Self(raw))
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
