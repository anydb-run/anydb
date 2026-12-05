//! Stateless multi-node identity primitives.
//!
//! Every lease table (`SYS_GC_LEASE`, `SYS_NODE_LEASE`, `SYS_DDL_LEASE`,
//! `SYS_ADVISORY_LOCK`, `SYS_SUB_LEASE`, `SYS_CONN_LEASE`, `SYS_IVM_LEASE`)
//! shares these two identifiers so a compute node never invents its own
//! ad-hoc owner type. A [`NodeId`] is a non-zero globally assigned 64-bit
//! identifier; a [`LeaseOwnerId`] is a 128-bit nonce regenerated on every
//! process start, which distinguishes a restarted node from the lease rows a
//! previous incarnation left behind.

use core::fmt;
use std::{
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use crate::error::{Error, Result};

/// Globally assigned non-zero 64-bit compute node identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct NodeId(u64);

impl NodeId {
  /// Wraps a non-zero node identifier, or returns `None` for zero.
  #[inline]
  pub const fn new(raw: u64) -> Option<Self> {
    if raw == 0 { None } else { Some(Self(raw)) }
  }

  /// Wraps a non-zero node identifier with a descriptive error.
  #[inline]
  pub fn try_new(raw: u64) -> Result<Self> {
    Self::new(raw).ok_or(Error::Scope("node id must be non-zero"))
  }

  /// Returns the raw node identifier.
  #[inline]
  pub const fn get(self) -> u64 {
    self.0
  }

  /// Derives a fresh non-zero identifier for a standalone or test process.
  ///
  /// Deployment assigns the authoritative identifier from the control plane;
  /// this entropy-derived fallback only keeps a single process unique.
  #[inline]
  pub fn generate() -> Self {
    let raw = startup_entropy_u64();
    Self(raw | 1)
  }
}

impl fmt::Display for NodeId {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.0, f)
  }
}

/// 128-bit lease owner nonce regenerated on every process start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct LeaseOwnerId([u8; 16]);

impl LeaseOwnerId {
  /// All-zero nonce, used only by tests and pre-allocated placeholders.
  pub const ZERO: Self = Self([0; 16]);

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
  #[inline]
  pub fn generate() -> Self {
    Self(startup_entropy_u128().to_le_bytes())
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

/// Fills startup entropy from the operating system random source.
///
/// Two processes started in the same millisecond on the same machine must not
/// derive the same node or lease identity, which a clock-and-PID mix alone
/// cannot guarantee. The wall clock and PID remain only as a last-resort
/// fallback when the OS source is unavailable.
fn startup_entropy() -> [u8; 32] {
  let mut seed = [0_u8; 32];
  if fill_os_entropy(&mut seed) {
    return seed;
  }
  let nano = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0_u128, |elapsed| elapsed.as_nanos());
  let pid = process::id();
  seed[..16].copy_from_slice(&nano.to_le_bytes());
  seed[16..20].copy_from_slice(&pid.to_le_bytes());
  let mixed = ihash::hash64(&seed[..20]);
  seed[20..28].copy_from_slice(&mixed.to_le_bytes());
  seed[28..].copy_from_slice(&pid.rotate_left(16).to_le_bytes());
  seed
}

fn fill_os_entropy(seed: &mut [u8; 32]) -> bool {
  #[cfg(unix)]
  {
    use std::{fs::File, io::Read as _};
    if let Ok(mut file) = File::open("/dev/urandom")
      && file.read_exact(seed).is_ok()
    {
      return true;
    }
  }
  false
}

#[inline]
fn startup_entropy_u64() -> u64 {
  ihash::hash64(&startup_entropy())
}

#[inline]
fn startup_entropy_u128() -> u128 {
  ihash::hash128(&startup_entropy())
}
