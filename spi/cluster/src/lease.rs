//! Authoritative quorum-backed shard ownership lease contract.

use core::future::Future;

use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};

use crate::error::DriverResult;

/// Authoritative shard ownership lease grant issued by a quorum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseGrant {
  /// Leased shard identifier.
  pub shard: ShardId,
  /// Node holding authoritative ownership.
  pub owner: NodeId,
  /// Strictly monotonic fencing epoch issued by the lease authority.
  pub epoch: Epoch,
  /// Authoritative lease expiration deadline in milliseconds.
  pub expire_ms: DeadlineMs,
}

/// Per-core `!Send` shard lease client contract backed by a shared authority.
pub trait LeaseSpi {
  /// Requests an unheld or expired lease for `owner` from the shared authority.
  fn acquire(
    &mut self,
    shard: ShardId,
    owner: NodeId,
  ) -> impl Future<Output = DriverResult<LeaseGrant>>;

  /// Renews a previously issued `grant`, returning a fresh authoritative [`LeaseGrant`].
  fn renew(&mut self, grant: LeaseGrant) -> impl Future<Output = DriverResult<LeaseGrant>>;

  /// Revokes an active lease matching `grant`.
  fn revoke(&mut self, grant: LeaseGrant) -> impl Future<Output = DriverResult<()>>;

  /// Verifies that `grant` remains the active, unexpired authoritative lease.
  fn verify(&self, grant: LeaseGrant) -> impl Future<Output = DriverResult<LeaseGrant>>;
}
