//! Shard ownership lease contract guarded by monotonic epochs and deadlines.

use core::future::Future;

use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};

use crate::error::DriverResult;

/// Active shard ownership lease record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseInfo {
  /// Leased shard identifier.
  pub shard: ShardId,
  /// Node currently holding ownership.
  pub owner: NodeId,
  /// Monotonic fencing epoch issued with this lease.
  pub epoch: Epoch,
  /// Lease expiration deadline in milliseconds.
  pub expire_ms: DeadlineMs,
}

/// Per-core `!Send` shard lease management contract.
pub trait LeaseSpi {
  /// Acquires an unheld or expired lease for `owner` with duration `ttl_ms`.
  fn acquire(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    now_ms: DeadlineMs,
    ttl_ms: u64,
  ) -> impl Future<Output = DriverResult<LeaseInfo>>;

  /// Renews a lease currently owned by `owner` under `epoch`.
  fn renew(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    now_ms: DeadlineMs,
    ttl_ms: u64,
  ) -> impl Future<Output = DriverResult<LeaseInfo>>;

  /// Revokes the active lease for `shard` when held under `epoch`.
  fn revoke(&mut self, shard: ShardId, epoch: Epoch) -> impl Future<Output = DriverResult<()>>;

  /// Verifies that `epoch` matches the active, unexpired lease for `shard`.
  fn check_epoch(
    &self,
    shard: ShardId,
    epoch: Epoch,
    now_ms: DeadlineMs,
  ) -> impl Future<Output = DriverResult<LeaseInfo>>;
}
