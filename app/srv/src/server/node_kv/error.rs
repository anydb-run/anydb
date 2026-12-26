//! Structured shard lease acquisition error and options (`RV19_05` + `RV29_01` + `SY1_44`).

use core::{error::Error as CoreError, fmt, time::Duration};

use anydb_kv_rpc::KvRpcErr;
use anydb_spi_cluster::DriverErr;
use anydb_spi_type::{NodeId, ShardId};

use crate::error::Error;

/// Structured shard lease acquisition failure (`RV19_05` + `RV29_01` + `SY1_44`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcquireErr {
  /// Ownership was fenced permanently (`KvRpcErr::NotHeld`).
  Fenced { shard_id: u64, detail: String },
  /// Lease epoch moved ahead concurrently during handoff (`KvRpcErr::NotHeld`;
  /// retryable only when topology still assigns ownership to this node).
  StaleEpoch { shard_id: u64, detail: String },
  /// Active shard lease is already held by another peer node (`KvRpcErr::NotHeld`).
  HeldByPeer {
    shard_id: u64,
    owner: u64,
    detail: String,
  },
  /// Active shard lease on the witness has not expired yet (`DriverErr::LeaseActive`).
  LeaseActive { shard_id: u64, detail: String },
  /// Transient leadership, quorum, lease expiry, IO, or routing unavailability.
  Unavailable { shard_id: u64, detail: String },
  /// Non-retryable internal or invalid-argument failure.
  Internal { shard_id: u64, detail: String },
}

impl fmt::Display for AcquireErr {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Fenced { shard_id, detail } => write!(f, "shard `{shard_id}` acquire fenced: {detail}"),
      Self::StaleEpoch { shard_id, detail } => {
        write!(f, "shard `{shard_id}` acquire stale epoch: {detail}")
      }
      Self::HeldByPeer {
        shard_id,
        owner,
        detail,
      } => write!(f, "shard `{shard_id}` held by peer `{owner}`: {detail}"),
      Self::LeaseActive { shard_id, detail } => {
        write!(f, "shard `{shard_id}` active lease not expired: {detail}")
      }
      Self::Unavailable { shard_id, detail } => {
        write!(f, "shard `{shard_id}` acquire unavailable: {detail}")
      }
      Self::Internal { shard_id, detail } => {
        write!(f, "shard `{shard_id}` acquire failed: {detail}")
      }
    }
  }
}

impl CoreError for AcquireErr {}

impl AcquireErr {
  #[must_use]
  pub fn from_driver(shard_id: u64, err: &DriverErr) -> Self {
    let detail = err.to_string();
    match err {
      DriverErr::Fenced => Self::Fenced { shard_id, detail },
      DriverErr::StaleEpoch { .. } => Self::StaleEpoch { shard_id, detail },
      DriverErr::LeaseActive => Self::LeaseActive { shard_id, detail },
      DriverErr::NotLeader { .. }
      | DriverErr::NoQuorum
      | DriverErr::LeaseExpired
      | DriverErr::Partitioned(_)
      | DriverErr::NotRoutable(_)
      | DriverErr::Io(_) => Self::Unavailable { shard_id, detail },
      DriverErr::StaleVer { .. }
      | DriverErr::TornLog { .. }
      | DriverErr::InvalidInput(_)
      | DriverErr::NotFound(_)
      | DriverErr::Internal(_) => Self::Internal { shard_id, detail },
      _ => Self::Internal { shard_id, detail },
    }
  }

  #[must_use]
  pub fn from_srv_err(shard_id: u64, err: Error) -> Self {
    match err {
      Error::Invalid(detail) => Self::Internal { shard_id, detail },
      other => Self::Unavailable {
        shard_id,
        detail: other.to_string(),
      },
    }
  }

  #[inline]
  #[must_use]
  pub const fn is_retryable(&self) -> bool {
    matches!(self, Self::Unavailable { .. })
  }

  #[inline]
  #[must_use]
  pub const fn is_retryable_when_owner(&self, same_owner: bool) -> bool {
    matches!(self, Self::Unavailable { .. })
      || (same_owner && matches!(self, Self::StaleEpoch { .. }))
  }

  #[must_use]
  pub fn into_kv_rpc_err(self, shard: ShardId) -> KvRpcErr {
    match self {
      Self::Fenced { .. }
      | Self::StaleEpoch { .. }
      | Self::HeldByPeer { .. }
      | Self::LeaseActive { .. } => KvRpcErr::NotHeld(shard),
      Self::Unavailable { .. } => KvRpcErr::Unavailable(self.to_string().into()),
      Self::Internal { .. } => KvRpcErr::Internal(self.to_string().into()),
    }
  }
}

/// Options controlling bounded shard lease acquisition retries (`RV29_01`).
#[derive(Debug, Clone, Copy)]
pub struct AcquireLeaseOpts {
  pub shard: ShardId,
  pub self_node: NodeId,
  pub budget: Duration,
  pub retry_quorum: bool,
}
