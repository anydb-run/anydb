//! Thin `SVC_LEASE` wire protocol shared between witness RPC server and remote KV lease clients.

use anydb_spi_cluster::DriverErr;
use anydb_spi_type::{Epoch, NodeId, TopoVer};

/// `hio_rpc` service identifier for external shard lease operations on `peer_listen + 2`.
pub const SVC_LEASE: u32 = 0x31;

/// Begin fencing handoff for `(shard, owner)`.
pub const M_LEASE_BEGIN_HANDOFF: u32 = 1;
/// Publish a fenced lease grant as serviceable.
pub const M_LEASE_PUBLISH: u32 = 2;
/// Renew an active lease grant.
pub const M_LEASE_RENEW: u32 = 3;
/// Revoke an active lease grant.
pub const M_LEASE_REVOKE: u32 = 4;
/// Verify an active lease grant after a quorum barrier.
pub const M_LEASE_VERIFY: u32 = 5;
/// Query the authoritative shard lease view (optionally with a quorum barrier).
pub const M_LEASE_VIEW: u32 = 6;

/// Wire request for [`M_LEASE_BEGIN_HANDOFF`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct LeaseBeginHandoffReq {
  /// Target shard identifier.
  pub shard: u64,
  /// Candidate owner node identifier.
  pub owner: u64,
}

/// Wire request for [`M_LEASE_PUBLISH`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct LeasePublishReq {
  /// Target shard identifier.
  pub shard: u64,
  /// Owner node identifier.
  pub owner: u64,
  /// Fenced epoch reserved by `BeginHandoff`.
  pub epoch: u64,
  /// Requested lease TTL in milliseconds.
  pub ttl_ms: u64,
}

/// Wire request for [`M_LEASE_RENEW`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct LeaseRenewReq {
  /// Target shard identifier.
  pub shard: u64,
  /// Current owner node identifier.
  pub owner: u64,
  /// Current epoch.
  pub epoch: u64,
  /// Expected prior sequence number.
  pub prev_gen: u64,
  /// Lease TTL in milliseconds.
  pub ttl_ms: u64,
}

/// Wire request for [`M_LEASE_REVOKE`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct LeaseRevokeReq {
  /// Target shard identifier.
  pub shard: u64,
  /// Current owner node identifier.
  pub owner: u64,
  /// Current epoch.
  pub epoch: u64,
  /// Expected current sequence number.
  pub seq: u64,
}

/// Wire request for [`M_LEASE_VERIFY`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct LeaseVerifyReq {
  /// Target shard identifier.
  pub shard: u64,
  /// Expected owner node identifier.
  pub owner: u64,
  /// Expected epoch.
  pub epoch: u64,
  /// Expected sequence number.
  pub expected_gen: u64,
}

/// Wire request for [`M_LEASE_VIEW`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct LeaseViewReq {
  /// Target shard identifier.
  pub shard: u64,
  /// When `true`, executes a consensus `Barrier` read before reading the view.
  pub sync: bool,
}

/// Wire representation of [`super::ShardAuthView`] plus authoritative lease sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireLeaseView {
  /// Highest fenced epoch recorded for the shard.
  pub fenced_epoch: u64,
  /// Current serviceable owner, if published.
  pub owner: Option<u64>,
  /// Serviceable epoch when `owner.is_some()`.
  pub epoch: u64,
  /// Serviceable sequence number when `owner.is_some()`.
  pub seq: u64,
  /// Serviceable TTL in milliseconds when `owner.is_some()`.
  pub ttl_ms: u64,
}

/// Lossless wire encoding of [`anydb_spi_cluster::DriverErr`].
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub enum WireLeaseErr {
  /// Quorum did not confirm the proposal within budget.
  NoQuorum,
  /// Node or lease is fenced.
  Fenced,
  /// Lease TTL expired before confirmation.
  LeaseExpired,
  /// Epoch mismatch.
  StaleEpoch {
    /// Expected epoch.
    expected: u64,
    /// Actual epoch provided.
    actual: u64,
  },
  /// Precondition topology version mismatch.
  StaleVer {
    /// Authoritative topology version.
    expected: u64,
    /// Supplied precondition topology version.
    actual: u64,
  },
  /// Another node holds the lease.
  NotLeader {
    /// Known owner hint.
    hint: Option<u64>,
  },
  /// Peer or quorum isolated by a network partition.
  Partitioned(u64),
  /// Target node is unknown or not routable.
  NotRoutable(u64),
  /// Resource or lease not found.
  NotFound(String),
  /// Invalid caller input.
  InvalidInput(String),
  /// Underlying I/O error.
  Io(String),
  /// Torn durable log error.
  TornLog {
    /// Byte offset.
    offset: u64,
  },
  /// Internal error message.
  Internal(String),
  /// Shard lease is still active before expiry and cannot be handed off yet.
  LeaseActive,
}

impl From<&DriverErr> for WireLeaseErr {
  fn from(err: &DriverErr) -> Self {
    match err {
      DriverErr::NoQuorum => Self::NoQuorum,
      DriverErr::Fenced => Self::Fenced,
      DriverErr::LeaseExpired => Self::LeaseExpired,
      DriverErr::LeaseActive => Self::LeaseActive,
      DriverErr::StaleEpoch { expected, actual } => Self::StaleEpoch {
        expected: expected.0,
        actual: actual.0,
      },
      DriverErr::StaleVer { expected, actual } => Self::StaleVer {
        expected: expected.0,
        actual: actual.0,
      },
      DriverErr::NotLeader { hint } => Self::NotLeader {
        hint: hint.map(|n| n.0),
      },
      DriverErr::Partitioned(node) => Self::Partitioned(node.0),
      DriverErr::NotRoutable(node) => Self::NotRoutable(node.0),
      DriverErr::NotFound(m) => Self::NotFound(m.to_string()),
      DriverErr::InvalidInput(m) => Self::InvalidInput(m.to_string()),
      DriverErr::Io(m) => Self::Io(m.to_string()),
      DriverErr::TornLog { offset } => Self::TornLog { offset: *offset },
      DriverErr::Internal(m) => Self::Internal(m.to_string()),
      other => Self::Internal(other.to_string()),
    }
  }
}

impl From<WireLeaseErr> for DriverErr {
  fn from(err: WireLeaseErr) -> Self {
    match err {
      WireLeaseErr::NoQuorum => Self::NoQuorum,
      WireLeaseErr::Fenced => Self::Fenced,
      WireLeaseErr::LeaseExpired => Self::LeaseExpired,
      WireLeaseErr::LeaseActive => Self::LeaseActive,
      WireLeaseErr::StaleEpoch { expected, actual } => Self::StaleEpoch {
        expected: Epoch(expected),
        actual: Epoch(actual),
      },
      WireLeaseErr::StaleVer { expected, actual } => Self::StaleVer {
        expected: TopoVer(expected),
        actual: TopoVer(actual),
      },
      WireLeaseErr::NotLeader { hint } => Self::NotLeader {
        hint: hint.map(NodeId),
      },
      WireLeaseErr::Partitioned(node) => Self::Partitioned(NodeId(node)),
      WireLeaseErr::NotRoutable(node) => Self::NotRoutable(NodeId(node)),
      WireLeaseErr::NotFound(m) => Self::NotFound(m.into()),
      WireLeaseErr::InvalidInput(m) => Self::InvalidInput(m.into()),
      WireLeaseErr::Io(m) => Self::Io(m.into()),
      WireLeaseErr::TornLog { offset } => Self::TornLog { offset },
      WireLeaseErr::Internal(m) => Self::Internal(m.into()),
    }
  }
}

/// Unified response payload returned by `SVC_LEASE` methods.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub enum LeaseRpcResp {
  /// Successful handoff or publish/renew returning `(owner, epoch, seq, ttl_ms)`.
  Grant {
    /// Owner node identifier.
    owner: u64,
    /// Fenced or active epoch.
    epoch: u64,
    /// Lease sequence (`0` for pending handoff).
    seq: u64,
    /// Lease TTL in milliseconds.
    ttl_ms: u64,
  },
  /// Successful unit operation (`Revoke` / `Verify`).
  Unit,
  /// Successful view query.
  View(Option<WireLeaseView>),
  /// Structured lease or consensus failure.
  Err(WireLeaseErr),
}
