//! Durable connection-quota slice record.

use anydb_base::{LeaseOwnerId, NodeId};

use crate::{codec, error::Result, key::ConnLeaseScope};

/// One durable per-node connection quota slice.
///
/// The infra core reserves a slice with a durable KV lease and pushes the granted
/// count to its own [`crate::OrgPlane`]; a node therefore never exceeds its
/// share even though compute nodes exchange no messages. Expiry is a PD TSO
/// physical millisecond, never a node-local wall clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnLeaseSlice {
  /// Quota scope counted by this slice.
  pub scope: ConnLeaseScope,
  /// Compute node holding the slice.
  pub node_id: NodeId,
  /// Process-incarnation nonce that prevents a restarted node from inheriting
  /// its previous slice.
  pub owner_id: LeaseOwnerId,
  /// Connections this node may hold inside the scope.
  pub granted: u32,
  /// PD TSO physical-millisecond expiry of the durable lease row.
  pub expires_at_ms: u64,
}

impl ConnLeaseSlice {
  /// Whether the slice is still valid at a PD TSO physical millisecond.
  #[inline]
  pub const fn is_live(&self, now_ms: u64) -> bool {
    self.expires_at_ms > now_ms
  }

  /// Encodes the quota slice row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_conn_lease(self)
  }

  /// Decodes the quota slice row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_conn_lease(raw)
  }
}
