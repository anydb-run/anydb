//! Membership, override entry and delta broadcast types.

use anydb_spi_obj::Epoch;
use memento_hash::{NodeId, ShardId};
use serde::{Deserialize, Serialize};

mod epoch_serde {
  use anydb_spi_obj::Epoch;
  use serde::{Deserialize, Deserializer, Serializer};

  pub fn serialize<S: Serializer>(epoch: &Epoch, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_u64(epoch.0)
  }

  pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Epoch, D::Error> {
    u64::deserialize(deserializer).map(Epoch)
  }
}

mod node_id_serde {
  use memento_hash::NodeId;
  use serde::{Deserialize, Deserializer, Serializer};

  pub fn serialize<S: Serializer>(id: &NodeId, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_u64(id.0)
  }

  pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<NodeId, D::Error> {
    u64::deserialize(deserializer).map(NodeId)
  }
}

mod shard_id_serde {
  use memento_hash::ShardId;
  use serde::{Deserialize, Deserializer, Serializer};

  pub fn serialize<S: Serializer>(id: &ShardId, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_u64(id.0)
  }

  pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<ShardId, D::Error> {
    u64::deserialize(deserializer).map(ShardId)
  }
}

/// Lifecycle state of one cluster member node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MemberState {
  /// Bootstrapping and catching up before serving routed traffic.
  Joining,
  /// Healthy member eligible for default hash routing and overrides.
  Active,
  /// Gracefully shedding ownership before maintenance or restart.
  Draining,
  /// Unreachable or evicted member excluded from routing.
  Down,
}

impl MemberState {
  /// Checks whether moving from `self` to `next` is a valid lifecycle transition.
  #[inline]
  pub const fn can_transition_to(self, next: Self) -> bool {
    matches!(
      (self, next),
      (Self::Joining, Self::Active | Self::Down)
        | (Self::Active, Self::Draining | Self::Down)
        | (Self::Draining, Self::Down | Self::Active)
        | (Self::Down, Self::Joining | Self::Active)
    )
  }
}

/// Membership record stored for a single node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberInfo {
  /// Unique member identifier.
  #[serde(with = "node_id_serde")]
  pub id: NodeId,
  /// Public or direct peer address (e.g. `host:port`).
  pub addr: Box<str>,
  /// Current lifecycle state.
  pub state: MemberState,
  /// Epoch of the latest state update applied to this member.
  #[serde(with = "epoch_serde")]
  pub epoch: Epoch,
  /// Last heartbeat or local update timestamp in milliseconds.
  pub last_seen_ms: u64,
}

/// Reason why an override entry redirects traffic from default MementoHash ownership.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum OverrideReason {
  /// Sub-second takeover after previous owner failure.
  Failover,
  /// Dynamic isolation of a hot tenant or table prefix.
  HotSplit,
  /// Temporary redirection during graceful drain.
  DrainRedirect,
}

/// Override record redirecting a shard or key prefix to an explicit owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnerOverride {
  /// Target owning node.
  #[serde(with = "node_id_serde")]
  pub owner: NodeId,
  /// Fencing epoch that established this override.
  #[serde(with = "epoch_serde")]
  pub epoch: Epoch,
  /// Optional wall-clock expiration timestamp in milliseconds.
  pub expire_ms: Option<u64>,
  /// Operational cause of this override.
  pub reason: OverrideReason,
}

impl OwnerOverride {
  /// Returns whether this override has expired at `now_ms`.
  #[inline]
  pub fn is_expired(&self, now_ms: u64) -> bool {
    self.expire_ms.is_some_and(|exp| now_ms >= exp)
  }
}

/// Atomic state mutation carried inside a [`TopoDelta`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TopoOp {
  /// Creates or updates a member record when `epoch` advances.
  UpsertMember {
    /// Target node id.
    #[serde(with = "node_id_serde")]
    id: NodeId,
    /// Reachable peer address.
    addr: Box<str>,
    /// Member lifecycle state.
    state: MemberState,
    /// Op epoch.
    #[serde(with = "epoch_serde")]
    epoch: Epoch,
  },
  /// Installs or replaces a shard-level owner override.
  SetShardOverride {
    /// Target shard id.
    #[serde(with = "shard_id_serde")]
    shard: ShardId,
    /// Override metadata.
    entry: OwnerOverride,
  },
  /// Removes a shard-level owner override with a tombstone epoch.
  ClearShardOverride {
    /// Target shard id.
    #[serde(with = "shard_id_serde")]
    shard: ShardId,
    /// Tombstone epoch.
    #[serde(with = "epoch_serde")]
    epoch: Epoch,
  },
  /// Installs or replaces a hot key-prefix owner override.
  SetPrefixOverride {
    /// Raw key prefix bytes.
    prefix: Vec<u8>,
    /// Override metadata.
    entry: OwnerOverride,
  },
  /// Removes a hot key-prefix owner override with a tombstone epoch.
  ClearPrefixOverride {
    /// Raw key prefix bytes.
    prefix: Vec<u8>,
    /// Tombstone epoch.
    #[serde(with = "epoch_serde")]
    epoch: Epoch,
  },
}

/// Incremental topology broadcast packet carrying one or more [`TopoOp`] mutations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopoDelta {
  /// Monotonic cluster topology epoch for this batch.
  #[serde(with = "epoch_serde")]
  pub epoch: Epoch,
  /// Ordered mutations applied in this epoch.
  pub op_li: Vec<TopoOp>,
}
