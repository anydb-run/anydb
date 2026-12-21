//! Error types for cluster topology and override table mutations.

use anydb_cluster_hash::NodeId;
use anydb_obj_api::Epoch;
use thiserror::Error;

use crate::types::MemberState;

/// Error returned by [`crate::TopoView`].
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum TopoErr {
  /// Mutation presented an epoch that does not advance past the current state.
  #[error("stale epoch {incoming}, current is {current}")]
  StaleEpoch {
    /// Current epoch recorded locally.
    current: Epoch,
    /// Incoming epoch that was rejected.
    incoming: Epoch,
  },
  /// Requested member lifecycle state transition is disallowed.
  #[error("invalid member transition from {from:?} to {to:?}")]
  InvalidTransition {
    /// Existing member state.
    from: MemberState,
    /// Requested target state.
    to: MemberState,
  },
  /// Referenced member does not exist in the topology view.
  #[error("member {0} not found")]
  MemberNotFound(NodeId),
  /// Hot prefix override key cannot be empty.
  #[error("override prefix cannot be empty")]
  EmptyPrefix,
  /// Member network address cannot be empty.
  #[error("member address cannot be empty")]
  EmptyAddr,
}

/// Result alias for topology operations.
pub type TopoResult<T> = Result<T, TopoErr>;
