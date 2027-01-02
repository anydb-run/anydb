//! Error types for cluster topology and override table mutations.

use core::mem::size_of;

use anydb_spi_cluster::MemberState;
use anydb_spi_type::{Epoch, NodeId, TopoVer};
use thiserror::Error;

/// Error returned by [`crate::TopoView`].
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum TopoErr {
  /// Mutation presented an epoch that does not advance past or match the expected state.
  #[error("stale epoch {incoming}, expected {current}")]
  StaleEpoch {
    /// Expected or authoritative resource epoch recorded locally.
    current: Epoch,
    /// Incoming epoch that was rejected.
    incoming: Epoch,
  },
  /// Mutation presented a topology version that does not match the current authoritative view.
  #[error("stale topology version {incoming}, current is {current}")]
  StaleVer {
    /// Current authoritative topology version.
    current: TopoVer,
    /// Incoming expected version that was rejected.
    incoming: TopoVer,
  },
  /// Member command or heartbeat carried a stale or mismatched process incarnation.
  #[error("stale incarnation {incoming}, current is {current}")]
  StaleIncarnation {
    /// Current incarnation recorded locally.
    current: u64,
    /// Incoming incarnation that was rejected.
    incoming: u64,
  },
  /// Requested member lifecycle state transition is disallowed.
  #[error("invalid member transition from {from:?} to {to:?}")]
  InvalidTransition {
    /// Existing member state.
    from: MemberState,
    /// Requested target state.
    to: MemberState,
  },
  /// Member ready roles exceed configured startup roles.
  #[error("invalid member role mask: {0}")]
  InvalidRole(&'static str),
  /// Referenced member does not exist in the topology view.
  #[error("member {0} not found")]
  MemberNotFound(NodeId),
  /// Referenced member is currently `Down` and cannot accept same-incarnation updates.
  #[error("member {0} is down")]
  MemberDown(NodeId),
  /// Targeted override entry does not exist.
  #[error("override target not found")]
  OverrideNotFound,
  /// Override mutation preconditions (such as matching owner or distinct redirect target) failed.
  #[error("invalid override operation: {0}")]
  InvalidOverride(&'static str),
  /// Hot prefix override key cannot be empty.
  #[error("override prefix cannot be empty")]
  EmptyPrefix,
  /// Member endpoint set failed validation.
  #[error("invalid member endpoint: {0}")]
  InvalidEndpoint(&'static str),
  /// Incremental delta window cannot satisfy `requested`; snapshot installation is required.
  #[error("snapshot required: requested ver {requested}, local ver {current}")]
  SnapshotRequired {
    /// Current local topology version.
    current: TopoVer,
    /// Requested starting topology version.
    requested: TopoVer,
  },
  /// Out-of-order delta exceeds the bounded reorder window; caller must catch up.
  #[error(
    "topology catch-up required: local ver {current}, incoming ver {incoming}, max window {window}"
  )]
  NeedCatchUp {
    /// Current contiguous local topology version.
    current: TopoVer,
    /// Incoming out-of-order delta version that exceeded the window.
    incoming: TopoVer,
    /// Configured reorder window limit (`max_delta_log`).
    window: usize,
  },
  /// Topology delta batch exceeds the maximum allowed byte size.
  #[error("topology delta batch exceeds byte limit: {byte_len} > {max_byte}")]
  BatchTooLarge {
    /// Actual batch byte size.
    byte_len: usize,
    /// Maximum allowed batch byte size.
    max_byte: usize,
  },
  /// Snapshot payload failed consistency validation.
  #[error("invalid topology snapshot: {0}")]
  InvalidSnapshot(&'static str),
  /// Binary snapshot or delta decoding failed.
  #[error("topology codec error: {0}")]
  Codec(&'static str),
  /// Underlying consistent hashing ring error.
  #[error(transparent)]
  Hash(#[from] memento_hash::Error),
}

/// Result alias for topology operations.
pub type TopoResult<T> = Result<T, TopoErr>;

const _: () = assert!(size_of::<TopoErr>() <= 96);
