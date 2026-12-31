//! Failure of one cross-core mesh operation.

use core::result::Result as CoreResult;
use std::io;

use hio_trait::{ErrorKind, IoError};
use thiserror::Error;

/// Why a mesh matrix, inbox or wake gate rejected an operation.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum MeshError {
  /// The destination core ring cannot accept another element.
  #[error("core {core} queue is full")]
  QueueFull {
    /// Destination core whose ring is full.
    core: usize,
  },
  /// A core index falls outside the configured `0..core_cnt` range.
  #[error("core {core} is outside 0..{core_cnt}")]
  InvalidCore {
    /// The rejected core index.
    core: usize,
    /// Number of cores in the mesh.
    core_cnt: usize,
  },
  /// The opposite endpoint closed the channel.
  #[error("channel closed")]
  ChannelClosed,
  /// A task panicked while running on its target core.
  #[error("task panicked")]
  TaskPanicked,
  /// A mesh matrix or wake matrix requires at least one core.
  #[error("core count must be greater than zero")]
  ZeroCore,
  /// A lazy SPSC ring requires a non-zero capacity.
  #[error("ring capacity must be greater than zero")]
  ZeroRingCap,
  /// Squaring the core count for the matrix footprint overflows `usize`.
  #[error("core count {core_cnt} squared overflows usize")]
  Overflow {
    /// Core count whose square overflows.
    core_cnt: usize,
  },
  /// A core count exceeds the 65536-slot grid a [`hio_trait::CoreId`] can
  /// address.
  #[error("core count {core_cnt} exceeds the 65536 grid limit")]
  CoreLimit {
    /// Core count that was rejected.
    core_cnt: usize,
  },
  /// One or more shards failed to initialize during cluster startup.
  #[error("shard initialization failed: {reason}")]
  InitFailed {
    /// Display of the first underlying failure recorded during startup.
    reason: String,
    /// Portable classification of the first failure.
    ///
    /// A driver failure keeps its exact kind; a shard constructor whose error
    /// type carries no classification reports [`ErrorKind::Other`].
    kind: ErrorKind,
    /// Driver failure that stopped the startup, when one was reported.
    ///
    /// A shard constructor error type has no `Error` bound, so only a driver
    /// failure can be preserved as the error source.
    #[source]
    source: Option<IoError>,
  },
  /// The backend could not deliver a wake to the target core.
  ///
  /// The message that triggered the wake is already published; the caller may
  /// retry the notification (not the publication).
  #[error("wake failed: {0}")]
  WakeFailed(#[from] IoError),
}

/// Folds a mesh failure into an `io::Error`, keeping its classification and
/// source chain instead of collapsing every failure into `Other`.
impl From<MeshError> for io::Error {
  fn from(err: MeshError) -> Self {
    let kind = match &err {
      // A full ring is the transient "try again" case of the mesh.
      MeshError::QueueFull { .. } => io::ErrorKind::WouldBlock,
      // Every rejected construction parameter is caller input.
      MeshError::InvalidCore { .. }
      | MeshError::ZeroCore
      | MeshError::ZeroRingCap
      | MeshError::CoreLimit { .. }
      | MeshError::Overflow { .. } => io::ErrorKind::InvalidInput,
      // A closed channel behaves like writing into a closed pipe.
      MeshError::ChannelClosed => io::ErrorKind::BrokenPipe,
      // A panicked task has no closer standard equivalent.
      MeshError::TaskPanicked => io::ErrorKind::Other,
      MeshError::InitFailed { kind, .. } => kind.to_std(),
      MeshError::WakeFailed(err) => err.kind().to_std(),
    };
    io::Error::new(kind, err)
  }
}

/// Convenience alias shared by every mesh primitive.
pub type Result<T> = CoreResult<T, MeshError>;
