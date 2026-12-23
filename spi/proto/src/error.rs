//! Structured error types for protocol modules, teardown hooks, and event emission.

use core::mem::size_of;

use anydb_spi_net::NetErr;
use anydb_spi_type::{DeadlineMs, EngineId};
use thiserror::Error;

/// Structured protocol SPI error kept within `<= 24` bytes for hot return paths.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ProtoErr {
  /// Target protocol module, tenant namespace, or event route was not found.
  #[error("protocol object not found: {0}")]
  NotFound(Box<str>),
  /// Protocol module or resource is already registered.
  #[error("protocol object already exists: {0}")]
  AlreadyExists(Box<str>),
  /// Invalid module, listener, or event configuration.
  #[error("invalid protocol config: {0}")]
  InvalidConfig(Box<str>),
  /// Engine identifier is not supported by the current runtime assembly.
  #[error("unsupported engine id: {0}")]
  UnsupportedEngine(EngineId),
  /// Tenant or database teardown hook failed.
  #[error("destroy failed: {0}")]
  DestroyFailed(Box<str>),
  /// Event emission failed before durability or delivery.
  #[error("event emit failed: {0}")]
  EmitFailed(Box<str>),
  /// Trigger hop chain exceeded the configured maximum depth.
  #[error("trigger hop depth {hop_depth} exceeded limit {max_depth}")]
  HopLimitExceeded {
    /// Current hop depth observed on the incoming trigger context.
    hop_depth: u8,
    /// Effective depth ceiling enforced for the rule.
    max_depth: u8,
  },
  /// Operation exceeded the caller-supplied millisecond deadline.
  #[error("deadline exceeded at {deadline_ms}ms")]
  DeadlineExceeded {
    /// Deadline observed when the operation timed out.
    deadline_ms: DeadlineMs,
  },
  /// Teardown or registration conflicted with an in-flight state transition.
  #[error("protocol state conflict: {0}")]
  Conflict(Box<str>),
  /// Transparently forwarded transport/network SPI error.
  #[error(transparent)]
  Net(Box<NetErr>),
}

impl From<NetErr> for ProtoErr {
  #[inline]
  fn from(err: NetErr) -> Self {
    Self::Net(Box::new(err))
  }
}

/// Convenience result alias for `anydb_spi_proto` operations.
pub type ProtoResult<T> = Result<T, ProtoErr>;

const _: () = assert!(size_of::<ProtoErr>() <= 24);
