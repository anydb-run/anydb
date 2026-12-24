//! Structured error types for protocol modules, teardown hooks, and event emission.

use core::mem::size_of;

use thiserror::Error;

/// Structured protocol SPI error kept within `<= 24` bytes for hot return paths.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ProtoErr {
  /// Invalid module, listener, or event configuration.
  #[error("invalid protocol config: {0}")]
  InvalidConfig(Box<str>),
  /// Event emission failed before durability or delivery.
  #[error("event emit failed: {0}")]
  EmitFailed(Box<str>),
}

/// Convenience result alias for `anydb_spi_proto` operations.
pub type ProtoResult<T> = Result<T, ProtoErr>;

const _: () = assert!(size_of::<ProtoErr>() <= 24);
