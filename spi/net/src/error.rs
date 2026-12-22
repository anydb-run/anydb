//! Error types for per-core transport, framing, session, and TLS reload SPIs.

use core::mem::size_of;

use hio_sync::{AbortedError, GateClosed, WatchClosed};
use thiserror::Error;

/// Failures produced by transport streams, frame codecs, idle sessions, and TLS reload watchers.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum NetErr {
  /// Transport or watcher closed before the operation completed.
  #[error("connection closed")]
  Closed,
  /// Operation was cancelled via an abort token.
  #[error("operation aborted")]
  Aborted,
  /// Operation exceeded its configured deadline or timeout.
  #[error("operation timed out")]
  TimedOut,
  /// Decoded or encoded wire frame exceeded the protocol limit.
  #[error("frame byte length too large: {byte_len}")]
  FrameTooLarge {
    /// Rejected frame byte length.
    byte_len: u32,
  },
  /// TLS handshake, record, or certificate reload failure.
  #[error("tls error: {0}")]
  Tls(Box<str>),
  /// Underlying transport I/O failure.
  #[error("io error: {0}")]
  Io(Box<str>),
  /// Wire protocol framing or state violation.
  #[error("protocol error: {0}")]
  Protocol(Box<str>),
  /// Unexpected internal networking failure.
  #[error("internal net error: {0}")]
  Internal(Box<str>),
}

/// Convenience result alias for network SPI operations.
pub type NetResult<T> = Result<T, NetErr>;

impl From<AbortedError> for NetErr {
  #[inline]
  fn from(_: AbortedError) -> Self {
    Self::Aborted
  }
}

impl From<GateClosed> for NetErr {
  #[inline]
  fn from(_: GateClosed) -> Self {
    Self::Closed
  }
}

impl From<WatchClosed> for NetErr {
  #[inline]
  fn from(_: WatchClosed) -> Self {
    Self::Closed
  }
}

const _: () = assert!(size_of::<NetErr>() <= 24);
