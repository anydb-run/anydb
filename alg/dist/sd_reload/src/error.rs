//! Error types for graceful reload, systemd notifications, and in-place re-exec.

use core::result;
use std::io;

use thiserror::Error;

/// Errors returned by `sd_reload`.
#[derive(Debug, Error)]
pub enum Error {
  /// Operating system or socket I/O failure.
  #[error(transparent)]
  Io(#[from] io::Error),
  /// `NOTIFY_SOCKET` value is not a valid Unix socket path.
  #[error("invalid NOTIFY_SOCKET value")]
  InvalidSocket,
  /// Inherited descriptor does not have the expected `SO_TYPE`.
  #[error("unexpected socket type {actual:?}: expected {expected}")]
  UnexpectedSocketType {
    /// Expected `SO_TYPE` name.
    expected: &'static str,
    /// Observed `SO_TYPE` numeric value when available.
    actual: Option<i32>,
  },
  /// Target executable path for in-place re-exec is missing or not a file.
  #[error("invalid executable path for re-exec")]
  InvalidBinPath,
  /// Active requests did not finish before the drain deadline elapsed.
  #[error("drain timed out with {remaining} in-flight task(s)")]
  DrainTimeout {
    /// Number of guards still active when the timeout expired.
    remaining: usize,
  },
  /// Current platform does not support the requested Unix operation.
  #[error("unsupported platform")]
  UnsupportedPlatform,
}

/// Convenience result alias using [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
