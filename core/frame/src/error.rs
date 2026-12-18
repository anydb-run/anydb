//! Frame failures.

use core::result;

use thiserror::Error;

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// One frame failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Compression frame is truncated, corrupt or unsupported.
  #[error("frame: {0}")]
  Frame(&'static str),
}
