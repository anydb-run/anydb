//! Typed errors for object metadata layout operations.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

/// Result alias for object metadata layout operations.
pub type Result<T> = CoreResult<T, Error>;

/// Layout error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
  /// Invalid logical argument.
  InvalidArg(&'static str),
  /// Key was not a member of the expected subdomain.
  InvalidKey,
  /// Value decoding failed.
  Decode,
  /// Referenced blob or pack does not exist.
  NotFound,
  /// Bucket notification projection failed.
  Notify(Box<str>),
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::InvalidArg(reason) => write!(f, "object metadata argument error: {reason}"),
      Self::InvalidKey => f.write_str("object metadata key outside expected subdomain"),
      Self::Decode => f.write_str("object metadata value decode failed"),
      Self::NotFound => f.write_str("object metadata reference not found"),
      Self::Notify(reason) => write!(f, "bucket notification error: {reason}"),
    }
  }
}

impl CoreError for Error {}
