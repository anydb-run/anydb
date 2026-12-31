use std::result;

use thiserror::Error;

/// Error returned by password hashing operations.
#[derive(Error, Debug)]
pub enum Error {
  /// The supplied version byte does not map to a known parameter tier.
  #[error("unknown version: {0:#04x}")]
  UnknownVer(u8),

  /// The provided scratch buffer size does not match the version tier.
  #[error("scratch block count mismatch: expected {expected}, got {actual}")]
  ScratchMismatch { expected: usize, actual: usize },

  /// Operating system CSPRNG failure when generating a salt.
  #[error(transparent)]
  Rng(#[from] getrandom::Error),
}

/// Crate result alias.
pub type Result<T> = result::Result<T, Error>;
