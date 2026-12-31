use core::result;

use thiserror::Error;

/// Filter construction and layout errors.
#[derive(Error, Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// Input hash_li are not strictly increasing, or contain duplicates.
  #[error("hash_li must be sorted and distinct")]
  NotSorted,
  /// Construction failed after the retry budget.
  #[error("filter construction failed")]
  BuildFailed,
  /// Input contains more key_li than the 32-bit layout can address.
  #[error("too many keys")]
  TooLarge,
  /// Descriptor fields are inconsistent.
  #[error("invalid filter layout")]
  InvalidLayout,
  /// Fingerprint bytes do not match the descriptor.
  #[error("fingerprint length mismatch")]
  LengthMismatch,
}

pub type Result<T> = result::Result<T, Error>;
