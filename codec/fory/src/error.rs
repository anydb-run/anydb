//! Codec, split and frame failures.

use core::result;

use thiserror::Error;

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// One codec failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Payload bytes are truncated or malformed.
  #[error("corrupt payload: {0}")]
  Corrupt(&'static str),

  /// Wire type is outside the supported subset.
  #[error("unsupported wire type {0}")]
  UnsupportedType(u32),

  /// Schema is incomplete or inconsistent.
  #[error("schema: {0}")]
  Schema(&'static str),

  /// Value does not match the declared field type.
  #[error("value: {0}")]
  Value(&'static str),

  /// Split or reassembly failure.
  #[error("split: {0}")]
  Split(&'static str),

  /// Compression frame failure.
  #[error("frame: {0}")]
  Frame(&'static str),
}
