use std::result;

use thiserror::Error;

/// Crate error.
#[derive(Error, Debug)]
pub enum Error {
  /// A dictionary line is malformed.
  #[error("invalid dictionary at line {line}: {reason}")]
  InvalidDictionary {
    /// One-based line number.
    line: usize,
    /// Short static reason.
    reason: &'static str,
  },

  /// A binary `.mcut` model slice is malformed or corrupted.
  #[error("invalid model: {reason}")]
  InvalidModel {
    /// Short static reason.
    reason: &'static str,
  },

  /// Failed to build a binary `.mcut` model.
  #[error("model build failed: {reason}")]
  ModelBuild {
    /// Short static reason.
    reason: &'static str,
  },
}

/// Crate result.
pub type Result<T> = result::Result<T, Error>;
