//! Structured failures of the protocol-agnostic sharded GIN engine.

use core::result;
use std::io;

use anydb_base::{SQLSTATE_DATA_EXCEPTION, SQLSTATE_INTERNAL_ERROR, SQLSTATE_SYNTAX_ERROR};
use anydb_fts_core::TsError;
use thiserror::Error;

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised by the GIN search engine.
#[derive(Debug, Error)]
pub enum Error {
  /// Multilingual FTS kernel syntax or codec error.
  #[error(transparent)]
  Ts(#[from] TsError),

  /// A stored posting-list or document row does not follow its layout.
  #[error("corrupt full-text row: {0}")]
  CorruptRow(&'static str),

  /// A compressed posting-list bitmap cannot be decoded.
  #[error("corrupt posting-list bitmap: {0}")]
  Bitmap(#[from] io::Error),

  /// The secondary-index key layout rejected the physical identity.
  #[error(transparent)]
  Index(#[from] anydb_index::Error),

  /// The table store rejected a transaction operation.
  #[error(transparent)]
  Store(#[from] anydb_store::Error),

  /// The shared document-id sequence could not allocate a number.
  #[error(transparent)]
  AutoId(#[from] anydb_autoid::AutoIdErr),

  /// A document number does not fit the unsigned key suffix.
  #[error("GIN document number {0} is out of range")]
  GinDocId(i64),

  /// The caller-supplied allocator adapter rejected the request.
  #[error("GIN document number allocation failed: {0}")]
  Alloc(Box<str>),
}

impl Error {
  /// PostgreSQL SQLSTATE exposed by the server layer.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::Ts(TsError::Syntax(_)) => SQLSTATE_SYNTAX_ERROR,
      Self::Ts(_) => SQLSTATE_DATA_EXCEPTION,
      Self::Index(err) => err.sqlstate(),
      Self::Store(err) => err.sqlstate(),
      Self::AutoId(err) => err.sqlstate(),
      Self::CorruptRow(_) | Self::Bitmap(_) | Self::GinDocId(_) | Self::Alloc(_) => {
        SQLSTATE_INTERNAL_ERROR
      }
    }
  }

  /// Whether the caller may retry the whole statement.
  #[inline]
  pub fn is_retryable(&self) -> bool {
    matches!(self, Self::Store(err) if err.is_retryable())
  }
}
