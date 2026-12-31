//! Structured failures of the protocol-agnostic sharded GIN engine.

use core::result;
use std::io;

use anydb_base::{
  Error as AnydbBaseError, SQLSTATE_DATA_CORRUPTED, SQLSTATE_DATA_EXCEPTION,
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_SYNTAX_ERROR, SqlDiag, TimeoutKind,
};
use anydb_index::Error as AnydbIndexError;
use anydb_spi_kv::KvErr;
use fts_kernel::TsError;
use posting_shard::ShardErr;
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

  /// A statement, lock or transaction deadline expired between batches.
  #[error("{0}")]
  Timeout(TimeoutKind),

  /// A document number does not fit the unsigned key suffix.
  #[error("GIN document number {0} is out of range")]
  GinDocId(i64),

  /// A shard identifier does not fit the 48-bit key suffix.
  #[error("GIN shard id {0} is out of range")]
  ShardId(u64),

  /// A delta offset does not fit the 16-bit shard-local suffix.
  #[error("GIN delta document offset {0} is out of range")]
  DeltaOffset(u32),

  /// A delta row was written in a key layout this build does not implement.
  #[error("unsupported GIN delta key layout version {0}")]
  DeltaKeyVersion(u8),

  /// A stored row carries a codec this build does not implement.
  #[error("unsupported GIN row codec {0}")]
  UnsupportedCodec(u8),

  /// The store returned a different number of slots than requested.
  #[error("GIN batch read expected {expected} slots, got {actual}")]
  BatchSize { expected: usize, actual: usize },

  /// The caller-supplied allocator adapter rejected the request.
  #[error("GIN document number allocation failed: {0}")]
  Alloc(Box<str>),

  /// The compiled postfix query underflowed the evaluator stack.
  #[error("malformed full-text query program")]
  InvalidQuery,
}

const fn kv_err_is_retryable(err: &KvErr) -> bool {
  matches!(
    err,
    KvErr::Conflict
      | KvErr::KeyLocked
      | KvErr::KeyNotFound
      | KvErr::StaleEpoch { .. }
      | KvErr::Unavailable(_)
  )
}

const fn kv_err_timeout_kind(err: &KvErr) -> Option<TimeoutKind> {
  match err {
    KvErr::LockTimeout => Some(TimeoutKind::Lock),
    _ => None,
  }
}

impl From<ShardErr> for Error {
  #[inline]
  fn from(err: ShardErr) -> Self {
    match err {
      ShardErr::Corrupt(detail) => Self::CorruptRow(detail),
      ShardErr::UnsupportedCodec(codec) => Self::UnsupportedCodec(codec),
      ShardErr::OffsetOutOfRange { .. } => Self::CorruptRow("posting shard document offset"),
      ShardErr::ShardLimitExceeded { chunk_cnt, .. } => Self::ShardId(chunk_cnt),
    }
  }
}

impl From<AnydbBaseError> for Error {
  #[inline]
  fn from(err: AnydbBaseError) -> Self {
    match err {
      AnydbBaseError::Timeout(kind) => Self::Timeout(kind),
      _ => Self::Timeout(TimeoutKind::Statement),
    }
  }
}

impl Error {
  /// PostgreSQL SQLSTATE exposed by the server layer.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::Ts(TsError::Syntax(_)) | Self::InvalidQuery => SQLSTATE_SYNTAX_ERROR,
      Self::Ts(_) => SQLSTATE_DATA_EXCEPTION,
      Self::Index(err) => err.sqlstate(),
      Self::Store(err) => err.sqlstate(),
      Self::AutoId(err) => err.sqlstate(),
      Self::Timeout(kind) => kind.sqlstate(),
      Self::CorruptRow(_)
      | Self::Bitmap(_)
      | Self::DeltaKeyVersion(_)
      | Self::UnsupportedCodec(_) => SQLSTATE_DATA_CORRUPTED,
      Self::GinDocId(_)
      | Self::ShardId(_)
      | Self::DeltaOffset(_)
      | Self::BatchSize { .. }
      | Self::Alloc(_) => SQLSTATE_INTERNAL_ERROR,
    }
  }

  /// Whether the caller may retry the whole statement.
  pub fn is_retryable(&self) -> bool {
    match self {
      Self::Store(err) => err.is_retryable(),
      Self::AutoId(err) => err.is_retryable(),
      Self::Index(err) => match err {
        AnydbIndexError::Kv(kv) => kv_err_is_retryable(kv),
        AnydbIndexError::Catalog(cat) => cat.is_retryable(),
        _ => false,
      },
      _ => false,
    }
  }

  /// Timeout kind carried by the wrapped storage or sequence failure, if any.
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Store(err) => err.timeout_kind(),
      Self::AutoId(err) => err.timeout_kind(),
      Self::Timeout(kind) => Some(*kind),
      Self::Index(err) => match err {
        AnydbIndexError::Kv(kv) => kv_err_timeout_kind(kv),
        AnydbIndexError::Catalog(err) => err.timeout_kind(),
        _ => None,
      },
      _ => None,
    }
  }

  /// Protocol-neutral diagnostic carrying the exact wire fields.
  pub fn to_diag(&self) -> SqlDiag {
    match self {
      Self::Store(err) => err.to_diag(),
      Self::Index(err) => err.to_diag(),
      _ => SqlDiag::new(self.sqlstate(), self.to_string()),
    }
  }
}
