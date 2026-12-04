//! Structured failures of full-text search, row-level security and `NOTIFY`.

use core::result;
use std::io;

use anydb_base::{SQLSTATE_DATA_EXCEPTION, SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_SYNTAX_ERROR};
use anydb_fts_core::TsError;
use thiserror::Error;

/// Result alias carrying [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;

/// Failure raised by one of the three tier-2 subsystems.
#[derive(Debug, Error)]
pub enum Error {
  /// A `tsvector` or `tsquery` literal is malformed.
  #[error("full-text syntax error: {0}")]
  TsSyntax(&'static str),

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

  /// Catalog metadata is inconsistent with the request.
  #[error(transparent)]
  Catalog(#[from] anydb_catalog::Error),

  /// A row-level security policy rejected the new row.
  #[error("row-level security policy {policy_id} rejected the row")]
  RlsViolation {
    /// Identifier of the policy that failed its `WITH CHECK` expression.
    policy_id: u64,
  },

  /// A row-level security table has no permissive policy for the command.
  #[error("row-level security denies every row for this command")]
  RlsDefaultDeny,

  /// A policy expression refers to a predicate the caller did not evaluate.
  #[error("row-level security predicate {0:?} has no value")]
  MissingPredicate(Box<str>),

  /// A `NOTIFY` payload exceeds the PostgreSQL limit.
  #[error("NOTIFY payload is {len} bytes, the maximum is {max}")]
  PayloadTooLong {
    /// Observed payload length.
    len: usize,
    /// Maximum accepted length.
    max: usize,
  },

  /// A `LISTEN`/`NOTIFY` channel name exceeds the PostgreSQL limit or is empty.
  #[error("invalid notification channel {name:?}")]
  InvalidChannel {
    /// Rejected channel name.
    name: Box<str>,
  },

  /// A channel or payload contains an embedded NUL byte.
  #[error("notification {field} contains a NUL byte")]
  EmbeddedNul {
    /// Offending field name.
    field: &'static str,
  },

  /// A savepoint name does not exist in the notification overlay.
  #[error("notification savepoint does not exist")]
  MissingSavepoint,

  /// The savepoint stack already reached its depth limit.
  #[error("notification savepoint depth limit reached")]
  SavepointDepth,

  /// The cross-core wake matrix rejected a core index.
  #[error(transparent)]
  Mesh(#[from] hio_mesh::MeshError),

  /// The reactor wake handle failed.
  #[error("worker reactor wake failed")]
  Wake,
}

impl Error {
  /// PostgreSQL SQLSTATE exposed by the server layer.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::RlsViolation { .. } | Self::RlsDefaultDeny => SQLSTATE_INSUFFICIENT_PRIVILEGE,
      Self::TsSyntax(_) | Self::Ts(TsError::Syntax(_)) => SQLSTATE_SYNTAX_ERROR,
      Self::Index(err) => err.sqlstate(),
      Self::Store(err) => err.sqlstate(),
      Self::Catalog(err) => err.sqlstate(),
      _ => SQLSTATE_DATA_EXCEPTION,
    }
  }

  /// Whether the caller may retry the whole statement.
  #[inline]
  pub fn is_retryable(&self) -> bool {
    matches!(self, Self::Store(err) if err.is_retryable())
  }
}
