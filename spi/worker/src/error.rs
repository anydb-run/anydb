//! Structured errors for worker runtime and host capabilities.

use core::mem::size_of;

use thiserror::Error;

/// Structured worker error kept compact (`<= 24` bytes).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum WorkerErr {
  /// Invalid worker module path or subpath syntax.
  #[error("invalid worker path: {0}")]
  InvalidPath(Box<str>),
  /// Outbound destination rejected by egress policy or SSRF guard.
  #[error("egress denied: {0}")]
  EgressDenied(Box<str>),
  /// Operation exceeded its explicit timeout budget.
  #[error("operation timed out")]
  Timeout,
  /// HTTP response or payload exceeded configured byte cap.
  #[error("body exceeded {limit} bytes")]
  BodyTooLarge {
    /// Configured maximum byte limit.
    limit: usize,
  },
  /// HTTP redirect chain exceeded `max_redirect`.
  #[error("redirect limit exceeded")]
  RedirectLimit,
  /// Stream or binding called in an invalid lifecycle state.
  #[error("invalid state: {0}")]
  InvalidState(Box<str>),
  /// Network or socket transport failure.
  #[error("io error: {0}")]
  Io(Box<str>),
  /// Object storage failure.
  #[error("object store error: {0}")]
  Obj(Box<str>),
  /// KV or in-process SQL engine failure.
  #[error("database error: {0}")]
  Db(Box<str>),
  /// Execution quota exhausted.
  #[error("quota exceeded: {0}")]
  QuotaExceeded(Box<str>),
  /// Worker runtime engine execution failure.
  #[error("worker engine error: {0}")]
  Engine(Box<str>),
  /// Invalid or corrupted worker bundle artifact.
  #[error("worker bundle error: {0}")]
  Bundle(Box<str>),
  /// Causal trigger recursion exceeded `max_depth`.
  #[error("loop depth exceeded")]
  LoopDepthExceeded,
  /// Email binding or sender domain denied.
  #[error("email denied: {0}")]
  EmailDenied(Box<str>),
}

/// Convenience result alias for worker SPI calls.
pub type WorkerResult<T> = Result<T, WorkerErr>;

const _: () = assert!(size_of::<WorkerErr>() <= 24);
