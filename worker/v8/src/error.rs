//! Compact error types for the per-core V8 worker runtime.

use thiserror::Error;

/// Structured V8 runtime error kept compact (`<= 96` bytes).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum V8Err {
  /// JavaScript or ESM compilation failed.
  #[error("v8 compile error: {0}")]
  Compile(Box<str>),
  /// Uncaught JavaScript or WebAssembly exception.
  #[error("v8 runtime error: {0}")]
  Runtime(Box<str>),
  /// Execution was forcefully interrupted via `terminate_execution`.
  #[error("v8 execution terminated")]
  Terminated,
  /// Isolate hit its configured heap limit.
  #[error("v8 memory limit reached")]
  MemoryLimit,
  /// Expected module export (`fetch`, `trigger`, `scheduled`) was absent.
  #[error("missing worker export: {0}")]
  MissingExport(Box<str>),
  /// Host capability (`fetch`, `connect`, `sql`, `obj`) returned an error.
  #[error("host bridge error: {0}")]
  Host(Box<str>),
  /// Module bundle or specifier resolution failed.
  #[error("invalid module: {0}")]
  InvalidModule(Box<str>),
  /// Payload serialization or deserialization failed.
  #[error("codec error: {0}")]
  Codec(Box<str>),
}

/// Convenience result alias for V8 runtime operations.
pub type V8Result<T> = Result<T, V8Err>;
