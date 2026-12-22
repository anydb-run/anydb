//! Structured error types for plugin registration, loading, and execution.

use core::mem::size_of;

use thiserror::Error;

/// SQLSTATE-tagged diagnostic carried behind a boxed pointer in [`PluginErr`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginDiag {
  /// Five-character SQLSTATE code.
  pub sqlstate: &'static str,
  /// Human-readable error message.
  pub msg: Box<str>,
}

impl PluginDiag {
  /// Builds one SQLSTATE-tagged plugin diagnostic.
  #[inline]
  #[must_use]
  pub fn new(sqlstate: &'static str, msg: impl Into<Box<str>>) -> Self {
    Self {
      sqlstate,
      msg: msg.into(),
    }
  }
}

/// Structured plugin error kept within `<= 24` bytes for hot return paths.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum PluginErr {
  /// Target extension, function, operator, or type was not found.
  #[error("plugin object not found: {0}")]
  NotFound(Box<str>),
  /// Extension or object with the same canonical name is already registered.
  #[error("plugin object already exists: {0}")]
  AlreadyExists(Box<str>),
  /// Malformed `.control`, manifest, or install definition.
  #[error("invalid plugin definition: {0}")]
  InvalidDef(Box<str>),
  /// Dynamic library load or symbol lookup failure.
  #[error("plugin dynamic load error: {0}")]
  DynamicLoad(Box<str>),
  /// ABI magic or version compatibility check failed.
  #[error("incompatible plugin ABI magic: {0}")]
  MagicMismatch(Box<str>),
  /// Unsupported or unconvertible SQL datum at a plugin boundary.
  #[error("unsupported plugin type: {0}")]
  UnsupportedType(Box<str>),
  /// Extension GUC lookup or update was rejected.
  #[error("plugin GUC error: {0}")]
  Guc(Box<str>),
  /// Plugin memory allocation or handle validation failed.
  #[error("plugin memory error: {0}")]
  Memory(Box<str>),
  /// Install, upgrade, or internal SQL script execution failed.
  #[error("plugin script error: {0}")]
  ScriptExec(Box<str>),
  /// Underlying filesystem or I/O failure.
  #[error("plugin I/O error: {0}")]
  Io(Box<str>),
  /// Function invocation supplied an incompatible argument count.
  #[error("plugin function expects {expected} argument(s), got {actual}")]
  ArityMismatch {
    /// Minimum or exact expected argument count.
    expected: u32,
    /// Actual argument count passed by the caller.
    actual: u32,
  },
  /// Calling statement or plugin execution was cancelled via `AbortToken`.
  #[error("plugin execution aborted")]
  Aborted,
  /// SQLSTATE-tagged diagnostic raised by an extension.
  #[error("{}", .0.msg)]
  Diag(Box<PluginDiag>),
}

impl PluginErr {
  /// Wraps a SQLSTATE code and message into [`PluginErr::Diag`].
  #[inline]
  #[must_use]
  pub fn diag(sqlstate: &'static str, msg: impl Into<Box<str>>) -> Self {
    Self::Diag(Box::new(PluginDiag::new(sqlstate, msg)))
  }

  /// Builds an [`PluginErr::ArityMismatch`] from `usize` counts, saturating at `u32::MAX`.
  #[inline]
  #[must_use]
  pub fn arity_mismatch(expected: usize, actual: usize) -> Self {
    Self::ArityMismatch {
      expected: u32::try_from(expected).unwrap_or(u32::MAX),
      actual: u32::try_from(actual).unwrap_or(u32::MAX),
    }
  }
}

/// Convenience result alias for `anydb_spi_plugin` operations.
pub type PluginResult<T> = Result<T, PluginErr>;

const _: () = assert!(size_of::<PluginErr>() <= 24);
