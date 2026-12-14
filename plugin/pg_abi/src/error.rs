//! Error types for PostgreSQL C-ABI extension loading and execution.

use core::result::Result as StdResult;
use std::io;

use anydb_pg_err::{
  PgDiag, SQLSTATE_DATA_EXCEPTION, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_UNDEFINED_OBJECT,
};
use anydb_plugin_spi::PluginErr;
use thiserror::Error;

/// Compact result type used inside `anydb_pg_abi`.
pub type Result<T> = StdResult<T, AbiError>;

/// Failures raised while discovering, loading, or executing native PG C-ABI extensions.
#[derive(Debug, Error)]
pub enum AbiError {
  /// Filesystem read/lookup error.
  #[error(transparent)]
  Io(#[from] io::Error),

  /// Malformed `.control` or install `.sql` file.
  #[error("invalid extension definition: {0}")]
  ControlParse(String),

  /// `dlopen` / `dlsym` failure.
  #[error("dynamic library error: {0}")]
  DynamicLoad(String),

  /// `Pg_magic_func` ABI check failure.
  #[error("incompatible extension ABI magic: {0}")]
  MagicMismatch(String),

  /// Extension invoked `ereport(ERROR, ...)` / `elog(ERROR, ...)`.
  #[error("{}", .0.message)]
  PgError(Box<PgDiag>),

  /// Unsupported or unconvertible SQL datum across the C-ABI boundary.
  #[error("unsupported C-ABI type conversion: {0}")]
  UnsupportedType(String),

  /// Extension GUC rejected by its native target or session host.
  #[error("extension GUC error: {0}")]
  Guc(String),

  /// PostgreSQL memory context allocation or handle validation failed.
  #[error("PostgreSQL memory context error: {0}")]
  Memory(String),

  /// Install or upgrade script failure.
  #[error("extension script error: {0}")]
  ScriptExec(String),
}

impl From<AbiError> for PluginErr {
  fn from(err: AbiError) -> Self {
    match err {
      AbiError::PgError(diag) => diag,
      AbiError::ControlParse(msg) | AbiError::ScriptExec(msg) => {
        Box::new(PgDiag::new(SQLSTATE_DATA_EXCEPTION, msg))
      }
      AbiError::DynamicLoad(msg) | AbiError::MagicMismatch(msg) => {
        Box::new(PgDiag::new(SQLSTATE_UNDEFINED_OBJECT, msg))
      }
      AbiError::UnsupportedType(msg) => Box::new(PgDiag::new(SQLSTATE_FEATURE_NOT_SUPPORTED, msg)),
      AbiError::Guc(msg) => Box::new(PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, msg)),
      AbiError::Memory(msg) => Box::new(PgDiag::new(SQLSTATE_PROGRAM_LIMIT_EXCEEDED, msg)),
      AbiError::Io(io_err) => Box::new(PgDiag::new(SQLSTATE_UNDEFINED_OBJECT, io_err.to_string())),
    }
  }
}

impl From<PluginErr> for AbiError {
  fn from(diag: PluginErr) -> Self {
    Self::PgError(diag)
  }
}
