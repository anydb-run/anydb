//! Error types for PostgreSQL C-ABI extension loading and execution.

use core::result::Result as StdResult;
use std::io;

use anydb_plugin_core::{
  err_sqlstate,
  plugin_err,
  sqlstate::{
    SQLSTATE_DATA_EXCEPTION, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_PARAMETER_VALUE,
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_UNDEFINED_OBJECT,
  },
};
use anydb_spi_plugin::PluginErr;
use thiserror::Error;

use crate::err_table::PgDiag;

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
      AbiError::PgError(diag) => plugin_err(diag.sqlstate, diag.message),
      AbiError::ControlParse(msg) | AbiError::ScriptExec(msg) => {
        plugin_err(SQLSTATE_DATA_EXCEPTION, msg)
      }
      AbiError::DynamicLoad(msg) | AbiError::MagicMismatch(msg) => {
        plugin_err(SQLSTATE_UNDEFINED_OBJECT, msg)
      }
      AbiError::UnsupportedType(msg) => plugin_err(SQLSTATE_FEATURE_NOT_SUPPORTED, msg),
      AbiError::Guc(msg) => plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, msg),
      AbiError::Memory(msg) => plugin_err(SQLSTATE_PROGRAM_LIMIT_EXCEEDED, msg),
      AbiError::Io(io_err) => plugin_err(SQLSTATE_UNDEFINED_OBJECT, io_err.to_string()),
    }
  }
}

impl From<PluginErr> for AbiError {
  fn from(err: PluginErr) -> Self {
    Self::PgError(Box::new(PgDiag::new(err_sqlstate(&err), err.to_string())))
  }
}
