//! SQLSTATE-tagged errors for the `pg_cron` extension adapter.

use anydb_spi_cron::{CronErr, CronResult};
use anydb_spi_plugin::{PluginErr, PluginResult};

/// SQLSTATE for invalid arguments or schedule expressions.
pub(crate) const SQLSTATE_INVALID_PARAMETER_VALUE: &str = "22023";
/// SQLSTATE for insufficient function or table privileges.
pub(crate) const SQLSTATE_INSUFFICIENT_PRIVILEGE: &str = "42501";
/// SQLSTATE for unsupported adapter operations.
pub(crate) const SQLSTATE_FEATURE_NOT_SUPPORTED: &str = "0A000";
/// SQLSTATE for missing cron jobs.
pub(crate) const SQLSTATE_UNDEFINED_OBJECT: &str = "42704";
/// SQLSTATE for missing databases.
pub(crate) const SQLSTATE_UNDEFINED_DATABASE: &str = "3D000";
/// SQLSTATE mirroring upstream `elog(ERROR)` diagnostics.
pub(crate) const SQLSTATE_INTERNAL_ERROR: &str = "XX000";
/// SQLSTATE for contended cron keys.
pub(crate) const SQLSTATE_LOCK_NOT_AVAILABLE: &str = "55P03";
/// SQLSTATE for fenced or conflicting transactions.
pub(crate) const SQLSTATE_TXR_REPEAT: &str = "40001";
/// SQLSTATE for exhausted counters.
pub(crate) const SQLSTATE_PROGRAM_LIMIT_EXCEEDED: &str = "54000";
/// SQLSTATE for unknown functions.
pub(crate) const SQLSTATE_UNDEFINED_FUNCTION: &str = "42883";
/// SQLSTATE for cooperative async executor refill.
const SQLSTATE_SEQUENCE_REFILL: &str = "XXS01";

/// Builds an `invalid_parameter_value` plugin diagnostic.
pub(crate) fn invalid_param(msg: impl Into<Box<str>>) -> PluginErr {
  PluginErr::diag(SQLSTATE_INVALID_PARAMETER_VALUE, msg)
}

/// Builds an `insufficient_privilege` plugin diagnostic.
pub(crate) fn insufficient_privilege(msg: impl Into<Box<str>>) -> PluginErr {
  PluginErr::diag(SQLSTATE_INSUFFICIENT_PRIVILEGE, msg)
}

/// Builds a `feature_not_supported` plugin diagnostic.
pub(crate) fn unsupported(msg: impl Into<Box<str>>) -> PluginErr {
  PluginErr::diag(SQLSTATE_FEATURE_NOT_SUPPORTED, msg)
}

/// Builds an `internal_error` diagnostic mirroring upstream `elog(ERROR)`.
pub(crate) fn internal(msg: impl Into<Box<str>>) -> PluginErr {
  PluginErr::diag(SQLSTATE_INTERNAL_ERROR, msg)
}

/// Maps an engine-neutral cron error into a SQLSTATE-tagged plugin diagnostic.
pub(crate) fn cron_plugin_err(err: CronErr) -> PluginErr {
  match err {
    CronErr::InvalidExpr(msg) => invalid_param(format!("invalid schedule: {msg}")),
    CronErr::InvalidTz => invalid_param("invalid timezone offset"),
    CronErr::InvalidParam(msg) => invalid_param(msg),
    CronErr::JobNotFound => PluginErr::diag(SQLSTATE_UNDEFINED_OBJECT, "cron job not found"),
    CronErr::EpochFenced | CronErr::ClaimFenced => PluginErr::diag(
      SQLSTATE_TXR_REPEAT,
      "cron lease fenced by a newer generation",
    ),
    CronErr::ClaimExhausted => PluginErr::diag(
      SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
      "cron claim generation exhausted",
    ),
    CronErr::KeyLocked => PluginErr::diag(SQLSTATE_LOCK_NOT_AVAILABLE, "cron key is locked"),
    CronErr::AsyncPending => PluginErr::diag(
      SQLSTATE_SEQUENCE_REFILL,
      "cron async operation staged for refill",
    ),
    CronErr::Store(msg) => {
      PluginErr::diag(SQLSTATE_INTERNAL_ERROR, format!("cron store error: {msg}"))
    }
    CronErr::Target(msg) => {
      PluginErr::diag(SQLSTATE_INTERNAL_ERROR, format!("cron target error: {msg}"))
    }
    _ => PluginErr::diag(SQLSTATE_INTERNAL_ERROR, "cron operation failed"),
  }
}

/// Maps a cron result into a plugin result through [`cron_plugin_err`].
pub(crate) fn map_cron<T>(res: CronResult<T>) -> PluginResult<T> {
  res.map_err(cron_plugin_err)
}
