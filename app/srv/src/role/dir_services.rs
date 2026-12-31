//! Directory service validation and worker limit resolution.

use anydb_spi_type::EngineId;

use super::{
  DEFAULT_COMPACT_POLL_MS, DEFAULT_WORKER_MAX_WORKERS, DEFAULT_WORKER_MEM_LIMIT_MB,
  DEFAULT_WORKER_REFRESH_MS, DEFAULT_WORKER_TIMEOUT_MS,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
};

/// Presence flags for `s3.nt` fields not yet supported by the embedded S3 gateway.
pub(crate) struct S3UnsupportedFields {
  pub(crate) tls_listen: bool,
  pub(crate) tls_override: bool,
  pub(crate) region: bool,
  pub(crate) inline_max_byte: bool,
  pub(crate) pack_volume_byte: bool,
  pub(crate) storage_class_li: bool,
}

/// Rejects `s3.nt` fields that the embedded S3 gateway does not yet support.
pub(crate) fn reject_unsupported_s3_fields(fields: S3UnsupportedFields) -> Result<()> {
  for (present, field) in [
    (fields.tls_listen, "tls_listen"),
    (fields.tls_override, "tls override"),
    (fields.region, "region"),
    (fields.inline_max_byte, "inline_max_byte"),
    (fields.pack_volume_byte, "pack_volume_byte"),
    (fields.storage_class_li, "storage_class_li"),
  ] {
    if present {
      return Err(Error::Invalid(format!(
        "s3.nt {field} is not yet supported by the embedded S3 gateway"
      )));
    }
  }
  Ok(())
}

/// Validates `cfg.dir_services` and related polling intervals, rejecting unimplemented fields
/// instead of silently ignoring them (`SY1_42`).
///
/// # Errors
///
/// Returns [`Error::Invalid`] when an unsupported `dir_services` option is set or when timing
/// or concurrency bounds are invalid.
pub fn validate_dir_services(cfg: &DaemonCfg) -> Result<()> {
  let svc = &cfg.dir_services;
  if cfg
    .engine_cfg(EngineId::MARIADB)
    .is_some_and(|engine| engine.enabled)
  {
    return Err(Error::Invalid(String::from(
      "mariadb engine listener is not yet implemented",
    )));
  }
  if cfg
    .engine_cfg(EngineId::ORACLE)
    .is_some_and(|engine| engine.enabled)
  {
    return Err(Error::Invalid(String::from(
      "oracle engine listener is not yet implemented",
    )));
  }
  if !svc.pool_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "obj.nt pool_li is not yet supported by node_obj storage pools",
    )));
  }
  if svc.worker.is_some() {
    let _ = worker_limits(cfg)?;
  }
  if svc.lease_ttl_ms == Some(0) {
    return Err(Error::Invalid(String::from(
      "consensus.lease_ttl_ms must be greater than zero",
    )));
  }
  if svc.heartbeat_ms == Some(0) {
    return Err(Error::Invalid(String::from(
      "consensus.heartbeat_ms must be greater than zero",
    )));
  }
  if let (Some(lease_ttl_ms), Some(heartbeat_ms)) = (svc.lease_ttl_ms, svc.heartbeat_ms)
    && lease_ttl_ms <= heartbeat_ms
  {
    return Err(Error::Invalid(String::from(
      "consensus.lease_ttl_ms must exceed consensus.heartbeat_ms",
    )));
  }
  if let Some(ref s3) = svc.s3 {
    reject_unsupported_s3_fields(S3UnsupportedFields {
      tls_listen: s3.tls_listen.is_some(),
      tls_override: s3.tls.mode != cfg.engine.tls_mode
        || s3.tls.cert != cfg.engine.shared.tls_cert
        || s3.tls.key != cfg.engine.shared.tls_key,
      region: s3.region.is_some(),
      inline_max_byte: s3.inline_max_byte.is_some(),
      pack_volume_byte: s3.pack_volume_byte.is_some(),
      storage_class_li: !s3.storage_class_li.is_empty(),
    })?;
    if s3.virtual_host_domain_li.len() > 1 {
      return Err(Error::Invalid(String::from(
        "s3.nt supports at most one virtual_host_domain_li entry",
      )));
    }
    if s3
      .virtual_host_domain_li
      .iter()
      .any(|domain| domain.trim().is_empty())
    {
      return Err(Error::Invalid(String::from(
        "s3.nt virtual_host_domain_li entries must not be empty",
      )));
    }
  }
  if let Some(ref compact) = svc.compact {
    if compact
      .work_dir
      .as_ref()
      .is_some_and(|p| p.to_string_lossy().trim().is_empty())
    {
      return Err(Error::Invalid(String::from(
        "compact.nt work_dir must not be empty",
      )));
    }
    if compact.poll_ms == 0
      || compact.heartbeat_ms == 0
      || compact.gc_grace_ms == 0
      || compact.max_job_cnt == 0
      || compact.bottommost_level == 0
    {
      return Err(Error::Invalid(String::from(
        "compact.nt poll_ms, heartbeat_ms, gc_grace_ms, max_job_cnt, and bottommost_level must be > 0",
      )));
    }
    if compact.lease_timeout_ms <= compact.heartbeat_ms {
      return Err(Error::Invalid(String::from(
        "compact.nt lease_timeout_ms must exceed heartbeat_ms",
      )));
    }
    if cfg.node.compact_poll_ms != DEFAULT_COMPACT_POLL_MS
      && cfg.node.compact_poll_ms != compact.poll_ms
    {
      return Err(Error::Invalid(String::from(
        "compact.nt poll_ms conflicts with node.compact_poll_ms",
      )));
    }
  } else if cfg.node.compact_poll_ms == 0 {
    return Err(Error::Invalid(String::from(
      "compact_poll_ms must be greater than zero",
    )));
  }
  if let Some(ref cron) = svc.cron
    && (cron.tick_ms == 0 || cron.max_concurrent == 0 || cron.refresh_ms == 0)
  {
    return Err(Error::Invalid(String::from(
      "cron.nt tick_ms, max_concurrent, and refresh_ms must be > 0",
    )));
  }
  Ok(())
}

/// Resolves effective worker limits as `(memory_budget_byte, max_workers, timeout_ms)`.
///
/// # Errors
///
/// Returns [`Error::Invalid`] when a resolved limit is zero or the memory ceiling overflows its
/// byte budget.
pub(crate) fn worker_limits(cfg: &DaemonCfg) -> Result<(u64, usize, u64)> {
  let worker = cfg.dir_services.worker.as_ref();
  let max_workers = worker.map_or(DEFAULT_WORKER_MAX_WORKERS, |w| w.max_workers);
  let mem_limit_mb = worker.map_or(DEFAULT_WORKER_MEM_LIMIT_MB, |w| w.mem_limit_mb);
  let timeout_ms = worker.map_or(DEFAULT_WORKER_TIMEOUT_MS, |w| w.timeout_ms);
  let refresh_ms = worker.map_or(DEFAULT_WORKER_REFRESH_MS, |w| w.refresh_ms);
  if max_workers == 0 || mem_limit_mb == 0 || timeout_ms == 0 || refresh_ms == 0 {
    return Err(Error::Invalid(String::from(
      "worker.nt max_workers, mem_limit_mb, timeout_ms, and refresh_ms must be > 0",
    )));
  }
  let Some(memory_budget) = mem_limit_mb.checked_mul(1024 * 1024) else {
    return Err(Error::Invalid(String::from(
      "worker.nt mem_limit_mb overflows byte limit",
    )));
  };
  Ok((memory_budget, max_workers, timeout_ms))
}

/// Resolves the configured remote worker tenant scan refresh interval in milliseconds.
#[cfg(feature = "worker_workerd")]
pub(crate) fn worker_refresh_ms(cfg: &DaemonCfg) -> u64 {
  cfg
    .dir_services
    .worker
    .as_ref()
    .map_or(DEFAULT_WORKER_REFRESH_MS, |w| w.refresh_ms)
}
