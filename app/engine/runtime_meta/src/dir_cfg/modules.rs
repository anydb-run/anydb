//! Shared `.nt` storage sub-sections and optional role module schemas.

use std::path::{Path, PathBuf};

use serde::Deserialize;

use super::TlsSectionCfg;
use crate::error::{Error, Result};

/// Default worker compaction/GC poll interval in milliseconds.
pub const DEFAULT_COMPACT_POLL_MS: u64 = 1000;
/// Default worker compaction lease heartbeat cadence in milliseconds.
pub const DEFAULT_COMPACT_HEARTBEAT_MS: u64 = 2000;
/// Default worker compaction lease timeout in milliseconds.
pub const DEFAULT_COMPACT_LEASE_TIMEOUT_MS: u64 = 10_000;
/// Default orphan SST safe-GC grace window in milliseconds.
pub const DEFAULT_COMPACT_GC_GRACE_MS: u64 = 60_000;
/// Default maximum concurrent compaction jobs per worker loop.
pub const DEFAULT_COMPACT_MAX_JOB_CNT: usize = 4;
/// Default bottommost LSM level targeted by compaction worker loops.
pub const DEFAULT_COMPACT_BOTTOMMOST_LEVEL: u8 = 6;

/// Nested `.nt` keys of the storage runtime.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageFileCfg {
  /// Local storage directory path.
  pub data_dir: Option<String>,
  /// Comma separated peer node endpoints for cluster assembly.
  pub peer_endpoint_li: Option<String>,
}

/// Nested `.nt` keys of the auto-increment cache.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AutoIdFileCfg {
  /// Hard upper bound on resident windows.
  pub max_entry: Option<usize>,
  /// First prefetch step.
  pub min_step: Option<u64>,
  /// Largest 64-bit step.
  pub max_step: Option<u64>,
  /// Largest 32-bit step.
  pub max_step_i32: Option<u64>,
  /// Cache and ramp-up window.
  pub ttl_ms: Option<u64>,
}

/// Nested `.nt` keys of usage flushing.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UsageFileCfg {
  /// Milliseconds between flushes.
  pub flush_interval_ms: Option<u64>,
  /// Hourly retention in days.
  pub hourly_retention_day: Option<u32>,
  /// Daily retention in months.
  pub daily_retention_month: Option<u32>,
}

/// Nested `.nt` keys describing one physical NVMe device.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NvmeFileCfg {
  /// Directory or device path hosted on this physical NVMe device.
  pub path: String,
  /// Weighted in-flight I/O cost shared across all cores pinning onto this disk.
  pub io_budget_cost: Option<u64>,
  /// Reed-Solomon data shard count (`K`).
  pub ec_k: Option<u8>,
  /// Reed-Solomon parity shard count (`M`).
  pub ec_m: Option<u8>,
}

/// Optional `pg.nt` configuration for the PostgreSQL wire listener.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PgDirCfg {
  /// Explicit toggle; defaults to `true` when `pg.nt` is present.
  pub enabled: Option<bool>,
  /// Plaintext TCP listener address.
  pub plain_listen: Option<String>,
  /// Dedicated TLS listener address.
  pub tls_listen: Option<String>,
  /// Local Unix socket directory override.
  pub uds_dir: Option<String>,
  /// Independent TLS override inheriting `node.nt` TLS defaults.
  pub tls: Option<TlsSectionCfg>,
  /// Default statement timeout ceiling in milliseconds.
  pub default_org_timeout: Option<u64>,
}

/// One S3 storage class entry mapped in `s3.nt`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct S3StorageClassDirCfg {
  /// Storage class name (e.g. `"STANDARD"`, `"GLACIER"`).
  pub name: String,
  /// Backing object pool name.
  pub pool: Option<String>,
  /// Optional inline erasure-coding override `K+M`.
  pub ec: Option<String>,
  /// Allows wide EC when `ec` overrides `K + M > 32`.
  pub allow_wide_ec: Option<bool>,
}

/// Optional `s3.nt` configuration for the S3 object gateway.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct S3DirCfg {
  /// Explicit toggle; defaults to `true` when `s3.nt` is present.
  pub enabled: Option<bool>,
  /// Primary S3 HTTP listener alias.
  pub listen: Option<String>,
  /// Explicit plaintext listener address.
  pub plain_listen: Option<String>,
  /// Dedicated HTTPS TLS listener address.
  pub tls_listen: Option<String>,
  /// Independent TLS override inheriting `node.nt` TLS defaults.
  pub tls: Option<TlsSectionCfg>,
  /// Default S3 region name.
  pub region: Option<String>,
  /// Virtual-host base domains accepted by the gateway.
  pub virtual_host_domain_li: Option<Vec<String>>,
  /// Inline object threshold before erasure-coded chunking.
  pub inline_max_byte: Option<usize>,
  /// Pack volume target size in bytes for small-object packing.
  pub pack_volume_byte: Option<usize>,
  /// Configured S3 storage class mappings.
  pub storage_class_li: Option<Vec<S3StorageClassDirCfg>>,
}

/// Optional `valkey.nt` configuration for listener settings.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ValkeyDirCfg {
  /// Node-approved inbound replication links in tenant_id@ip:port form.
  #[serde(default)]
  pub replica_source_li: Vec<String>,
  /// Explicit toggle; defaults to `true` when `valkey.nt` is present.
  pub enabled: Option<bool>,
  /// Plaintext listener address.
  pub plain_listen: Option<String>,
  /// Dedicated TLS listener address.
  pub tls_listen: Option<String>,
  /// Independent TLS override inheriting `node.nt` TLS defaults.
  pub tls: Option<TlsSectionCfg>,
}

/// Optional listener config shared by `mariadb.nt` and `oracle.nt`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ProtocolDirCfg {
  /// Explicit toggle; defaults to `true` when the `.nt` file is present.
  pub enabled: Option<bool>,
  /// Plaintext listener address.
  pub plain_listen: Option<String>,
  /// Dedicated TLS listener address.
  pub tls_listen: Option<String>,
  /// Independent TLS override inheriting `node.nt` TLS defaults.
  pub tls: Option<TlsSectionCfg>,
}

/// Optional `compact.nt` configuration for stateless compaction/GC nodes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CompactDirCfg {
  /// Explicit toggle; defaults to `true` when `compact.nt` is present.
  pub enabled: Option<bool>,
  /// Local scratch directory used by subcompaction sorting.
  pub work_dir: Option<String>,
  /// Poll interval in milliseconds.
  pub poll_ms: Option<u64>,
  /// Lease heartbeat interval in milliseconds.
  pub heartbeat_ms: Option<u64>,
  /// Lease expiration window in milliseconds.
  pub lease_timeout_ms: Option<u64>,
  /// GC grace period before deleting obsolete SSTs.
  pub gc_grace_ms: Option<u64>,
  /// Maximum concurrent subcompaction jobs.
  pub max_job_cnt: Option<usize>,
  /// Target bottommost LSM level.
  pub bottommost_level: Option<u8>,
}

/// Fixed subdirectory of the node data directory holding compaction staging spill files.
pub const COMPACT_STAGING_SUBDIR: &str = "compact-staging";

/// Resolves the compaction staging directory from `compact.nt work_dir` and the node data directory.
///
/// An explicit `work_dir` wins; otherwise the node data directory hosts [`COMPACT_STAGING_SUBDIR`].
/// Callers reject blank values and treat `None` as an unconfigured staging directory.
#[must_use]
pub fn compact_staging_dir(work_dir: Option<&Path>, data_dir: Option<&Path>) -> Option<PathBuf> {
  match (work_dir, data_dir) {
    (Some(dir), _) if !dir.as_os_str().is_empty() => Some(dir.to_path_buf()),
    (_, Some(data)) if !data.as_os_str().is_empty() => Some(data.join(COMPACT_STAGING_SUBDIR)),
    _ => None,
  }
}

/// Resolved compaction worker configuration produced from `compact.nt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactModuleCfg {
  /// Local scratch directory for compaction sorts.
  pub work_dir: Option<PathBuf>,
  /// Poll cadence in milliseconds.
  pub poll_ms: u64,
  /// Lease heartbeat cadence in milliseconds.
  pub heartbeat_ms: u64,
  /// Lease timeout in milliseconds.
  pub lease_timeout_ms: u64,
  /// Orphan SST GC grace window in milliseconds.
  pub gc_grace_ms: u64,
  /// Maximum concurrent jobs.
  pub max_job_cnt: usize,
  /// Bottommost compaction level.
  pub bottommost_level: u8,
}

impl CompactDirCfg {
  /// Resolves defaults and validates bounds for an enabled `compact.nt` section.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Config`] when `work_dir` is blank, any bound is zero, or
  /// `lease_timeout_ms <= heartbeat_ms`.
  pub fn resolve(&self) -> Result<CompactModuleCfg> {
    let poll_ms = self.poll_ms.unwrap_or(DEFAULT_COMPACT_POLL_MS);
    let heartbeat_ms = self.heartbeat_ms.unwrap_or(DEFAULT_COMPACT_HEARTBEAT_MS);
    let lease_timeout_ms = self
      .lease_timeout_ms
      .unwrap_or(DEFAULT_COMPACT_LEASE_TIMEOUT_MS);
    let gc_grace_ms = self.gc_grace_ms.unwrap_or(DEFAULT_COMPACT_GC_GRACE_MS);
    let max_job_cnt = self.max_job_cnt.unwrap_or(DEFAULT_COMPACT_MAX_JOB_CNT);
    let bottommost_level = self
      .bottommost_level
      .unwrap_or(DEFAULT_COMPACT_BOTTOMMOST_LEVEL);
    if [poll_ms, heartbeat_ms, gc_grace_ms].contains(&0)
      || max_job_cnt == 0
      || bottommost_level == 0
    {
      return Err(Error::config(
        "compact.nt poll_ms, heartbeat_ms, gc_grace_ms, max_job_cnt, and bottommost_level must be > 0",
      ));
    }
    if lease_timeout_ms <= heartbeat_ms {
      return Err(Error::config(
        "compact.nt lease_timeout_ms must exceed heartbeat_ms",
      ));
    }
    let work_dir = self
      .work_dir
      .as_deref()
      .map(|raw| {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
          Err(Error::config("compact.nt work_dir must not be empty"))
        } else {
          Ok(PathBuf::from(trimmed))
        }
      })
      .transpose()?;
    Ok(CompactModuleCfg {
      work_dir,
      poll_ms,
      heartbeat_ms,
      lease_timeout_ms,
      gc_grace_ms,
      max_job_cnt,
      bottommost_level,
    })
  }
}

/// Optional `worker.nt` configuration for serverless JS isolate workers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkerDirCfg {
  /// Explicit toggle; defaults to `true` when `worker.nt` is present.
  pub enabled: Option<bool>,
  /// Optional HTTP fetch data-plane listener address (e.g. `0.0.0.0:8787`).
  pub listen: Option<String>,
  /// Maximum concurrent worker isolates per core.
  pub max_workers: Option<usize>,
  /// Per-isolate memory ceiling in MiB.
  pub mem_limit_mb: Option<u64>,
  /// Default execution timeout ceiling in milliseconds.
  pub timeout_ms: Option<u64>,
  /// Remote tenant scan refresh interval in milliseconds.
  pub refresh_ms: Option<u64>,
}

/// Optional `cron.nt` configuration for distributed scheduled jobs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CronDirCfg {
  /// Explicit toggle; defaults to `true` when `cron.nt` is present.
  pub enabled: Option<bool>,
  /// Scheduler tick cadence in milliseconds.
  pub tick_ms: Option<u64>,
  /// Maximum concurrent triggered jobs per scheduler instance.
  pub max_concurrent: Option<usize>,
  /// Remote tenant discovery refresh interval upper bound in milliseconds.
  pub refresh_ms: Option<u64>,
}
