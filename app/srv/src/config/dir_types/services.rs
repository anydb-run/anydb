//! Protocol module configuration and resolved service structs for `--conf-dir` (`P07`).

use std::{
  net::SocketAddr,
  path::{Path, PathBuf},
};

pub use anydb_runtime_meta::{
  CompactDirCfg, CompactModuleCfg, CronDirCfg, ProtocolDirCfg, WorkerDirCfg,
};
use anydb_runtime_meta::{
  ConfDirSnapshot, PoolCfg, ResolvedPeerMtlsCfg, ResolvedTlsCfg, S3StorageClassDirCfg,
};
use anydb_spi_type::NodeEndpointSet;

use super::{
  super::dir::{check_optional_section_text, read_optional_nt_text},
  NodeDirCfg, ObjDirCfg, PgDirCfg, S3DirCfg, ValkeyDirCfg,
};
use crate::error::Result;

/// State of an optional NestedText configuration file relative to a snapshot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OptionalNtText<'a> {
  /// The snapshot did not inspect the file; readers may consult the filesystem.
  #[default]
  Unread,
  /// The snapshot confirmed that the optional file is absent.
  Missing,
  /// The snapshot captured the file text.
  Text(&'a str),
}

impl<'a> OptionalNtText<'a> {
  /// Builds a snapshot state from optional text plus the directory-scan flag.
  #[must_use]
  pub const fn from_option(text: Option<&'a str>, scanned: bool) -> Self {
    match text {
      Some(text) => Self::Text(text),
      None if scanned => Self::Missing,
      None => Self::Unread,
    }
  }

  /// Checks whether the optional file is present and enabled, distinguishing
  /// missing files from I/O or validation errors.
  ///
  /// # Errors
  ///
  /// Returns [`crate::error::Error::Invalid`] if reading `path` fails (except `NotFound`)
  /// or if the configuration text fails schema validation.
  pub fn try_is_present(self, path: &Path, label: &str) -> Result<bool> {
    match self {
      Self::Text(text) => check_optional_section_text(text, label),
      Self::Missing => Ok(false),
      Self::Unread => match read_optional_nt_text(path, label)? {
        Some(text) => check_optional_section_text(&text, label),
        None => Ok(false),
      },
    }
  }

  /// Returns whether the optional file is present and enabled, probing `path` only when unread.
  ///
  /// Fails closed (`true`) if `path` cannot be read (other than `NotFound`) or fails validation.
  #[must_use]
  pub fn is_present(self, path: &Path) -> bool {
    let label = path
      .file_name()
      .and_then(|name| name.to_str())
      .unwrap_or("section.nt");
    self.try_is_present(path, label).unwrap_or(true)
  }
}

/// Raw parsed contents of a multi-file configuration directory.
#[derive(Debug, Clone, Default)]
pub struct ConfDirCfg {
  /// Resolved directory path.
  pub conf_dir: PathBuf,
  /// Required `node.nt` base node configuration.
  pub node: NodeDirCfg,
  /// Optional `obj.nt`.
  pub obj: Option<ObjDirCfg>,
  /// Optional `pg.nt`.
  pub pg: Option<PgDirCfg>,
  /// Optional `s3.nt`.
  pub s3: Option<S3DirCfg>,
  /// Optional `valkey.nt`.
  pub valkey: Option<ValkeyDirCfg>,
  /// Optional `mariadb.nt`.
  pub mariadb: Option<ProtocolDirCfg>,
  /// Optional `oracle.nt`.
  pub oracle: Option<ProtocolDirCfg>,
  /// Optional `compact.nt`.
  pub compact: Option<CompactDirCfg>,
  /// Optional `worker.nt`.
  pub worker: Option<WorkerDirCfg>,
  /// Optional `cron.nt`.
  pub cron: Option<CronDirCfg>,
  /// Whether `dns.nt` exists and is enabled in `conf_dir`.
  pub has_dns: bool,
  /// Whether `mail.nt` exists and is enabled in `conf_dir`.
  pub has_mail: bool,
  /// Raw `dns.nt` text read once while loading `conf_dir`.
  pub dns_nt: Option<String>,
  /// Raw `mail.nt` text read once while loading `conf_dir`.
  pub mail_nt: Option<String>,
}

impl ConfDirCfg {
  /// Captures a reload-policy snapshot from this parsed directory configuration.
  #[must_use]
  pub fn to_reload_snapshot(&self) -> ConfDirSnapshot {
    ConfDirSnapshot {
      node: self.node.clone(),
      obj: self.obj.clone(),
      pg: self.pg.clone(),
      s3: self.s3.clone(),
      valkey: self.valkey.clone(),
      mariadb: self.mariadb.clone(),
      oracle: self.oracle.clone(),
      compact: self.compact.clone(),
      worker: self.worker.clone(),
      cron: self.cron.clone(),
      has_dns: self.has_dns,
      has_mail: self.has_mail,
    }
  }
}

/// Resolved S3 gateway configuration produced from `s3.nt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3ModuleCfg {
  /// Plaintext S3 HTTP listener.
  pub listen: Option<SocketAddr>,
  /// Dedicated HTTPS TLS listener.
  pub tls_listen: Option<SocketAddr>,
  /// Effective TLS configuration (inheriting `node.nt` defaults unless overridden).
  pub tls: ResolvedTlsCfg,
  /// Default region label.
  pub region: Option<String>,
  /// Configured virtual-host domain suffixes.
  pub virtual_host_domain_li: Vec<String>,
  /// Inline object byte threshold.
  pub inline_max_byte: Option<usize>,
  /// Pack volume byte size.
  pub pack_volume_byte: Option<usize>,
  /// Validated storage class entries.
  pub storage_class_li: Vec<S3StorageClassDirCfg>,
}

/// Resolved serverless JS worker configuration produced from `worker.nt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerModuleCfg {
  /// Optional HTTP `fetch` data-plane listener address.
  pub listen: Option<SocketAddr>,
  /// Maximum concurrent isolates.
  pub max_workers: usize,
  /// Per-isolate memory limit in MiB.
  pub mem_limit_mb: u64,
  /// Default execution timeout in milliseconds.
  pub timeout_ms: u64,
  /// Remote tenant scan refresh interval in milliseconds.
  pub refresh_ms: u64,
}

/// Resolved distributed cron configuration produced from `cron.nt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronModuleCfg {
  /// Tick interval in milliseconds.
  pub tick_ms: u64,
  /// Maximum concurrent jobs.
  pub max_concurrent: usize,
  /// Remote tenant discovery refresh interval upper bound in milliseconds.
  pub refresh_ms: u64,
}

/// Additional per-role configurations resolved from a `--conf-dir` directory.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConfDirServicesCfg {
  /// Inter-node mTLS credentials resolved from `node.nt`'s `tls` block.
  pub peer_mtls: Option<ResolvedPeerMtlsCfg>,
  /// Effective TLS settings for `pg.nt` when configured.
  pub pg_tls: Option<ResolvedTlsCfg>,
  /// Effective TLS settings for `valkey.nt` when configured.
  pub valkey_tls: Option<ResolvedTlsCfg>,
  /// Operator-approved replication sources assigned to this node.
  pub valkey_source_li: Vec<(u64, SocketAddr)>,
  /// Effective TLS settings for `mariadb.nt` when configured.
  pub mariadb_tls: Option<ResolvedTlsCfg>,
  /// Effective TLS settings for `oracle.nt` when configured.
  pub oracle_tls: Option<ResolvedTlsCfg>,
  /// Validated object storage pools from `obj.nt`.
  pub pool_li: Vec<PoolCfg>,
  /// Validated S3 gateway module settings from `s3.nt`.
  pub s3: Option<S3ModuleCfg>,
  /// Validated compaction worker module settings from `compact.nt`.
  pub compact: Option<CompactModuleCfg>,
  /// Validated serverless JS worker settings from `worker.nt`.
  pub worker: Option<WorkerModuleCfg>,
  /// Validated cron module settings from `cron.nt`.
  pub cron: Option<CronModuleCfg>,
  /// Consensus seed endpoints from `node.nt`.
  pub seed_li: Vec<String>,
  /// Effective peer listener addresses including CLI overrides.
  pub peer_listen_li: Vec<SocketAddr>,
  /// Advertised multi-plane endpoint set when `node.nt` declared one.
  pub advertise_endpoint_li: Option<NodeEndpointSet>,
  /// Authority lease TTL in milliseconds when specified in `node.nt`.
  pub lease_ttl_ms: Option<u64>,
  /// Consensus heartbeat interval in milliseconds when specified in `node.nt`.
  pub heartbeat_ms: Option<u64>,
  /// Raw `dns.nt` text read once while loading `--conf-dir`.
  pub dns_nt: Option<String>,
  /// Raw `mail.nt` text read once while loading `--conf-dir`.
  pub mail_nt: Option<String>,
  /// Whether `dns_nt` / `mail_nt` were captured from a directory scan.
  pub dir_text_snapshot: bool,
}

impl ConfDirServicesCfg {
  /// Returns the `dns.nt` raw-text snapshot state.
  #[must_use]
  pub fn dns_nt_state(&self) -> OptionalNtText<'_> {
    OptionalNtText::from_option(self.dns_nt.as_deref(), self.dir_text_snapshot)
  }

  /// Returns the `mail.nt` raw-text snapshot state.
  #[must_use]
  pub fn mail_nt_state(&self) -> OptionalNtText<'_> {
    OptionalNtText::from_option(self.mail_nt.as_deref(), self.dir_text_snapshot)
  }
}
