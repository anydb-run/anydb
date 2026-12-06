//! Embedded engine errors.

use core::result;

use thiserror::Error;

/// Result alias of the embedded engine.
pub type Result<T> = result::Result<T, Error>;

/// Failure of one embedded engine operation.
#[derive(Debug, Error)]
pub enum Error {
  /// Catalog metadata failure.
  #[error(transparent)]
  Catalog(#[from] anydb_catalog::Error),
  /// DDL / GC queue failure.
  #[error(transparent)]
  Ddl(#[from] anydb_ddl::Error),
  /// TiKV client failure.
  #[error(transparent)]
  Kv(#[from] anydb_kv::KvError),
  /// Ordered catalog CDC pipeline failure.
  #[cfg(feature = "pg")]
  #[error(transparent)]
  Cdc(#[from] anydb_cdc::Error),
  /// Transactional table store failure.
  #[error(transparent)]
  Store(#[from] anydb_store::Error),
  /// Auto-increment cache failure.
  #[error(transparent)]
  AutoId(#[from] anydb_autoid::AutoIdErr),
  /// Usage accumulation or persistence failure.
  #[error(transparent)]
  Usage(#[from] anydb_usage::Error),
  /// Tenant control-plane snapshot or lease failure.
  #[error(transparent)]
  Tenant(#[from] anydb_tenant::Error),
  /// Invalid configuration value.
  #[error("configuration: {0}")]
  Config(String),
  /// A second instance tried to spawn the single Infra core.
  #[error("another AnyDbInstance already owns the process Infra core")]
  DuplicateInstance,
  /// The real TiKV connection path is unavailable.
  #[error("real TiKV cluster is not available: {0}")]
  RealCluster(String),
  /// Session-level engine failure.
  #[error("session: {0}")]
  Session(String),
  /// Runtime assembly failure.
  #[error("runtime: {0}")]
  Runtime(String),
  /// Cross-core mesh failure.
  #[error(transparent)]
  Mesh(#[from] hio_mesh::MeshError),
}
