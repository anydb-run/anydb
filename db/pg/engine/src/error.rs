//! Embedded PostgreSQL engine error types.

use core::result;

use anydb_autoid::AutoIdErr;
use anydb_base::{Error as BaseError, TimeoutKind};
use anydb_catalog::Error as CatalogError;
use anydb_cdc::Error as CdcError;
use anydb_ddl::Error as DdlError;
use anydb_index::Error as IndexError;
use anydb_spi_kv::KvErr;
use anydb_spi_rel::RelErr;
use anydb_store::Error as StoreError;
use anydb_usage::Error as UsageError;
use thiserror::Error;

use crate::instance::is_tenant_spi_conflict;

/// Result alias of the embedded PostgreSQL engine.
pub type Result<T> = result::Result<T, Error>;

/// Failure of one embedded engine operation.
#[derive(Debug, Error)]
pub enum Error {
  /// Catalog metadata failure.
  #[error(transparent)]
  Catalog(Box<anydb_catalog::Error>),
  /// DDL / GC queue failure.
  #[error(transparent)]
  Ddl(Box<anydb_ddl::Error>),
  /// Storage backend failure.
  #[error(transparent)]
  Kv(Box<anydb_spi_kv::KvErr>),
  /// Ordered catalog CDC pipeline failure.
  #[error(transparent)]
  Cdc(Box<anydb_cdc::Error>),
  /// Transactional table store failure.
  #[error(transparent)]
  Store(Box<anydb_store::Error>),
  /// Auto-increment cache failure.
  #[error(transparent)]
  AutoId(Box<anydb_autoid::AutoIdErr>),
  /// Usage accumulation or persistence failure.
  #[error(transparent)]
  Usage(Box<anydb_usage::Error>),
  /// Tenant SPI failure.
  #[error(transparent)]
  TenantSpi(Box<anydb_spi_tenant::TenantErr>),
  /// Static relational SPI failure.
  #[error(transparent)]
  Rel(Box<anydb_spi_rel::RelErr>),
  /// Invalid configuration value.
  #[error("configuration: {0}")]
  Config(Box<String>),
  /// A second instance tried to spawn the single Infra core.
  #[error("another AnyDbInstance already owns the process Infra core")]
  DuplicateInstance,
  /// Session-level engine failure.
  #[error("session: {0}")]
  Session(Box<String>),
  /// A bound statement, transaction or lock deadline expired.
  #[error("{0}")]
  Timeout(TimeoutKind),
  /// Runtime assembly failure.
  #[error("runtime: {0}")]
  Runtime(Box<String>),
  /// Cross-core mesh failure.
  #[error(transparent)]
  Mesh(Box<hio_mesh::MeshError>),
}

macro_rules! boxed_from {
  ($variant:ident, $ty:path) => {
    impl From<$ty> for Error {
      #[inline]
      fn from(err: $ty) -> Self {
        Self::$variant(Box::new(err))
      }
    }
  };
}

boxed_from!(Catalog, anydb_catalog::Error);
boxed_from!(Ddl, anydb_ddl::Error);
boxed_from!(Kv, anydb_spi_kv::KvErr);
boxed_from!(Cdc, anydb_cdc::Error);
boxed_from!(Store, anydb_store::Error);
boxed_from!(AutoId, anydb_autoid::AutoIdErr);
boxed_from!(Usage, anydb_usage::Error);
boxed_from!(TenantSpi, anydb_spi_tenant::TenantErr);
boxed_from!(Rel, anydb_spi_rel::RelErr);
boxed_from!(Mesh, hio_mesh::MeshError);

impl From<anydb_base::Error> for Error {
  #[inline]
  fn from(err: anydb_base::Error) -> Self {
    Self::Catalog(Box::new(anydb_catalog::Error::from(err)))
  }
}

impl From<anydb_base::AutoIdCfgErr> for Error {
  #[inline]
  fn from(err: anydb_base::AutoIdCfgErr) -> Self {
    Self::AutoId(Box::new(anydb_autoid::AutoIdErr::from(err)))
  }
}

impl Error {
  /// Builds an invalid-configuration failure.
  #[must_use]
  pub fn config(message: impl Into<String>) -> Self {
    Self::Config(Box::new(message.into()))
  }

  /// Builds a session-level failure.
  #[must_use]
  pub fn session(message: impl Into<String>) -> Self {
    Self::Session(Box::new(message.into()))
  }

  /// Builds a runtime-assembly failure.
  #[must_use]
  pub fn runtime(message: impl Into<String>) -> Self {
    Self::Runtime(Box::new(message.into()))
  }

  /// Returns true only for recoverable transient `infra_tick` / shutdown errors.
  ///
  /// Structural, corrupt, config, uniqueness, and non-queue-full mesh errors
  /// remain fatal so invariant violations are never masked.
  #[must_use]
  pub fn is_transient_infra(&self) -> bool {
    match self {
      Self::Kv(inner) => is_transient_kv(inner),
      Self::Catalog(inner) => is_transient_catalog(inner),
      Self::Store(inner) => is_transient_store(inner),
      Self::Cdc(inner) => is_transient_cdc(inner),
      Self::AutoId(inner) => is_transient_autoid(inner),
      Self::Usage(inner) => match inner.as_ref() {
        UsageError::Kv(kv) => is_transient_kv(kv),
        UsageError::Rel(RelErr::Kv(kv)) => is_transient_kv(kv),
        UsageError::Timeout(_) => true,
        other => other.is_retryable(),
      },
      Self::Ddl(inner) => is_transient_ddl(inner),
      Self::Rel(inner) => match inner.as_ref() {
        RelErr::Kv(kv) => is_transient_kv(kv),
        RelErr::Serialization(_) | RelErr::SchemaFence(_) => true,
        _ => false,
      },
      Self::TenantSpi(inner) => is_tenant_spi_conflict(inner),
      Self::Timeout(_) => true,
      Self::Config(_)
      | Self::DuplicateInstance
      | Self::Session(_)
      | Self::Runtime(_)
      | Self::Mesh(_) => false,
    }
  }
}

fn is_transient_kv(err: &KvErr) -> bool {
  err.is_retryable() || matches!(err, KvErr::LockTimeout | KvErr::Undetermined)
}

fn is_transient_catalog(err: &CatalogError) -> bool {
  match err {
    CatalogError::Kv(kv) => is_transient_kv(kv),
    CatalogError::Wire(BaseError::Timeout(_)) => true,
    other => other.is_retryable(),
  }
}

fn is_transient_index(err: &IndexError) -> bool {
  match err {
    IndexError::Kv(kv) => is_transient_kv(kv),
    IndexError::Catalog(cat) => is_transient_catalog(cat),
    _ => false,
  }
}

fn is_transient_store(err: &StoreError) -> bool {
  match err {
    StoreError::Kv(kv) => is_transient_kv(kv),
    StoreError::Catalog(cat) => is_transient_catalog(cat),
    StoreError::Index(idx) => is_transient_index(idx),
    StoreError::Timeout(_) | StoreError::Base(BaseError::Timeout(_)) => true,
    other => other.is_retryable(),
  }
}

fn is_transient_cdc(err: &CdcError) -> bool {
  match err {
    CdcError::Kv(kv) => is_transient_kv(kv),
    CdcError::Aborted | CdcError::Base(BaseError::Timeout(_)) => true,
    other => other.is_retryable(),
  }
}

fn is_transient_autoid(err: &AutoIdErr) -> bool {
  match err {
    AutoIdErr::Kv(kv) => is_transient_kv(kv),
    AutoIdErr::Timeout(_) => true,
    other => other.is_retryable(),
  }
}

fn is_transient_ddl(err: &DdlError) -> bool {
  match err {
    DdlError::Kv(kv) => is_transient_kv(kv),
    DdlError::Catalog(cat) => is_transient_catalog(cat),
    DdlError::Store(store) => is_transient_store(store),
    DdlError::Cdc(cdc) => is_transient_cdc(cdc),
    DdlError::AutoId(autoid) => is_transient_autoid(autoid),
    DdlError::Index(idx) => is_transient_index(idx),
    DdlError::Timeout(_)
    | DdlError::LeaseLost
    | DdlError::SchemaNotConverged { .. }
    | DdlError::SchemaFence { .. } => true,
    _ => false,
  }
}
