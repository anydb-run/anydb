//! Embedded engine errors.

use core::{mem::size_of, result};

use anydb_runtime_meta::Error as RuntimeMetaError;
use thiserror::Error;

/// Result alias of the embedded engine.
pub type Result<T> = result::Result<T, Error>;

/// Failure of one embedded engine operation.
///
/// Every payload lives behind a box. A runtime error is returned by value from
/// hot call paths, so keeping the enum pointer-sized avoids copying the large
/// catalog, store and org enums on every `Err` arm. String failures are
/// boxed for the same reason; callers build them through the small
/// [`Error::config`]-style constructors.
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
  /// Usage accumulation or persistence failure.
  #[error(transparent)]
  Usage(Box<anydb_usage::Error>),
  /// Tenant control-plane failure.
  #[error(transparent)]
  Tenant(Box<anydb_tenant::Error>),
  /// Invalid configuration value.
  #[error("configuration: {0}")]
  Config(Box<String>),
  /// A second instance tried to spawn the single Infra core.
  #[error("another AnyDbInstance already owns the process Infra core")]
  DuplicateInstance,
  /// Session-level engine failure.
  #[error("session: {0}")]
  Session(Box<String>),
  /// Runtime assembly failure.
  #[error("runtime: {0}")]
  Runtime(Box<String>),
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
boxed_from!(Usage, anydb_usage::Error);
boxed_from!(Tenant, anydb_tenant::Error);

impl From<RuntimeMetaError> for Error {
  #[inline]
  fn from(err: RuntimeMetaError) -> Self {
    match err {
      RuntimeMetaError::AutoId(err) => Self::Config(Box::new(err.to_string())),
      RuntimeMetaError::PeerEndpoint(err) => Self::Config(Box::new(err.to_string())),
      RuntimeMetaError::PeerMtls(err) => Self::Config(Box::new(err.to_string())),
      RuntimeMetaError::Config(msg) => Self::Config(msg),
      RuntimeMetaError::Runtime(msg) => Self::Runtime(msg),
    }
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
}

/// A runtime error stays pointer-sized, so an `Err` arm never copies a large
/// wrapped enum. The assertion fails the build if a future variant is added
/// unboxed.
const _: [(); 1] = [(); (size_of::<Error>() <= 2 * size_of::<usize>()) as usize];
