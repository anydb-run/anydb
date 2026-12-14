//! Compile-time protocol module descriptors shared by `app/embed` and `app/srv`.
//!
//! Every enabled engine contributes its own `EngineModuleSpi` implementation
//! from its server crate. The descriptors expose the engine kind, the default
//! port and the isolated keyspace suffix without any `dyn` dispatch, so the
//! worker-core listener assembly stays fully monomorphized.

use std::net::SocketAddr;
#[cfg(feature = "mariadb")]
use std::rc::Rc;

use anydb_base::EngineKind;
use anydb_engine_spi::EngineModuleSpi;
#[cfg(feature = "mariadb")]
use anydb_kv::KvClient;
#[cfg(feature = "mariadb")]
pub use anydb_mariadb_server::MariaDbModule;
#[cfg(feature = "mariadb")]
use anydb_mariadb_server::{MariaDbAuthPlane, MariaDbServer};
#[cfg(feature = "oracle")]
pub use anydb_oracle_server::OracleModule;
#[cfg(feature = "pg")]
pub use anydb_pg_engine::PgModule;
#[cfg(feature = "valkey")]
pub use anydb_valkey_server::ValkeyModule;

/// Assembles one MariaDB wire server over an already resolved auth plane.
///
/// The server owns the shared catalog and `AUTO_INCREMENT` cache of its
/// listener, so every session created from it executes on the same storage.
#[cfg(feature = "mariadb")]
#[must_use]
pub fn mariadb_server<B: KvClient>(auth: MariaDbAuthPlane<B>) -> MariaDbServer<B> {
  MariaDbServer::from_shared(Rc::new(auth))
}

/// Runtime-readable view of one statically registered engine module.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineModuleDesc {
  /// Protocol discriminant.
  pub kind: EngineKind,
  /// Default listener port derived from [`EngineModuleSpi::DEFAULT_PORT`].
  pub default_port: u16,
  /// TiKV API v2 keyspace suffix.
  pub keyspace_suffix: &'static str,
}

/// Projects one [`EngineModuleSpi`] implementation into its runtime descriptor.
#[inline]
#[must_use]
pub fn module_desc<M: EngineModuleSpi>() -> EngineModuleDesc {
  EngineModuleDesc {
    kind: M::KIND,
    default_port: M::DEFAULT_PORT,
    keyspace_suffix: M::KIND.keyspace_suffix(),
  }
}

/// All modules enabled by the compiled Cargo features, in canonical engine order.
///
/// The descriptor array is already ordered by [`EngineKind`], so no runtime sort
/// is needed.
#[must_use]
pub fn module_li() -> Vec<EngineModuleDesc> {
  [
    #[cfg(feature = "pg")]
    module_desc::<PgModule>(),
    #[cfg(feature = "mariadb")]
    module_desc::<MariaDbModule>(),
    #[cfg(feature = "oracle")]
    module_desc::<OracleModule>(),
    #[cfg(feature = "valkey")]
    module_desc::<ValkeyModule>(),
  ]
  .into_iter()
  .collect()
}

/// Resolves a module listener address on the interface of `base`.
#[inline]
#[must_use]
pub fn module_addr(base: SocketAddr, desc: EngineModuleDesc) -> SocketAddr {
  SocketAddr::new(base.ip(), desc.default_port)
}
