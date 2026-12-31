//! Compile-time protocol module descriptors exposed by app/embed.
//!
//! Every enabled engine contributes its own [`ServerModule`] implementation from
//! its engine or server crate. The descriptors expose the engine identifier,
//! default port, and per-engine logical isolation suffix without any `dyn`
//! dispatch, so the worker-core listener assembly stays fully monomorphized.

use std::net::SocketAddr;

#[cfg(feature = "pg")]
use anydb_pg_engine::PgModule;
use anydb_spi_proto::ServerModule;
use anydb_spi_type::EngineId;

/// Runtime-readable view of one statically registered engine module.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineModuleDesc {
  /// Protocol discriminant.
  pub engine: EngineId,
  /// Default listener port derived from [`ServerModule::DEFAULT_PORT`].
  pub default_port: u16,
  /// Logical isolation suffix.
  pub keyspace_suffix: &'static str,
}

/// Projects one [`ServerModule`] implementation into its runtime descriptor.
#[inline]
#[must_use]
pub fn module_desc<M: ServerModule>() -> EngineModuleDesc {
  EngineModuleDesc {
    engine: M::ENGINE,
    default_port: M::DEFAULT_PORT,
    keyspace_suffix: M::ENGINE.keyspace_suffix(),
  }
}

/// All modules enabled by the compiled Cargo features, in canonical engine order.
#[must_use]
pub fn module_li() -> Vec<EngineModuleDesc> {
  #[cfg(feature = "pg")]
  {
    vec![module_desc::<PgModule>()]
  }
  #[cfg(not(feature = "pg"))]
  {
    Vec::new()
  }
}

/// Resolves a module listener address on the interface of `base`.
#[inline]
#[must_use]
pub fn module_addr(base: SocketAddr, desc: EngineModuleDesc) -> SocketAddr {
  SocketAddr::new(base.ip(), desc.default_port)
}
