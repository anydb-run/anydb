//! Compile-time protocol module descriptors shared by `app/embed` and `app/srv`.
//!
//! Every enabled engine contributes its own `EngineModuleSpi` implementation
//! from its server crate. The descriptors expose the engine kind, the default
//! port and the isolated keyspace suffix without any `dyn` dispatch, so the
//! worker-core listener assembly stays fully monomorphized.

use std::net::SocketAddr;

use anydb_base::EngineKind;
use anydb_engine_spi::EngineModuleSpi;
pub use anydb_pg_engine::PgModule;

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
  vec![module_desc::<PgModule>()]
}

/// Resolves a module listener address on the interface of `base`.
#[inline]
#[must_use]
pub fn module_addr(base: SocketAddr, desc: EngineModuleDesc) -> SocketAddr {
  SocketAddr::new(base.ip(), desc.default_port)
}
