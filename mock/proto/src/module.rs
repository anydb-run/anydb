//! Configurable mock protocol module implementing [`ServerModule`].

use anydb_spi_proto::{ServerModule, ServerModuleDesc};
use anydb_spi_type::EngineId;

/// Compile-time mock module implementing [`ServerModule`].
#[derive(Debug, Clone, Copy, Default)]
pub struct MockModule<const ENGINE_RAW: u16> {
  name: &'static str,
  default_port: u16,
}

impl<const ENGINE_RAW: u16> MockModule<ENGINE_RAW> {
  /// Builds a mock module bound to `ENGINE_RAW`.
  #[inline]
  #[must_use]
  pub const fn new(name: &'static str, default_port: u16) -> Self {
    Self { name, default_port }
  }
}

impl<const ENGINE_RAW: u16> ServerModule for MockModule<ENGINE_RAW> {
  const ENGINE: EngineId = EngineId::new(ENGINE_RAW);
  const NAME: &'static str = "mock";
  const CONF_KEY: &'static str = "mock";
  const DEFAULT_PORT: u16 = 0;

  fn desc(&self) -> ServerModuleDesc {
    ServerModuleDesc {
      engine: Self::ENGINE,
      name: self.name,
      conf_key: self.name,
      default_port: self.default_port,
    }
  }
}
