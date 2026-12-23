//! Configurable mock protocol module implementing [`ServerModule`].

use anydb_spi_proto::{ServerModule, ServerModuleDesc};
use anydb_spi_rel::TableSchema;
use anydb_spi_type::EngineId;

/// Compile-time mock module implementing [`ServerModule`] with optional static schemas.
#[derive(Debug, Clone, Copy, Default)]
pub struct MockModule<const ENGINE_RAW: u16> {
  name: &'static str,
  default_port: u16,
  schema_li: &'static [TableSchema],
}

impl<const ENGINE_RAW: u16> MockModule<ENGINE_RAW> {
  /// Builds a mock module bound to `ENGINE_RAW`.
  #[inline]
  #[must_use]
  pub const fn new(
    name: &'static str,
    default_port: u16,
    schema_li: &'static [TableSchema],
  ) -> Self {
    Self {
      name,
      default_port,
      schema_li,
    }
  }
}

impl<const ENGINE_RAW: u16> ServerModule for MockModule<ENGINE_RAW> {
  const ENGINE: EngineId = EngineId::new(ENGINE_RAW);
  const NAME: &'static str = "mock";
  const CONF_KEY: &'static str = "mock";
  const DEFAULT_PORT: u16 = 0;
  type ProtocolServer = ();

  fn desc(&self) -> ServerModuleDesc {
    ServerModuleDesc {
      engine: Self::ENGINE,
      name: self.name,
      conf_key: self.name,
      default_port: self.default_port,
    }
  }

  fn static_schema_li(&self) -> &'static [TableSchema] {
    self.schema_li
  }
}
