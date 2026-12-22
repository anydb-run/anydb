//! Configurable mock protocol module and minimal `anydb_spi_net` transport doubles.

use anydb_spi_net::{AsyncByteStream, DehydratedOverlay, IdleSessionSpi, NetResult};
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
  const DEFAULT_PORT: u16 = 0;

  fn desc(&self) -> ServerModuleDesc {
    ServerModuleDesc {
      engine: Self::ENGINE,
      name: self.name,
      default_port: self.default_port,
    }
  }

  fn static_schema_li(&self) -> &'static [TableSchema] {
    self.schema_li
  }
}

/// No-op byte stream implementing [`AsyncByteStream`] for protocol mock tests.
#[derive(Debug, Default)]
pub struct MockStream;

impl AsyncByteStream for MockStream {
  async fn read_into(&mut self, _dst: &mut [u8]) -> NetResult<usize> {
    Ok(0)
  }

  async fn write_all(&mut self, _src: &[u8]) -> NetResult<()> {
    Ok(())
  }

  async fn flush(&mut self) -> NetResult<()> {
    Ok(())
  }

  async fn shutdown(&mut self) -> NetResult<()> {
    Ok(())
  }
}

/// No-op idle session implementing [`IdleSessionSpi`] for protocol mock tests.
#[derive(Debug, Default)]
pub struct MockSession;

impl IdleSessionSpi for MockSession {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }

  fn rehydrate_overlay(&mut self, _payload: &[u8]) -> NetResult<()> {
    Ok(())
  }
}
