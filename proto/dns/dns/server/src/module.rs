//! Protocol module descriptor registering static DNS tables in `anydb_spi_proto`.

use anydb_dns_core::DNS_SCHEMA_LI;
use anydb_spi_proto::ServerModule;
use anydb_spi_rel::TableSchema;
use anydb_spi_type::EngineId;

/// Static server module descriptor for authoritative DNS.
#[derive(Debug, Clone, Copy, Default)]
pub struct DnsServerModule;

impl ServerModule for DnsServerModule {
  const ENGINE: EngineId = EngineId::DNS;
  const NAME: &'static str = "dns";
  const CONF_KEY: &'static str = "dns";
  const DEFAULT_PORT: u16 = 53;
}

impl DnsServerModule {
  /// Native relational system tables registered by the DNS service.
  #[inline]
  #[must_use]
  pub const fn static_schema_li(&self) -> &'static [TableSchema] {
    DNS_SCHEMA_LI
  }
}
