//! Protocol module descriptor registering static mail tables in `anydb_spi_proto`.

use anydb_mail_core::MAIL_SCHEMA_LI;
use anydb_spi_proto::ServerModule;
use anydb_spi_rel::TableSchema;
use anydb_spi_type::EngineId;

/// Static server module descriptor for the SMTP mail service.
#[derive(Debug, Clone, Copy, Default)]
pub struct MailServerModule;

impl ServerModule for MailServerModule {
  const ENGINE: EngineId = EngineId::MAIL;
  const NAME: &'static str = "mail";
  const CONF_KEY: &'static str = "mail";
  const DEFAULT_PORT: u16 = 25;
}

impl MailServerModule {
  /// Native relational system tables registered by the mail service.
  #[inline]
  #[must_use]
  pub const fn static_schema_li(&self) -> &'static [TableSchema] {
    MAIL_SCHEMA_LI
  }
}
