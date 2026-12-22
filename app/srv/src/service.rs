//! Compile-time DNS and mail service wiring for the top-level daemon.

use std::path::Path;

#[cfg(feature = "dns")]
use anydb_dns_server::{DnsServerConfig, load_dns_config};
#[cfg(feature = "dns")]
use anydb_dns_verify::{VerifyConfig, load_verify_config};
#[cfg(feature = "mail_send")]
use anydb_mail_server::{MailServerConfig, load_server_config};

use crate::error::{Error, Result};

/// Resolved DNS, mail and local-outbound configuration loaded from `/etc/anydb`.
#[derive(Debug, Clone)]
pub struct MailDnsCfg {
  /// Authoritative DNS server configuration.
  #[cfg(feature = "dns")]
  pub dns: DnsServerConfig,
  /// Domain verification and node patrol configuration.
  #[cfg(feature = "dns")]
  pub verify: VerifyConfig,
  /// SMTP server configuration.
  #[cfg(feature = "mail_send")]
  pub mail: MailServerConfig,
  /// Whether `/etc/anydb/mail/ip.nt` exists and enables local outbound mail.
  pub local_send_enabled: bool,
}

/// Loads `dns.nt`, `mail.nt` and probes `mail/ip.nt` under `dir`.
pub fn load_mail_dns_cfg(dir: &Path) -> Result<MailDnsCfg> {
  #[cfg(feature = "dns")]
  let dns = load_dns_config(&dir.join("dns.nt"))
    .map_err(|err| Error::Invalid(format!("dns.nt: {err}")))?;
  #[cfg(feature = "dns")]
  let verify = load_verify_config(&dir.join("dns-verify.nt"))
    .map_err(|err| Error::Invalid(format!("dns-verify.nt: {err}")))?;
  let mail_path = dir.join("mail.nt");
  #[cfg(feature = "mail_send")]
  let mail = load_server_config(&mail_path)
    .map_err(|err| Error::Invalid(format!("mail.nt: {err}")))?;
  #[cfg(not(feature = "mail_send"))]
  if mail_path.exists() {
    return Err(Error::Invalid(String::from(
      "mail.nt is configured but this binary was built without the mail_send feature",
    )));
  }
  let local_send_enabled = dir.join("mail").join("ip.nt").exists();
  Ok(MailDnsCfg {
    #[cfg(feature = "dns")]
    dns,
    #[cfg(feature = "dns")]
    verify,
    #[cfg(feature = "mail_send")]
    mail,
    local_send_enabled,
  })
}

/// Validates startup configuration against the compiled feature set.
pub fn validate_startup(dir: &Path) -> Result<MailDnsCfg> {
  load_mail_dns_cfg(dir)
}

/// Static engine hub registering the DNS and mail engine adapters.
#[cfg(feature = "mail_send")]
pub type ServiceEngineHub = anydb_tenant_spi::EngineHub<
  anydb_tenant_spi::EngineLink<
    anydb_mail_core::MailEngineAdapter,
    anydb_tenant_spi::EngineLink<
      anydb_dns_core::DnsEngineAdapter,
      anydb_tenant_spi::EngineEnd,
    >,
  >,
>;

/// Builds the compile-time engine hub with DNS and mail adapters.
#[cfg(feature = "mail_send")]
#[must_use]
pub fn service_engine_hub() -> ServiceEngineHub {
  anydb_tenant_spi::EngineHub::new(anydb_dns_core::DnsEngineAdapter)
    .with(anydb_mail_core::MailEngineAdapter)
}

/// DNS-only hub used when the mail feature is disabled.
#[cfg(all(feature = "dns", not(feature = "mail_send")))]
pub type ServiceEngineHub = anydb_tenant_spi::EngineHub<
  anydb_tenant_spi::EngineLink<
    anydb_dns_core::DnsEngineAdapter,
    anydb_tenant_spi::EngineEnd,
  >,
>;

/// Builds the DNS-only engine hub.
#[cfg(all(feature = "dns", not(feature = "mail_send")))]
#[must_use]
pub fn service_engine_hub() -> ServiceEngineHub {
  anydb_tenant_spi::EngineHub::new(anydb_dns_core::DnsEngineAdapter)
}

/// Initializes the default root mail CNAME base domain (`base_id = 1`).
#[cfg(feature = "mail_send")]
pub async fn init_root_mail_base<B: anydb_kv_spi::KvStore + Clone>(
  backend: B,
  base_domain: &str,
  now_ms: u64,
) -> Result<()> {
  let plane = anydb_dns_core::DnsPlane::new(backend)
    .map_err(|err| Error::Invalid(format!("dns plane init failed: {err}")))?;
  plane
    .init_root_cname_base(base_domain, now_ms)
    .await
    .map(|_| ())
    .map_err(|err| Error::Invalid(format!("root mail base init failed: {err}")))
}
