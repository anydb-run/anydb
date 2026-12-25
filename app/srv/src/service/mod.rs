//! Compile-time DNS and mail service wiring for the top-level daemon.

mod config;
#[cfg(feature = "dns")]
mod dns;
#[cfg(feature = "mail_send")]
mod mail;

use anydb_net::Shutdown;
#[cfg(feature = "mail_send")]
use anydb_spi_kv::CdcSource;
use anydb_spi_kv::KvStore;
#[cfg(feature = "mail_send")]
use anydb_spi_obj::ObjStore;
use hio::JoinHandle;
use sd_reload::DrainGate;

pub use self::config::{PreloadedServices, validate_startup_for};
#[cfg(feature = "dns")]
pub use self::dns::{spawn_dns_listeners, spawn_dns_listeners_with_gate};
#[cfg(feature = "mail_send")]
pub use self::mail::{
  InboundTenantPrep, MAX_ACTIVE_MAIL_SESSIONS, MailPortOpt, prepare_inbound_tenants,
  spawn_mail_listener_for_role, spawn_mail_listeners, spawn_mail_listeners_with_gate,
};

/// Constructs an in-process `MailEmailBinding` for `tenant_id`.
#[cfg(feature = "mail_send")]
pub fn mail_email_binding<B: KvStore + Clone, O: ObjStore>(
  backend: B,
  obj: O,
  tenant_id: anydb_spi_type::TenantId,
  bucket_resource_id: u64,
) -> Result<anydb_mail_core::MailEmailBinding<B, O>> {
  let plane = anydb_mail_core::MailPlane::new(backend, obj)
    .map_err(|err| Error::Invalid(format!("mail plane init failed: {err}")))?;
  Ok(anydb_mail_core::MailEmailBinding::new(
    plane,
    tenant_id,
    bucket_resource_id,
  ))
}

/// Initializes the default root mail CNAME base domain (`base_id = 1`).
#[cfg(feature = "mail_send")]
pub async fn init_root_mail_base<B: KvStore + Clone, O: ObjStore>(
  backend: B,
  obj: O,
  base_domain: &str,
  now_ms: u64,
) -> Result<()> {
  use anydb_mail_core::{MailPlane, SCOPE_PLATFORM_DEFAULT};
  use anydb_spi_type::TenantId;

  let plane = MailPlane::new(backend, obj)
    .map_err(|err| Error::Invalid(format!("mail plane init failed: {err}")))?;
  let existing = plane
    .cname_base_by_name(TenantId::ROOT, base_domain)
    .await
    .map_err(|err| Error::Invalid(format!("root mail base lookup failed: {err}")))?;
  let rec = match existing {
    Some(rec) => rec,
    None => plane
      .create_cname_base(
        TenantId::ROOT,
        base_domain,
        SCOPE_PLATFORM_DEFAULT,
        true,
        now_ms,
      )
      .await
      .map_err(|err| Error::Invalid(format!("root mail base create failed: {err}")))?,
  };
  if !rec.ns_verified {
    plane
      .set_cname_base_verified(TenantId::ROOT, rec.base_id, true, now_ms)
      .await
      .map_err(|err| Error::Invalid(format!("root mail base verify failed: {err}")))?;
  }
  Ok(())
}
#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::error::Error;
use crate::error::Result;

/// Static engine hub registering compiled DNS and mail engine adapters.
#[cfg(all(feature = "dns", feature = "mail_send"))]
pub type ServiceEngineHub = anydb_spi_tenant::EngineHub<
  anydb_spi_tenant::EngineLink<
    anydb_mail_core::MailEngineAdapter,
    anydb_spi_tenant::EngineLink<anydb_dns_core::DnsEngineAdapter, anydb_spi_tenant::EngineEnd>,
  >,
>;

/// Builds the compile-time engine hub with DNS and mail adapters.
#[cfg(all(feature = "dns", feature = "mail_send"))]
#[must_use]
pub fn service_engine_hub() -> ServiceEngineHub {
  anydb_spi_tenant::EngineHub::new(anydb_dns_core::DnsEngineAdapter)
    .with(anydb_mail_core::MailEngineAdapter)
}

/// DNS-only hub used when the mail feature is disabled.
#[cfg(all(feature = "dns", not(feature = "mail_send")))]
pub type ServiceEngineHub = anydb_spi_tenant::EngineHub<
  anydb_spi_tenant::EngineLink<anydb_dns_core::DnsEngineAdapter, anydb_spi_tenant::EngineEnd>,
>;

/// Builds the DNS-only engine hub.
#[cfg(all(feature = "dns", not(feature = "mail_send")))]
#[must_use]
pub fn service_engine_hub() -> ServiceEngineHub {
  anydb_spi_tenant::EngineHub::new(anydb_dns_core::DnsEngineAdapter)
}

/// Mail-only hub used when the DNS feature is disabled.
#[cfg(all(feature = "mail_send", not(feature = "dns")))]
pub type ServiceEngineHub = anydb_spi_tenant::EngineHub<
  anydb_spi_tenant::EngineLink<anydb_mail_core::MailEngineAdapter, anydb_spi_tenant::EngineEnd>,
>;

/// Builds the mail-only engine hub.
#[cfg(all(feature = "mail_send", not(feature = "dns")))]
#[must_use]
pub fn service_engine_hub() -> ServiceEngineHub {
  anydb_spi_tenant::EngineHub::new(anydb_mail_core::MailEngineAdapter)
}

/// Per-core service spawn options bundled to keep argument counts compact.
#[derive(Clone)]
pub struct PreloadedSpawnOpt<'a> {
  /// Preloaded configurations resolved on the boot thread.
  pub preloaded: &'a PreloadedServices,
  /// Whether DNS listeners should be spawned.
  pub enable_dns: bool,
  /// Whether mail listeners should be spawned.
  pub enable_mail: bool,
  /// Optional reload drain gate guarding listener admission.
  pub gate: Option<&'a DrainGate>,
}

/// Spawns enabled per-core DNS and SMTP listeners from boot-thread preloaded config.
#[cfg(feature = "mail_send")]
pub fn spawn_core_services_preloaded<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + Clone + 'static,
>(
  backend: B,
  obj: Option<O>,
  stop: &Shutdown,
  opt: PreloadedSpawnOpt<'_>,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  let mut handle_li = Vec::new();
  #[cfg(feature = "dns")]
  if opt.enable_dns
    && let Some(dns) = opt.preloaded.dns.clone()
  {
    handle_li.extend(spawn_dns_listeners_with_gate(
      backend.clone(),
      stop,
      dns,
      opt.gate.cloned(),
    )?);
  }
  #[cfg(not(feature = "dns"))]
  let _ = opt.enable_dns;
  if opt.enable_mail
    && let Some(mail) = opt.preloaded.mail.clone()
  {
    let obj_store = obj.ok_or_else(|| {
      Error::Invalid(String::from(
        "mail service requires a configured ObjStore backend",
      ))
    })?;
    handle_li.extend(spawn_mail_listeners_with_gate(
      backend,
      obj_store,
      stop,
      mail,
      opt.gate.cloned(),
    )?);
  }
  Ok(handle_li)
}

/// Spawns enabled per-core DNS listeners from boot-thread preloaded config.
#[cfg(not(feature = "mail_send"))]
pub fn spawn_core_services_preloaded<B: KvStore + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  opt: PreloadedSpawnOpt<'_>,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  let mut handle_li = Vec::new();
  #[cfg(feature = "dns")]
  if opt.enable_dns
    && let Some(dns) = opt.preloaded.dns.clone()
  {
    handle_li.extend(spawn_dns_listeners_with_gate(
      backend,
      stop,
      dns,
      opt.gate.cloned(),
    )?);
  }
  #[cfg(not(feature = "dns"))]
  let _ = (backend, stop, opt);
  Ok(handle_li)
}
