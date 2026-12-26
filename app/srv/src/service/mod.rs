//! Compile-time DNS and mail service wiring for the top-level daemon.

mod config;
#[cfg(feature = "dns")]
mod dns;
#[cfg(all(feature = "dns", feature = "mail_send"))]
mod dns_cdc;
#[cfg(feature = "mail_send")]
mod mail;
#[cfg(feature = "mail_send")]
mod mail_bridge;

#[cfg(feature = "mail_send")]
use core::{fmt::Display, future::Future, result::Result as CoreResult};
#[cfg(feature = "mail_send")]
use std::rc::Rc;

use anydb_net::Shutdown;
use anydb_spi_kv::KvStore;
#[cfg(feature = "mail_send")]
use anydb_spi_kv::{CdcSource, KvErr};
#[cfg(feature = "mail_send")]
use anydb_spi_obj::ObjStore;
#[cfg(feature = "mail_send")]
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
#[cfg(feature = "mail_send")]
use anydb_spi_tenant::TriggerCtx;
#[cfg(feature = "mail_send")]
use anydb_spi_type::{EngineId, TenantId};
#[cfg(feature = "mail_send")]
use anydb_tenant::TenantPlane;
use hio::JoinHandle;
#[cfg(feature = "mail_send")]
use ihash::{HashSet, HashSetExt};
use sd_reload::DrainGate;

pub use self::config::{PreloadedServices, validate_startup_for};
#[cfg(all(feature = "dns", feature = "mail_send"))]
pub use self::dns::spawn_dns_listeners_with_keyring;
#[cfg(feature = "dns")]
pub use self::dns::{spawn_dns_listeners, spawn_dns_listeners_with_gate};
#[cfg(feature = "mail_send")]
pub use self::mail::{
  MAX_ACTIVE_MAIL_SESSIONS, MailPortOpt, spawn_mail_listener_for_role, spawn_mail_listeners,
  spawn_mail_listeners_with_gate,
};
use crate::error::Result;
#[cfg(feature = "mail_send")]
use crate::{error::Error, server::admin_uds::AdminMailInitCfg};

#[cfg(feature = "mail_send")]
pub(super) fn map_mail_kv_err(err: impl Display) -> anydb_mail_server::Error {
  anydb_mail_server::Error::Kv(KvErr::Internal(err.to_string().into()))
}

/// Internal seam allowing inbound multi-recipient tenant preparation to be unit-tested without mocks in `src/`.
#[cfg(feature = "mail_send")]
#[doc(hidden)]
pub trait InboundTenantPrep {
  /// Ensures metadata, trigger rules, and gate cache are warm for `tenant_id`.
  fn prepare_tenant_id(
    &self,
    tenant_id: TenantId,
  ) -> impl Future<Output = CoreResult<(), anydb_mail_server::Error>>;
}

#[cfg(feature = "mail_send")]
impl<B: KvStore + CdcSource + Clone> InboundTenantPrep for TenantPlane<B> {
  async fn prepare_tenant_id(
    &self,
    tenant_id: TenantId,
  ) -> CoreResult<(), anydb_mail_server::Error> {
    self
      .prepare_tenant(tenant_id)
      .await
      .map_err(map_mail_kv_err)
  }
}

/// Prepares each distinct [`TenantId`] across inbound recipients at most once.
#[cfg(feature = "mail_send")]
#[doc(hidden)]
pub async fn prepare_inbound_tenants<P: InboundTenantPrep>(
  prep: &P,
  tenant_ids: impl IntoIterator<Item = TenantId>,
) -> CoreResult<(), anydb_mail_server::Error> {
  let mut seen = HashSet::new();
  for tid in tenant_ids {
    if seen.insert(tid) {
      prep.prepare_tenant_id(tid).await?;
    }
  }
  Ok(())
}

#[cfg(feature = "mail_send")]
pub(super) struct TenantPlaneEmitter<B: KvStore + CdcSource + Clone>(pub(super) Rc<TenantPlane<B>>);

#[cfg(feature = "mail_send")]
impl<B: KvStore + CdcSource + Clone> EventEmitSpi for TenantPlaneEmitter<B> {
  fn has_rules(&self, tenant_id: TenantId, engine_id: EngineId, is_sys: bool) -> bool {
    self.0.has_rules(tenant_id, engine_id, is_sys)
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    sink: &mut S,
    ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    self.0.stage_in_txn(sink, ctx, req)
  }
}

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

/// Projects boot-thread preloaded configs into `AdminMailInitCfg` without blocking I/O.
#[cfg(feature = "mail_send")]
#[must_use]
pub(crate) fn admin_mail_init_from_preloaded<O>(
  preloaded: Option<&PreloadedServices>,
  obj: Option<O>,
) -> AdminMailInitCfg<O> {
  let mail_enabled = preloaded.is_some_and(|pre| pre.mail.is_some());
  #[cfg(feature = "dns")]
  let root_base = preloaded
    .and_then(|pre| pre.dns.as_ref())
    .and_then(|dns| dns.root_base.clone());
  #[cfg(not(feature = "dns"))]
  let root_base = None;
  AdminMailInitCfg {
    mail_enabled,
    obj,
    root_base,
  }
}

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
    let keyring = opt.preloaded.dkim_keyring.clone().unwrap_or_default();
    handle_li.extend(spawn_dns_listeners_with_keyring(
      backend.clone(),
      stop,
      dns,
      opt.gate.cloned(),
      keyring,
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
    let keyring = opt.preloaded.dkim_keyring.clone().ok_or_else(|| {
      Error::Invalid(String::from(
        "mail service requires a preloaded DKIM master keyring",
      ))
    })?;
    handle_li.extend(spawn_mail_listeners_with_gate(
      backend,
      obj_store,
      stop,
      mail,
      opt.gate.cloned(),
      keyring,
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
