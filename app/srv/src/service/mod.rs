//! Compile-time DNS and mail service wiring for the top-level daemon.

mod config;
#[cfg(feature = "dns")]
mod dns;
#[cfg(feature = "dns")]
pub mod dns_cdc;
#[cfg(feature = "mail_send")]
mod mail;
#[cfg(feature = "mail_send")]
mod mail_bridge;
#[cfg(feature = "mail_send")]
pub mod mail_cert_cdc;
#[cfg(feature = "mail_send")]
pub mod mail_http;
#[cfg(any(feature = "dns", feature = "mail_send"))]
mod systemd_socket;
#[cfg(feature = "worker_workerd")]
pub mod worker_http;

#[cfg(any(feature = "dns", feature = "mail_send"))]
use core::pin::pin;
#[cfg(feature = "mail_send")]
use core::{fmt::Display, result::Result as CoreResult};
#[cfg(any(feature = "dns", feature = "mail_send"))]
use std::rc::Rc;

#[cfg(feature = "dns")]
pub use anydb_dns_core::{DnsPlane, RecordReq, encode_name_wire};
#[cfg(feature = "mail_send")]
pub use anydb_mail_core::{CreateAccountReq, DkimKeyring, HostIpRecord, MailPlane, OUTBOX_PENDING};
#[cfg(feature = "mail_send")]
use anydb_mail_core::{MailEmailBinding, SCOPE_PLATFORM_DEFAULT};
#[cfg(feature = "mail_send")]
use anydb_mail_server::Error as MailServerError;
#[cfg(feature = "mail_send")]
pub use anydb_mail_server::{
  AUTH_MASK_DKIM_PASS, AuthDnsErr, AuthDnsSpi, DnsAuthVerifier, InboundAuthInput, InboundAuthSpi,
  MailServerConfig, MailSourcePicker, dkim_material_for, helo_for_source,
};
use anydb_net::Shutdown;
#[cfg(feature = "role-sql")]
pub use anydb_rel_sys::{OutboxEntry, OutboxEnvelope};
#[cfg(any(feature = "dns", feature = "mail_send"))]
use anydb_spi_kv::CdcSource;
#[cfg(feature = "mail_send")]
use anydb_spi_kv::KvErr;
use anydb_spi_kv::KvStore;
#[cfg(feature = "mail_send")]
use anydb_spi_obj::ObjStore;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
#[cfg(any(feature = "dns", feature = "mail_send"))]
use anydb_spi_tenant::TriggerCtx;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use anydb_spi_type::{EngineId, TenantId};
#[cfg(any(feature = "dns", feature = "mail_send"))]
use anydb_tenant::TenantPlane;
use hio_exec::JoinHandle;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use hio_exec::select;
#[cfg(feature = "mail_send")]
use hio_exec::{cold_pin, spawn_local};
#[cfg(feature = "mail_send")]
pub use hio_smtp::{
  DirectTarget, DkimSignMaterial, ServerRole, SmtpClient, SmtpClientCfg, SmtpOutboundSpi,
  parse_reply_code,
};
#[cfg(feature = "mail_send")]
use ihash::{HashSet, HashSetExt};
use sd_reload::DrainGate;

pub use self::config::{PreloadedServices, validate_startup_for, validate_startup_for_cfg};
#[cfg(all(feature = "dns", feature = "mail_send"))]
pub use self::dns::spawn_dns_listeners_with_keyring;
#[cfg(feature = "dns")]
pub use self::dns::{spawn_dns_listeners, spawn_dns_listeners_with_gate};
#[cfg(feature = "mail_send")]
pub use self::mail::{
  MAX_ACTIVE_MAIL_SESSIONS, MailPortOpt, spawn_mail_listener_for_role, spawn_mail_listeners,
  spawn_mail_listeners_with_gate,
};
#[cfg(feature = "mail_send")]
use self::mail::{MailListenersOpt, spawn_mail_listeners_with_opt};
#[cfg(feature = "mail_send")]
pub use self::mail_bridge::{
  MAIL_USAGE_OVERFLOW_CAP, MailBridgeUsageSink, MailUsageFoldState, MailUsageReceiver,
  MailUsageRingState, MailUsageSender, fold_delta_into_bounded_overflow, fold_sealed_mail_usage,
};
#[cfg(all(unix, any(feature = "dns", feature = "mail_send")))]
#[doc(hidden)]
pub use self::systemd_socket::adopt_tcp_listener_from_fds;
#[cfg(all(unix, feature = "dns"))]
#[doc(hidden)]
pub use self::systemd_socket::adopt_udp_socket_from_fds;
use crate::error::Result;
#[cfg(feature = "mail_send")]
use crate::{
  admin::mail_dkim::serve_mail_dkim_ensures, error::Error, server::admin_uds::AdminMailInitCfg,
};

#[cfg(feature = "mail_send")]
pub(super) fn map_mail_kv_err(err: impl Display) -> MailServerError {
  MailServerError::Kv(KvErr::Internal(err.to_string().into()))
}

/// Prepares each distinct [`TenantId`] across inbound recipients at most once.
#[cfg(feature = "mail_send")]
pub(super) async fn prepare_inbound_tenants<B: KvStore + CdcSource + Clone>(
  tenant: &TenantPlane<B>,
  tenant_ids: impl IntoIterator<Item = TenantId>,
) -> CoreResult<(), MailServerError> {
  let mut seen = HashSet::new();
  for tid in tenant_ids {
    if seen.insert(tid) {
      tenant.prepare_tenant(tid).await.map_err(map_mail_kv_err)?;
    }
  }
  Ok(())
}

#[cfg(any(feature = "dns", feature = "mail_send"))]
pub(super) struct TenantPlaneEmitter<B: KvStore + CdcSource + Clone>(pub(super) Rc<TenantPlane<B>>);

#[cfg(any(feature = "dns", feature = "mail_send"))]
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
  tenant_id: TenantId,
  bucket_resource_id: u64,
) -> Result<MailEmailBinding<B, O>> {
  let plane = MailPlane::new(backend, obj)
    .map_err(|err| Error::Invalid(format!("mail plane init failed: {err}")))?;
  Ok(MailEmailBinding::new(plane, tenant_id, bucket_resource_id))
}

/// Initializes the default root mail CNAME base domain (`base_id = 1`).
#[cfg(feature = "mail_send")]
pub async fn init_root_mail_base<B: KvStore + Clone, O: ObjStore>(
  backend: B,
  obj: O,
  base_domain: &str,
  now_ms: u64,
) -> Result<()> {
  let base_domain = base_domain.trim().trim_end_matches('.');
  if base_domain.is_empty() {
    return Err(Error::Invalid(String::from(
      "root mail base domain must not be empty",
    )));
  }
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
    .and_then(|dns| dns.root_base.as_deref())
    .map(|raw| raw.trim().trim_end_matches('.').to_owned())
    .filter(|domain| !domain.is_empty());
  #[cfg(not(feature = "dns"))]
  let root_base = None;
  AdminMailInitCfg {
    mail_enabled,
    obj,
    root_base,
  }
}

pub use crate::server::engine_hub::{ServiceEngineHub, service_engine_hub};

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

/// Waits until shutdown starts or the optional reload drain gate begins draining.
#[cfg(any(feature = "dns", feature = "mail_send"))]
pub(super) async fn wait_stop_or_drain(stop: &Shutdown, gate: Option<&DrainGate>) {
  if stop.hit() || gate.is_some_and(DrainGate::is_draining) {
    return;
  }
  match gate {
    Some(drain_gate) => {
      let mut stop_wait = pin!(stop.wait());
      let mut drain_wait = pin!(drain_gate.wait_draining());
      let _ = select(&mut stop_wait, &mut drain_wait).await;
    }
    None => stop.wait().await,
  }
}

/// Spawns enabled per-core DNS and SMTP listeners from boot-thread preloaded config,
/// mounting singleton public mail HTTP listeners only on `core_id == 0`.
#[cfg(feature = "mail_send")]
pub fn spawn_core_services_preloaded_on_core<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + Clone + 'static,
>(
  backend: B,
  obj: Option<O>,
  stop: &Shutdown,
  opt: PreloadedSpawnOpt<'_>,
  core_id: u32,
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
      dns.clone(),
      opt.gate.cloned(),
      keyring,
    )?);
    if let Some(verify_cfg) = opt.preloaded.verify.clone()
      && let Some(handle) =
        dns::spawn_dns_verify_task(backend.clone(), stop, &dns, verify_cfg, opt.gate.cloned())?
    {
      handle_li.push(handle);
    }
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
    if core_id == 0
      && let Some(rx) = opt.preloaded.mail_dkim_rx.clone()
    {
      let plane = MailPlane::new(backend.clone(), obj_store.clone())
        .map_err(|err| Error::Invalid(format!("mail dkim plane init failed: {err}")))?
        .with_dkim_keyring(keyring.clone());
      let dkim_stop = stop.clone();
      let dkim_gate = opt.gate.cloned();
      handle_li.push(spawn_local(cold_pin(move || async move {
        let mut serve = pin!(serve_mail_dkim_ensures(rx, plane));
        let mut halt = pin!(wait_stop_or_drain(&dkim_stop, dkim_gate.as_ref()));
        let _ = select(&mut halt, &mut serve).await;
        Ok(())
      })));
    }
    if let Some(http_handle) = mail_http::spawn_mail_http_for_core(
      backend.clone(),
      obj_store.clone(),
      stop,
      &mail,
      core_id,
      opt.gate.cloned(),
    )? {
      handle_li.push(http_handle);
    }
    handle_li.extend(spawn_mail_listeners_with_opt(
      backend,
      obj_store,
      MailListenersOpt {
        mail_cfg: mail,
        mail_ip_cfg: opt.preloaded.mail_ip_cfg.clone(),
        gate: opt.gate.cloned(),
        dkim_keyring: keyring,
        stop,
      },
    )?);
  }
  Ok(handle_li)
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
  spawn_core_services_preloaded_on_core(backend, obj, stop, opt, 0)
}

/// Spawns enabled per-core DNS listeners from boot-thread preloaded config.
#[cfg(all(feature = "dns", not(feature = "mail_send")))]
pub fn spawn_core_services_preloaded<B: KvStore + CdcSource + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  opt: PreloadedSpawnOpt<'_>,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  let mut handle_li = Vec::new();
  if opt.enable_dns
    && let Some(dns) = opt.preloaded.dns.clone()
  {
    handle_li.extend(spawn_dns_listeners_with_gate(
      backend.clone(),
      stop,
      dns.clone(),
      opt.gate.cloned(),
    )?);
    if let Some(verify_cfg) = opt.preloaded.verify.clone()
      && let Some(handle) =
        dns::spawn_dns_verify_task(backend, stop, &dns, verify_cfg, opt.gate.cloned())?
    {
      handle_li.push(handle);
    }
  }
  Ok(handle_li)
}

/// Returns no listeners when both DNS and mail services are compiled out.
#[cfg(all(not(feature = "dns"), not(feature = "mail_send")))]
pub fn spawn_core_services_preloaded<B: KvStore + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  opt: PreloadedSpawnOpt<'_>,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  let _ = (backend, stop, opt);
  Ok(Vec::new())
}
