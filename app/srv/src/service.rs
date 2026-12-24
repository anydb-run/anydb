//! Compile-time DNS and mail service wiring for the top-level daemon.

#[cfg(feature = "mail_send")]
use core::result::Result as CoreResult;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use std::net::SocketAddr;
use std::path::Path;
#[cfg(feature = "mail_send")]
use std::rc::Rc;

#[cfg(feature = "dns")]
use anydb_dns_server::{DnsServerConfig, load_dns_config};
#[cfg(feature = "dns")]
use anydb_dns_verify::{VerifyConfig, load_verify_config};
#[cfg(feature = "mail_send")]
use anydb_mail_core::{MailEmailBinding, MailPlane, SCOPE_PLATFORM_DEFAULT};
#[cfg(feature = "mail_send")]
use anydb_mail_server::{MailServerConfig, load_server_config};
use anydb_net::Shutdown;
use anydb_spi_kv::KvStore;
#[cfg(feature = "mail_send")]
use anydb_spi_obj::ObjStore;
use hio::{JoinHandle, tcp::TcpListener};
#[cfg(feature = "dns")]
use hio::udp::UdpSock;
#[cfg(feature = "dns")]
use hio_trait::SockCfg;
use sd_reload::DrainGate;

use crate::error::{Error, Result};

/// Resolved DNS, mail and local-outbound configuration loaded from the service directory.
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
  /// Whether `mail/ip.nt` exists and enables local outbound mail.
  pub local_send_enabled: bool,
}

/// Loads `dns.nt`, `mail.nt` and probes `mail/ip.nt` under `dir`.
pub fn load_mail_dns_cfg(dir: &Path) -> Result<MailDnsCfg> {
  #[cfg(feature = "dns")]
  let dns =
    load_dns_config(&dir.join("dns.nt")).map_err(|err| Error::Invalid(format!("dns.nt: {err}")))?;
  #[cfg(feature = "dns")]
  let verify = load_verify_config(&dir.join("dns-verify.nt"))
    .map_err(|err| Error::Invalid(format!("dns-verify.nt: {err}")))?;
  let mail_path = dir.join("mail.nt");
  #[cfg(feature = "mail_send")]
  let mail =
    load_server_config(&mail_path).map_err(|err| Error::Invalid(format!("mail.nt: {err}")))?;
  #[cfg(not(feature = "mail_send"))]
  if mail_path.exists() {
    return Err(Error::Invalid(String::from(
      "mail.nt is configured but this binary was built without the mail_send feature",
    )));
  }
  #[cfg(not(feature = "dns"))]
  if dir.join("dns.nt").exists() {
    return Err(Error::Invalid(String::from(
      "dns.nt is configured but this binary was built without the dns feature",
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

/// Validates startup configuration selectively for enabled `dns` / `mail` roles (`IF15`).
pub fn validate_startup_for(dir: &Path, enable_dns: bool, enable_mail: bool) -> Result<()> {
  let _ = PreloadedServices::load(dir, enable_dns, enable_mail)?;
  Ok(())
}

/// Validates startup configuration against the compiled feature set and active modules.
pub fn validate_startup(dir: &Path) -> Result<MailDnsCfg> {
  load_mail_dns_cfg(dir)
}

/// Optional per-core DNS and mail configs preloaded once on the boot thread.
#[derive(Debug, Clone, Default)]
pub struct PreloadedServices {
  /// Preloaded DNS config when `dns.nt` exists and DNS is enabled.
  #[cfg(feature = "dns")]
  pub dns: Option<DnsServerConfig>,
  /// Preloaded DNS verification config when `dns.nt` exists and DNS is enabled.
  #[cfg(feature = "dns")]
  pub verify: Option<VerifyConfig>,
  /// Preloaded mail server config when `mail.nt` exists and mail is enabled.
  #[cfg(feature = "mail_send")]
  pub mail: Option<MailServerConfig>,
  /// True when at least one configured service was preloaded.
  pub has_any: bool,
}

impl PreloadedServices {
  /// Probes and parses `dns.nt` / `mail.nt` once on the synchronous boot thread so
  /// per-core async loops never perform blocking `std::fs` probes or reads.
  pub fn load(dir: &Path, enable_dns: bool, enable_mail: bool) -> Result<Self> {
    let mut out = Self::default();
    if enable_dns && dir.join("dns.nt").exists() {
      #[cfg(feature = "dns")]
      {
        out.dns = Some(
          load_dns_config(&dir.join("dns.nt"))
            .map_err(|err| Error::Invalid(format!("dns.nt: {err}")))?,
        );
        out.verify = Some(
          load_verify_config(&dir.join("dns-verify.nt"))
            .map_err(|err| Error::Invalid(format!("dns-verify.nt: {err}")))?,
        );
        out.has_any = true;
      }
      #[cfg(not(feature = "dns"))]
      return Err(Error::Invalid(String::from(
        "dns.nt is configured but this binary was built without the dns feature",
      )));
    }
    if enable_mail && dir.join("mail.nt").exists() {
      #[cfg(feature = "mail_send")]
      {
        out.mail = Some(
          load_server_config(&dir.join("mail.nt"))
            .map_err(|err| Error::Invalid(format!("mail.nt: {err}")))?,
        );
        out.has_any = true;
      }
      #[cfg(not(feature = "mail_send"))]
      return Err(Error::Invalid(String::from(
        "mail service is enabled but this binary was built without the mail_send feature",
      )));
    }
    Ok(out)
  }

  /// Returns whether any protocol config was preloaded.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    !self.has_any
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

/// Constructs an in-process `MailEmailBinding` for `tenant_id`.
#[cfg(feature = "mail_send")]
pub fn mail_email_binding<B: KvStore + Clone, O: ObjStore>(
  backend: B,
  obj: O,
  tenant_id: anydb_spi_type::TenantId,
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

/// Spawns per-core authoritative DNS UDP and TCP listeners with `SO_REUSEPORT`.
#[cfg(feature = "dns")]
pub fn spawn_dns_listeners<B: KvStore + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dns_cfg: DnsServerConfig,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  spawn_dns_listeners_with_gate(backend, stop, dns_cfg, None)
}

/// Spawns per-core authoritative DNS UDP and TCP listeners gated by an optional [`DrainGate`].
#[cfg(feature = "dns")]
pub fn spawn_dns_listeners_with_gate<B: KvStore + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dns_cfg: DnsServerConfig,
  gate: Option<DrainGate>,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  if gate.as_ref().is_some_and(DrainGate::is_draining) {
    return Ok(Vec::new());
  }
  let addr = dns_cfg
    .listen_addr
    .parse::<SocketAddr>()
    .or_else(|_| format!("{}:{}", dns_cfg.listen_addr, dns_cfg.listen_port).parse::<SocketAddr>())
    .map_err(|_| {
      Error::Invalid(format!(
        "invalid dns listen address `{}`",
        dns_cfg.listen_addr
      ))
    })?;
  let core = hio::current_net_core();
  let udp_sock = UdpSock::bind_with_cfg(core.clone(), addr, &SockCfg::new().with_reuse_addr_port())
    .map_err(|err| Error::Invalid(format!("dns udp bind failed: {err}")))?;
  let tcp_listener = TcpListener::bind_reused(core, addr)
    .map_err(|err| Error::Invalid(format!("dns tcp bind failed: {err}")))?;

  let mut handle_li = Vec::with_capacity(2);
  let udp_cfg = dns_cfg.clone();
  let udp_backend = backend.clone();
  let udp_stop = stop.clone();
  let join_udp = hio::spawn_local(async move {
    let plane = anydb_dns_core::DnsPlane::new(udp_backend)
      .map_err(|err| Error::Invalid(format!("dns plane init failed: {err}")))?;
    let authority =
      anydb_dns_server::AuthorityService::new(plane, anydb_dns_server::NoDynamic, udp_cfg.clone());
    let abort = hio_sync::AbortSource::new();
    let token = abort.token();
    let serve = anydb_dns_server::serve_udp(udp_sock, &authority, &udp_cfg, &token);
    let mut serve = core::pin::pin!(serve);
    let mut stop_wait = core::pin::pin!(udp_stop.wait());
    if matches!(
      hio::select(&mut stop_wait, &mut serve).await,
      hio::Either::Left(())
    ) {
      abort.abort();
      let _ = serve.await;
      return Ok(());
    }
    serve
      .await
      .map_err(|err| Error::Invalid(format!("dns udp serve failed: {err}")))
  });
  handle_li.push(join_udp);

  let tcp_stop = stop.clone();
  let join_tcp = hio::spawn_local(async move {
    let plane = anydb_dns_core::DnsPlane::new(backend)
      .map_err(|err| Error::Invalid(format!("dns plane init failed: {err}")))?;
    let authority =
      anydb_dns_server::AuthorityService::new(plane, anydb_dns_server::NoDynamic, dns_cfg.clone());
    let abort = hio_sync::AbortSource::new();
    let token = abort.token();
    let serve = anydb_dns_server::serve_tcp(tcp_listener, &authority, &dns_cfg, &token);
    let mut serve = core::pin::pin!(serve);
    let mut stop_wait = core::pin::pin!(tcp_stop.wait());
    if matches!(
      hio::select(&mut stop_wait, &mut serve).await,
      hio::Either::Left(())
    ) {
      abort.abort();
      let _ = serve.await;
      return Ok(());
    }
    serve
      .await
      .map_err(|err| Error::Invalid(format!("dns tcp serve failed: {err}")))
  });
  handle_li.push(join_tcp);
  Ok(handle_li)
}

/// Spawns per-core SMTP listeners with `SO_REUSEPORT` on configured ports.
#[cfg(feature = "mail_send")]
pub fn spawn_mail_listeners<
  B: KvStore + anydb_spi_kv::CdcSource + Clone + 'static,
  O: ObjStore + Clone + 'static,
>(
  backend: B,
  obj: O,
  stop: &Shutdown,
  mail_cfg: MailServerConfig,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  spawn_mail_listeners_with_gate(backend, obj, stop, mail_cfg, None)
}

#[cfg(feature = "mail_send")]
struct TenantPlaneEmitter<B: KvStore + anydb_spi_kv::CdcSource + Clone>(
  Rc<anydb_tenant::TenantPlane<B>>,
);

#[cfg(feature = "mail_send")]
impl<B: KvStore + anydb_spi_kv::CdcSource + Clone> anydb_spi_proto::EventEmitSpi
  for TenantPlaneEmitter<B>
{
  fn has_rules(
    &self,
    tenant_id: anydb_spi_type::TenantId,
    engine_id: anydb_spi_type::EngineId,
    is_sys: bool,
  ) -> bool {
    self.0.has_rules(tenant_id, engine_id, is_sys)
  }

  fn stage_in_txn<S: anydb_spi_proto::EventTxnSink>(
    &self,
    sink: &mut S,
    ctx: &anydb_spi_tenant::TriggerCtx,
    req: &anydb_spi_proto::EventStageReq<'_>,
  ) -> anydb_spi_proto::ProtoResult<usize> {
    self.0.stage_in_txn(sink, ctx, req)
  }
}

#[cfg(feature = "mail_send")]
struct TenantMailBridge<B: KvStore + anydb_spi_kv::CdcSource + Clone, O: ObjStore> {
  mail: anydb_mail_server::MailServer<B, O, TenantPlaneEmitter<B>>,
  tenant: Rc<anydb_tenant::TenantPlane<B>>,
}

#[cfg(feature = "mail_send")]
impl<B: KvStore + anydb_spi_kv::CdcSource + Clone, O: ObjStore> hio_smtp::SmtpAuthSpi
  for TenantMailBridge<B, O>
{
  type Principal = <anydb_mail_server::MailServer<B, O, TenantPlaneEmitter<B>> as hio_smtp::SmtpAuthSpi>::Principal;
  type Err = anydb_mail_server::Error;

  async fn verify(&self, host: &str, user: &str, pass: &[u8]) -> CoreResult<Option<Self::Principal>, Self::Err> {
    self.mail.verify(host, user, pass).await
  }
}

#[cfg(feature = "mail_send")]
impl<B: KvStore + anydb_spi_kv::CdcSource + Clone, O: ObjStore> hio_smtp::SmtpRouteSpi
  for TenantMailBridge<B, O>
{
  type RouteCtx = <anydb_mail_server::MailServer<B, O, TenantPlaneEmitter<B>> as hio_smtp::SmtpRouteSpi>::RouteCtx;
  type Err = anydb_mail_server::Error;

  async fn check_mail_from(&self, peer: SocketAddr, ehlo: &str, sender: &str) -> CoreResult<hio_smtp::EnvelopeVerdict, Self::Err> {
    self.mail.check_mail_from(peer, ehlo, sender).await
  }

  async fn check_rcpt_to(&self, peer: SocketAddr, ehlo: &str, sender: &str, rcpt: &str) -> CoreResult<hio_smtp::RouteDecision<Self::RouteCtx>, Self::Err> {
    self.mail.check_rcpt_to(peer, ehlo, sender, rcpt).await
  }
}

#[cfg(feature = "mail_send")]
impl<B: KvStore + anydb_spi_kv::CdcSource + Clone, O: ObjStore> hio_smtp::SmtpDeliverSpi
  for TenantMailBridge<B, O>
{
  type Tx = <anydb_mail_server::MailServer<B, O, TenantPlaneEmitter<B>> as hio_smtp::SmtpDeliverSpi>::Tx;
  type Err = anydb_mail_server::Error;
  type RouteCtx = <anydb_mail_server::MailServer<B, O, TenantPlaneEmitter<B>> as hio_smtp::SmtpDeliverSpi>::RouteCtx;
  type Principal = <anydb_mail_server::MailServer<B, O, TenantPlaneEmitter<B>> as hio_smtp::SmtpDeliverSpi>::Principal;

  async fn begin_inbound(&self, meta: &hio_smtp::InboundMeta<Self::RouteCtx>) -> CoreResult<Self::Tx, Self::Err> {
    self.tenant.sync_gate_cdc().await.map_err(|e| anydb_mail_server::Error::Kv(anydb_spi_kv::KvErr::Internal(e.to_string().into())))?;
    for (_, ctx) in &meta.rcpt_li {
      self.tenant.prepare_tenant(ctx.tenant_id).await.map_err(|e| anydb_mail_server::Error::Kv(anydb_spi_kv::KvErr::Internal(e.to_string().into())))?;
    }
    self.mail.begin_inbound(meta).await
  }

  async fn begin_submit(&self, meta: &hio_smtp::SubmitMeta<Self::Principal>) -> CoreResult<Self::Tx, Self::Err> {
    self.tenant.sync_gate_cdc().await.map_err(|e| anydb_mail_server::Error::Kv(anydb_spi_kv::KvErr::Internal(e.to_string().into())))?;
    self.tenant.prepare_tenant(meta.principal.tenant_id).await.map_err(|e| anydb_mail_server::Error::Kv(anydb_spi_kv::KvErr::Internal(e.to_string().into())))?;
    self.mail.begin_submit(meta).await
  }

  async fn write_chunk(&self, tx: &mut Self::Tx, chunk: &[u8]) -> CoreResult<(), Self::Err> {
    self.mail.write_chunk(tx, chunk).await
  }

  async fn commit(&self, tx: Self::Tx) -> CoreResult<hio_smtp::DeliverReply, Self::Err> {
    self.mail.commit(tx).await
  }

  async fn abort(&self, tx: Self::Tx) {
    self.mail.abort(tx).await
  }
}

/// Spawns per-core SMTP listeners gated by an optional [`DrainGate`].
#[cfg(feature = "mail_send")]
pub fn spawn_mail_listeners_with_gate<
  B: KvStore + anydb_spi_kv::CdcSource + Clone + 'static,
  O: ObjStore + Clone + 'static,
>(
  backend: B,
  obj: O,
  stop: &Shutdown,
  mail_cfg: MailServerConfig,
  gate: Option<DrainGate>,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  use anydb_mail_core::MailPlane;
  use anydb_mail_server::MailServer;
  use anydb_tenant::TenantPlane;
  use hio::{Either, select};
  use hio_smtp::{ServerRole, SmtpServer, SmtpServerCfg};

  if gate.as_ref().is_some_and(DrainGate::is_draining) {
    return Ok(Vec::new());
  }
  let tenant = Rc::new(
    TenantPlane::new(backend.clone())
      .map_err(|err| Error::Invalid(format!("mail tenant plane init failed: {err}")))?,
  );
  let plane = MailPlane::new(backend, obj)
    .map_err(|err| Error::Invalid(format!("mail plane init failed: {err}")))?;
  let mail = MailServer::with_parts(plane, mail_cfg.clone(), TenantPlaneEmitter(Rc::clone(&tenant)));
  let server = Rc::new(TenantMailBridge { mail, tenant });
  let core = hio::current_net_core();
  let pool = core.shared_pool();
  let mut port_li = mail_cfg.port_li.clone();
  port_li.sort_unstable();
  port_li.dedup();

  let mut handle_li = Vec::with_capacity(port_li.len());
  for port in port_li {
    let role = match port {
      0 => continue,
      465 => ServerRole::Submit465,
      587 => ServerRole::Submit587,
      _ => ServerRole::Inbound25,
    };
    let listener = TcpListener::bind_reused(core.clone(), ("0.0.0.0", port))
      .map_err(|err| Error::Invalid(format!("smtp bind port {port} failed: {err}")))?;
    let base_cfg = SmtpServerCfg::new(role, mail_cfg.hostname.clone());
    let smtp_cfg = SmtpServerCfg {
      max_msg_byte: mail_cfg.max_msg_byte,
      enable_starttls: !matches!(role, ServerRole::Submit465),
      ..base_cfg
    };
    let smtp = SmtpServer::plaintext(smtp_cfg, pool.clone());
    let mail_srv = Rc::clone(&server);
    let stop_task = stop.clone();
    let task_gate = gate.clone();
    let task = hio::spawn_local(async move {
      let server_ref: &TenantMailBridge<B, O> = &mail_srv;
      if let Some(drain_gate) = task_gate {
        loop {
          match select(stop_task.wait(), listener.accept()).await {
            Either::Left(()) => return Ok(()),
            Either::Right(Ok((stream, peer))) => {
              let Some(_guard) = drain_gate.enter() else {
                drop(stream);
                continue;
              };
              let res = match role {
                ServerRole::Inbound25 => {
                  smtp
                    .serve_inbound_conn(stream, peer, server_ref, server_ref)
                    .await
                }
                _ => {
                  smtp
                    .serve_submit_conn(stream, peer, server_ref, server_ref)
                    .await
                }
              };
              if let Err(err) = res {
                log::debug!("anydbd: smtp port {port} session ended: {err}");
              }
            }
            Either::Right(Err(err)) => {
              return Err(Error::Invalid(format!("smtp port {port} serve failed: {err}")));
            }
          }
        }
      } else {
        let abort = hio_sync::AbortSource::new();
        let token = abort.token();
        let serve = async {
          match role {
            ServerRole::Inbound25 => {
              smtp
                .serve_inbound_listener(listener, server_ref, server_ref, &token)
                .await
            }
            _ => {
              smtp
                .serve_submit_listener(listener, server_ref, server_ref, &token)
                .await
            }
          }
        };
        let mut serve = core::pin::pin!(serve);
        let mut stop_wait = core::pin::pin!(stop_task.wait());
        if matches!(select(&mut stop_wait, &mut serve).await, Either::Left(())) {
          abort.abort();
          let _ = serve.await;
          return Ok(());
        }
        serve
          .await
          .map_err(|err| Error::Invalid(format!("smtp port {port} serve failed: {err}")))
      }
    });
    handle_li.push(task);
  }
  Ok(handle_li)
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
  B: KvStore + anydb_spi_kv::CdcSource + Clone + 'static,
  O: ObjStore + Clone + 'static,
>(
  backend: B,
  obj: Option<O>,
  stop: &Shutdown,
  opt: PreloadedSpawnOpt<'_>,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  let mut handle_li = Vec::new();
  #[cfg(feature = "dns")]
  if opt.enable_dns && let Some(dns) = opt.preloaded.dns.clone() {
    handle_li.extend(spawn_dns_listeners_with_gate(
      backend.clone(),
      stop,
      dns,
      opt.gate.cloned(),
    )?);
  }
  #[cfg(not(feature = "dns"))]
  let _ = opt.enable_dns;
  if opt.enable_mail && let Some(mail) = opt.preloaded.mail.clone() {
    let Some(obj_store) = obj else {
      return Err(Error::Invalid(String::from(
        "mail service requires a configured ObjStore backend",
      )));
    };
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
  if opt.enable_dns && let Some(dns) = opt.preloaded.dns.clone() {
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

/// Spawns enabled per-core DNS and SMTP listeners for registered modules when configured.
#[cfg(feature = "mail_send")]
pub fn spawn_core_services_for<
  B: KvStore + anydb_spi_kv::CdcSource + Clone + 'static,
  O: ObjStore + Clone + 'static,
>(
  backend: B,
  obj: Option<O>,
  stop: &Shutdown,
  dir: &Path,
  enable_dns: bool,
  enable_mail: bool,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  let mut handle_li = Vec::new();
  #[cfg(feature = "dns")]
  let has_dns = enable_dns && dir.join("dns.nt").exists();
  #[cfg(not(feature = "dns"))]
  let has_dns = {
    let _ = enable_dns;
    false
  };
  let has_mail = enable_mail && dir.join("mail.nt").exists();
  if !has_dns && !has_mail {
    return Ok(handle_li);
  }
  if has_dns {
    #[cfg(feature = "dns")]
    {
      let dns = load_dns_config(&dir.join("dns.nt"))
        .map_err(|err| Error::Invalid(format!("dns.nt: {err}")))?;
      let _verify = load_verify_config(&dir.join("dns-verify.nt"))
        .map_err(|err| Error::Invalid(format!("dns-verify.nt: {err}")))?;
      handle_li.extend(spawn_dns_listeners(backend.clone(), stop, dns)?);
    }
  }
  if has_mail {
    let mail = load_server_config(&dir.join("mail.nt"))
      .map_err(|err| Error::Invalid(format!("mail.nt: {err}")))?;
    let Some(obj_store) = obj else {
      return Err(Error::Invalid(String::from(
        "mail service requires a configured ObjStore backend",
      )));
    };
    handle_li.extend(spawn_mail_listeners(backend, obj_store, stop, mail)?);
  }
  Ok(handle_li)
}

/// Spawns enabled per-core DNS listeners when `mail_send` is not compiled in.
#[cfg(not(feature = "mail_send"))]
pub fn spawn_core_services_for<B: KvStore + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dir: &Path,
  enable_dns: bool,
  enable_mail: bool,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  let mut handle_li = Vec::new();
  if enable_mail && dir.join("mail.nt").exists() {
    return Err(Error::Invalid(String::from(
      "mail service is enabled but this binary was built without the mail_send feature",
    )));
  }
  #[cfg(feature = "dns")]
  if enable_dns && dir.join("dns.nt").exists() {
    let dns = load_dns_config(&dir.join("dns.nt"))
      .map_err(|err| Error::Invalid(format!("dns.nt: {err}")))?;
    let _verify = load_verify_config(&dir.join("dns-verify.nt"))
      .map_err(|err| Error::Invalid(format!("dns-verify.nt: {err}")))?;
    handle_li.extend(spawn_dns_listeners(backend, stop, dns)?);
  }
  #[cfg(not(feature = "dns"))]
  let _ = (backend, stop, enable_dns);
  Ok(handle_li)
}

/// Spawns per-core DNS listeners when `dns.nt` exists (`mail_send` requires explicit `ObjStore`).
#[cfg(feature = "mail_send")]
pub fn spawn_core_services<
  B: KvStore + anydb_spi_kv::CdcSource + Clone + 'static,
  O: ObjStore + Clone + 'static,
>(
  backend: B,
  obj: Option<O>,
  stop: &Shutdown,
  dir: &Path,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  spawn_core_services_for(
    backend,
    obj,
    stop,
    dir,
    cfg!(feature = "dns"),
    cfg!(feature = "mail_send"),
  )
}

/// Spawns per-core DNS listeners when `dns.nt` exists.
#[cfg(not(feature = "mail_send"))]
pub fn spawn_core_services<B: KvStore + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dir: &Path,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  spawn_core_services_for(
    backend,
    stop,
    dir,
    cfg!(feature = "dns"),
    false,
  )
}
