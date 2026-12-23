//! Compile-time DNS and mail service wiring for the top-level daemon.

#[cfg(feature = "dns")]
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
use hio::{JoinHandle, tcp::TcpListener};
#[cfg(feature = "dns")]
use hio::udp::UdpSock;
#[cfg(feature = "dns")]
use hio_trait::SockCfg;

use crate::error::{Error, Result};
#[cfg(feature = "mail_send")]
use crate::worker_obj::KvObjStore;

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

/// Validates startup configuration against the compiled feature set and active modules.
pub fn validate_startup(dir: &Path) -> Result<MailDnsCfg> {
  load_mail_dns_cfg(dir)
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
pub fn mail_email_binding<B: KvStore + Clone>(
  backend: B,
  tenant_id: anydb_spi_type::TenantId,
  bucket_resource_id: u64,
) -> Result<MailEmailBinding<B, KvObjStore<B>>> {
  let obj = KvObjStore::new(backend.clone());
  let plane = MailPlane::new(backend, obj)
    .map_err(|err| Error::Invalid(format!("mail plane init failed: {err}")))?;
  Ok(MailEmailBinding::new(plane, tenant_id, bucket_resource_id))
}

/// Initializes the default root mail CNAME base domain (`base_id = 1`).
#[cfg(feature = "mail_send")]
pub async fn init_root_mail_base<B: KvStore + Clone>(
  backend: B,
  base_domain: &str,
  now_ms: u64,
) -> Result<()> {
  use anydb_spi_type::TenantId;

  let obj = KvObjStore::new(backend.clone());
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
pub fn spawn_mail_listeners<B: KvStore + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  mail_cfg: MailServerConfig,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  use anydb_mail_core::MailPlane;
  use anydb_mail_server::MailServer;
  use hio_smtp::{ServerRole, SmtpServer, SmtpServerCfg};

  let obj = KvObjStore::new(backend.clone());
  let plane = MailPlane::new(backend, obj)
    .map_err(|err| Error::Invalid(format!("mail plane init failed: {err}")))?;
  let server = Rc::new(MailServer::new(plane, mail_cfg.clone()));
  let core = hio::current_net_core();
  let pool = core.shared_pool();
  let mut port_li = mail_cfg.port_li.clone();
  port_li.sort_unstable();
  port_li.dedup();

  let mut handle_li = Vec::with_capacity(port_li.len());
  for port in port_li {
    let role = match port {
      25 => ServerRole::Inbound25,
      465 => ServerRole::Submit465,
      587 => ServerRole::Submit587,
      _ => continue,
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
    let task = hio::spawn_local(async move {
      let abort = hio_sync::AbortSource::new();
      let token = abort.token();
      let server_ref: &MailServer<_, _, _, _> = &mail_srv;
      let serve = async {
        match role {
          ServerRole::Inbound25 => {
            smtp
              .serve_inbound_listener(listener, &*server_ref, &*server_ref, &token)
              .await
          }
          _ => {
            smtp
              .serve_submit_listener(listener, &*server_ref, &*server_ref, &token)
              .await
          }
        }
      };
      let mut serve = core::pin::pin!(serve);
      let mut stop_wait = core::pin::pin!(stop_task.wait());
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
        .map_err(|err| Error::Invalid(format!("smtp port {port} serve failed: {err}")))
    });
    handle_li.push(task);
  }
  Ok(handle_li)
}

/// Spawns enabled per-core DNS and SMTP listeners for registered modules when configuration files exist.
pub fn spawn_core_services_for<B: KvStore + Clone + 'static>(
  backend: B,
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
  #[cfg(feature = "mail_send")]
  let has_mail = enable_mail && dir.join("mail.nt").exists();
  #[cfg(not(feature = "mail_send"))]
  let has_mail = {
    let _ = enable_mail;
    false
  };
  if !has_dns && !has_mail {
    return Ok(handle_li);
  }
  let cfg = load_mail_dns_cfg(dir)?;
  #[cfg(feature = "dns")]
  if has_dns {
    handle_li.extend(spawn_dns_listeners(backend.clone(), stop, cfg.dns)?);
  }
  #[cfg(feature = "mail_send")]
  if has_mail {
    handle_li.extend(spawn_mail_listeners(backend, stop, cfg.mail)?);
  }
  #[cfg(not(feature = "mail_send"))]
  let _ = backend;
  Ok(handle_li)
}

/// Spawns per-core DNS and SMTP listeners when configuration files exist under `dir`.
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
    cfg!(feature = "mail_send"),
  )
}
