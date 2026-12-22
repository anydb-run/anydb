//! Compile-time DNS and mail service wiring for the top-level daemon.

use std::{
  net::{SocketAddr, TcpListener, UdpSocket},
  path::Path,
  rc::Rc,
};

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
pub type ServiceEngineHub = anydb_spi_tenant::EngineHub<
  anydb_spi_tenant::EngineLink<
    anydb_mail_core::MailEngineAdapter,
    anydb_spi_tenant::EngineLink<anydb_dns_core::DnsEngineAdapter, anydb_spi_tenant::EngineEnd>,
  >,
>;

/// Builds the compile-time engine hub with DNS and mail adapters.
#[cfg(feature = "mail_send")]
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

/// Initializes the default root mail CNAME base domain (`base_id = 1`).
#[cfg(feature = "mail_send")]
pub async fn init_root_mail_base<B: anydb_spi_kv::KvStore + Clone>(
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

/// Spawns per-core DNS and SMTP listeners when `/etc/anydb` configuration files exist.
#[cfg(feature = "dns")]
pub fn spawn_core_services<B: anydb_spi_kv::KvStore + Clone + 'static>(
  engine: &Rc<anydb_pg_engine::EngineCtx<B>>,
  stop: &anydb_net::Shutdown,
  dir: &Path,
) -> Result<Vec<hio::JoinHandle<Result<()>>>> {
  let mut handle_li = Vec::new();
  if !dir.join("dns.nt").exists() {
    return Ok(handle_li);
  }
  let cfg = load_mail_dns_cfg(dir)?;
  let core = hio::current_net_core();
  let addr = cfg
    .dns
    .listen_addr
    .parse::<SocketAddr>()
    .or_else(|_| format!("{}:{}", cfg.dns.listen_addr, cfg.dns.listen_port).parse::<SocketAddr>())
    .map_err(|_| {
      Error::Invalid(format!(
        "invalid dns listen address `{}`",
        cfg.dns.listen_addr
      ))
    })?;
  let udp =
    UdpSocket::bind(addr).map_err(|err| Error::Invalid(format!("dns udp bind failed: {err}")))?;
  let _ = udp.set_nonblocking(true);
  let udp_sock = anydb_dns_server::adopt_udp(core.clone(), udp)
    .map_err(|err| Error::Invalid(format!("dns udp adopt failed: {err}")))?;
  let tcp =
    TcpListener::bind(addr).map_err(|err| Error::Invalid(format!("dns tcp bind failed: {err}")))?;
  let _ = tcp.set_nonblocking(true);
  let tcp_listener = anydb_dns_server::adopt_tcp(core.clone(), tcp)
    .map_err(|err| Error::Invalid(format!("dns tcp adopt failed: {err}")))?;
  let dns_cfg = cfg.dns.clone();
  let dns_backend = engine.backend.clone();
  let dns_stop = stop.clone();
  let join_udp = hio::spawn_local(async move {
    let plane = anydb_dns_core::DnsPlane::new(dns_backend)
      .map_err(|err| Error::Invalid(format!("dns plane init failed: {err}")))?;
    let authority =
      anydb_dns_server::AuthorityService::new(plane, anydb_dns_server::NoDynamic, dns_cfg.clone());
    let abort = hio_sync::AbortSource::new();
    let token = abort.token();
    let serve = anydb_dns_server::serve_udp(udp_sock, &authority, &dns_cfg, &token);
    let mut serve = core::pin::pin!(serve);
    let mut stop_wait = core::pin::pin!(dns_stop.wait());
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
  let dns_cfg = cfg.dns.clone();
  let dns_backend = engine.backend.clone();
  let dns_stop = stop.clone();
  let join_tcp = hio::spawn_local(async move {
    let plane = anydb_dns_core::DnsPlane::new(dns_backend)
      .map_err(|err| Error::Invalid(format!("dns plane init failed: {err}")))?;
    let authority =
      anydb_dns_server::AuthorityService::new(plane, anydb_dns_server::NoDynamic, dns_cfg.clone());
    let abort = hio_sync::AbortSource::new();
    let token = abort.token();
    let serve = anydb_dns_server::serve_tcp(tcp_listener, &authority, &dns_cfg, &token);
    let mut serve = core::pin::pin!(serve);
    let mut stop_wait = core::pin::pin!(dns_stop.wait());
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

  #[cfg(feature = "mail_send")]
  if dir.join("mail.nt").exists() {
    let mail_cfg = cfg.mail.clone();
    let mail_backend = engine.backend.clone();
    let mail_stop = stop.clone();
    let join_mail = hio::spawn_local(async move {
      use anydb_mail_core::MailPlane;
      use anydb_mail_server::MailServer;
      use hio_smtp::{ServerRole, SmtpServer, SmtpServerCfg};

      use crate::{error::Error, worker_obj::KvObjStore};
      let obj = KvObjStore::new(mail_backend.clone());
      let plane = MailPlane::new(mail_backend, obj)
        .map_err(|err| Error::Invalid(format!("mail plane init failed: {err}")))?;
      let server = Rc::new(MailServer::new(plane, mail_cfg.clone()));
      let core = hio::current_net_core();
      let pool = core.shared_pool();
      let mut port_li = mail_cfg.port_li.clone();
      port_li.sort_unstable();
      port_li.dedup();
      let mut tasks = Vec::new();
      for port in port_li {
        let role = match port {
          25 => ServerRole::Inbound25,
          465 => ServerRole::Submit465,
          587 => ServerRole::Submit587,
          _ => continue,
        };
        let std_listener = TcpListener::bind(("0.0.0.0", port))
          .map_err(|err| Error::Invalid(format!("smtp bind port {port} failed: {err}")))?;
        let _ = std_listener.set_nonblocking(true);
        let listener = SmtpServer::from_std_listener(core.clone(), std_listener)
          .map_err(|err| Error::Invalid(format!("smtp adopt port {port} failed: {err}")))?;
        let base_cfg = SmtpServerCfg::new(role, mail_cfg.hostname.clone());
        let smtp_cfg = SmtpServerCfg {
          max_msg_byte: mail_cfg.max_msg_byte,
          enable_starttls: !matches!(role, ServerRole::Submit465),
          ..base_cfg
        };
        let smtp = SmtpServer::plaintext(smtp_cfg, pool.clone());
        let mail_srv = Rc::clone(&server);
        let stop_task = mail_stop.clone();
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
        tasks.push(task);
      }
      let mut stop_wait = core::pin::pin!(mail_stop.wait());
      stop_wait.as_mut().await;
      for task in tasks {
        let _ = task.await;
      }
      Ok(())
    });
    handle_li.push(join_mail);
  }
  Ok(handle_li)
}
