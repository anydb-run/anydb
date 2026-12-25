//! Per-core authoritative DNS listener assembly (`UDP` + `TCP` with `SO_REUSEPORT`).

use core::{pin::pin, time::Duration};
use std::{net::SocketAddr, rc::Rc};

use anydb_dns_core::DnsPlane;
use anydb_dns_server::{
  AuthorityService, DnsServerConfig, DynamicZoneSpi, NoDynamic, serve_tcp, serve_udp,
};
#[cfg(feature = "mail_send")]
use anydb_dns_server::{DkimKeyring, MailDynamic};
use anydb_net::Shutdown;
use anydb_spi_kv::KvStore;
#[cfg(feature = "mail_send")]
use anydb_spi_kv::{CdcCursor, CdcSource};
use hio::{Either, JoinHandle, select, spawn_local, tcp::TcpListener, udp::UdpSock};
use hio_exec::sleep;
use hio_sync::AbortSource;
use hio_trait::SockCfg;
use sd_reload::{DrainGate, DrainGuard};

use crate::error::{Error, Result};

#[cfg(feature = "mail_send")]
const CDC_POLL_INTERVAL: Duration = Duration::from_millis(10);
#[cfg(feature = "mail_send")]
const CDC_POLL_BATCH_LIMIT: usize = 256;
const DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Internal configuration for spawning per-core authoritative DNS listeners.
#[derive(Clone)]
struct DnsServiceOpt {
  gate: Option<DrainGate>,
  #[cfg(feature = "mail_send")]
  dynamic: bool,
  #[cfg(feature = "mail_send")]
  dkim_keyring: Option<DkimKeyring>,
}

/// Parses a configured DNS listen socket address (`IP:port` or `[IPv6]:port`).
fn parse_dns_listen_addr(raw: &str) -> Result<SocketAddr> {
  raw
    .parse::<SocketAddr>()
    .map_err(|err| Error::Invalid(format!("invalid dns listen address `{raw}`: {err}")))
}

enum DnsListener {
  Udp(UdpSock),
  Tcp(TcpListener),
}

impl DnsListener {
  const fn label(&self) -> &'static str {
    match self {
      Self::Udp(_) => "udp",
      Self::Tcp(_) => "tcp",
    }
  }
}

async fn wait_stop_or_drain(stop: &Shutdown, gate: Option<&DrainGate>) {
  let Some(gate) = gate else {
    stop.wait().await;
    return;
  };
  let mut stop_wait = pin!(stop.wait());
  loop {
    if gate.is_draining() {
      return;
    }
    let mut tick = pin!(sleep(DRAIN_POLL_INTERVAL));
    if matches!(select(&mut stop_wait, &mut tick).await, Either::Left(())) {
      return;
    }
  }
}

async fn serve_with_stop<B: KvStore + Clone + 'static, D: DynamicZoneSpi + 'static>(
  listener: DnsListener,
  authority: Rc<AuthorityService<B, D>>,
  dns_cfg: DnsServerConfig,
  stop: Shutdown,
  gate: Option<DrainGate>,
) -> Result<()> {
  let label = listener.label();
  let drain_guard: Option<DrainGuard> = match gate.as_ref() {
    Some(drain_gate) => match drain_gate.enter() {
      Some(guard) => Some(guard),
      None => return Ok(()),
    },
    None => None,
  };
  let abort = AbortSource::new();
  let token = abort.token();
  let mut serve = pin!(async {
    match listener {
      DnsListener::Udp(sock) => serve_udp(sock, &*authority, &dns_cfg, &token).await,
      DnsListener::Tcp(tcp) => serve_tcp(tcp, &*authority, &dns_cfg, &token).await,
    }
  });
  let mut halt_wait = pin!(wait_stop_or_drain(&stop, gate.as_ref()));
  let res = if matches!(select(&mut halt_wait, &mut serve).await, Either::Left(())) {
    abort.abort();
    match serve.await {
      Ok(()) => Ok(()),
      Err(err) => {
        log::warn!("dns {label} serve shutdown returned error: {err}");
        Err(Error::Invalid(format!(
          "dns {label} shutdown failed: {err}"
        )))
      }
    }
  } else {
    serve
      .await
      .map_err(|err| Error::Invalid(format!("dns {label} serve failed: {err}")))
  };
  drop(drain_guard);
  res
}

#[cfg(feature = "mail_send")]
async fn sync_cdc_once<B: KvStore + CdcSource + Clone + 'static, D: DynamicZoneSpi + 'static>(
  authority: &AuthorityService<B, D>,
  cursor: &mut CdcCursor,
) {
  let store = authority.dns_plane().store();
  loop {
    match store.poll_cdc(*cursor, CDC_POLL_BATCH_LIMIT, None).await {
      Ok(page) => {
        for event in &page.event_li {
          let _ = authority.apply_cdc_event(event);
        }
        if page.next_cursor > *cursor {
          *cursor = page.next_cursor;
        }
        if !page.has_more || page.event_li.is_empty() {
          break;
        }
      }
      Err(err) => {
        log::debug!("dns cdc poll failed: {err}");
        break;
      }
    }
  }
}

#[cfg(feature = "mail_send")]
async fn watch_cdc<B: KvStore + CdcSource + Clone + 'static, D: DynamicZoneSpi + 'static>(
  authority: Rc<AuthorityService<B, D>>,
  stop: Shutdown,
  gate: Option<DrainGate>,
) -> Result<()> {
  let mut cursor = CdcCursor::ZERO;
  sync_cdc_once(&authority, &mut cursor).await;
  let mut halt_wait = pin!(wait_stop_or_drain(&stop, gate.as_ref()));
  loop {
    let mut tick = pin!(sleep(CDC_POLL_INTERVAL));
    if matches!(select(&mut halt_wait, &mut tick).await, Either::Left(())) {
      break;
    }
    sync_cdc_once(&authority, &mut cursor).await;
  }
  Ok(())
}

#[cfg(feature = "mail_send")]
fn spawn_authority_tasks<B: KvStore + CdcSource + Clone + 'static, D: DynamicZoneSpi + 'static>(
  authority: Rc<AuthorityService<B, D>>,
  udp_sock: UdpSock,
  tcp_listener: TcpListener,
  stop: &Shutdown,
  dns_cfg: DnsServerConfig,
  gate: Option<DrainGate>,
) -> Vec<JoinHandle<Result<()>>> {
  vec![
    spawn_local(serve_with_stop(
      DnsListener::Udp(udp_sock),
      Rc::clone(&authority),
      dns_cfg.clone(),
      stop.clone(),
      gate.clone(),
    )),
    spawn_local(serve_with_stop(
      DnsListener::Tcp(tcp_listener),
      Rc::clone(&authority),
      dns_cfg,
      stop.clone(),
      gate.clone(),
    )),
    spawn_local(watch_cdc(authority, stop.clone(), gate)),
  ]
}

#[cfg(not(feature = "mail_send"))]
fn spawn_authority_tasks<B: KvStore + Clone + 'static, D: DynamicZoneSpi + 'static>(
  authority: Rc<AuthorityService<B, D>>,
  udp_sock: UdpSock,
  tcp_listener: TcpListener,
  stop: &Shutdown,
  dns_cfg: DnsServerConfig,
  gate: Option<DrainGate>,
) -> Vec<JoinHandle<Result<()>>> {
  vec![
    spawn_local(serve_with_stop(
      DnsListener::Udp(udp_sock),
      Rc::clone(&authority),
      dns_cfg.clone(),
      stop.clone(),
      gate.clone(),
    )),
    spawn_local(serve_with_stop(
      DnsListener::Tcp(tcp_listener),
      authority,
      dns_cfg,
      stop.clone(),
      gate,
    )),
  ]
}

/// Spawns per-core authoritative DNS UDP and TCP listeners with `SO_REUSEPORT`.
#[cfg(feature = "mail_send")]
pub fn spawn_dns_listeners<B: KvStore + CdcSource + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dns_cfg: DnsServerConfig,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  spawn_dns_listeners_with_gate(backend, stop, dns_cfg, None)
}

/// Spawns per-core authoritative DNS UDP and TCP listeners with `SO_REUSEPORT`.
#[cfg(not(feature = "mail_send"))]
pub fn spawn_dns_listeners<B: KvStore + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dns_cfg: DnsServerConfig,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  spawn_dns_listeners_with_gate(backend, stop, dns_cfg, None)
}

/// Spawns per-core authoritative DNS UDP and TCP listeners gated by an optional [`DrainGate`].
#[cfg(feature = "mail_send")]
pub fn spawn_dns_listeners_with_gate<B: KvStore + CdcSource + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dns_cfg: DnsServerConfig,
  gate: Option<DrainGate>,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  spawn_dns_listeners_with_opt(
    backend,
    stop,
    dns_cfg,
    DnsServiceOpt {
      gate,
      dynamic: true,
      dkim_keyring: None,
    },
  )
}

/// Spawns per-core authoritative DNS UDP and TCP listeners gated by an optional [`DrainGate`].
#[cfg(not(feature = "mail_send"))]
pub fn spawn_dns_listeners_with_gate<B: KvStore + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dns_cfg: DnsServerConfig,
  gate: Option<DrainGate>,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  spawn_dns_listeners_with_opt(backend, stop, dns_cfg, DnsServiceOpt { gate })
}

/// Spawns per-core authoritative DNS listeners sharing one [`AuthorityService`] with explicit options.
#[cfg(feature = "mail_send")]
fn spawn_dns_listeners_with_opt<B: KvStore + CdcSource + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dns_cfg: DnsServerConfig,
  opt: DnsServiceOpt,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  if opt.gate.as_ref().is_some_and(DrainGate::is_draining) {
    return Ok(Vec::new());
  }
  let addr = parse_dns_listen_addr(&dns_cfg.listen_addr)?;
  let core = hio::current_net_core();
  let udp_sock = UdpSock::bind_with_cfg(core.clone(), addr, &SockCfg::new().with_reuse_addr_port())
    .map_err(|err| Error::Invalid(format!("dns udp bind failed: {err}")))?;
  let tcp_listener = TcpListener::bind_reused(core, addr)
    .map_err(|err| Error::Invalid(format!("dns tcp bind failed: {err}")))?;
  let plane = DnsPlane::new(backend)
    .map_err(|err| Error::Invalid(format!("dns plane init failed: {err}")))?;
  if opt.dynamic {
    anydb_mail_core::register_mail_schemas(plane.rel());
    let root_base = dns_cfg.root_base.as_deref().map(str::trim).unwrap_or("");
    let dynamic = MailDynamic::new(plane.rel().clone(), root_base)
      .map_err(|err| Error::Invalid(format!("dns dynamic init failed: {err}")))?;
    let dynamic = match opt.dkim_keyring {
      Some(keyring) => dynamic.with_dkim_keyring(keyring),
      None => dynamic,
    };
    let authority = Rc::new(AuthorityService::new(plane, dynamic, dns_cfg.clone()));
    return Ok(spawn_authority_tasks(
      authority,
      udp_sock,
      tcp_listener,
      stop,
      dns_cfg,
      opt.gate,
    ));
  }
  let authority = Rc::new(AuthorityService::new(plane, NoDynamic, dns_cfg.clone()));
  Ok(spawn_authority_tasks(
    authority,
    udp_sock,
    tcp_listener,
    stop,
    dns_cfg,
    opt.gate,
  ))
}

/// Spawns per-core authoritative DNS listeners sharing one [`AuthorityService`] with explicit options.
#[cfg(not(feature = "mail_send"))]
fn spawn_dns_listeners_with_opt<B: KvStore + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dns_cfg: DnsServerConfig,
  opt: DnsServiceOpt,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  if opt.gate.as_ref().is_some_and(DrainGate::is_draining) {
    return Ok(Vec::new());
  }
  let addr = parse_dns_listen_addr(&dns_cfg.listen_addr)?;
  let core = hio::current_net_core();
  let udp_sock = UdpSock::bind_with_cfg(core.clone(), addr, &SockCfg::new().with_reuse_addr_port())
    .map_err(|err| Error::Invalid(format!("dns udp bind failed: {err}")))?;
  let tcp_listener = TcpListener::bind_reused(core, addr)
    .map_err(|err| Error::Invalid(format!("dns tcp bind failed: {err}")))?;
  let plane = DnsPlane::new(backend)
    .map_err(|err| Error::Invalid(format!("dns plane init failed: {err}")))?;
  let authority = Rc::new(AuthorityService::new(plane, NoDynamic, dns_cfg.clone()));
  Ok(spawn_authority_tasks(
    authority,
    udp_sock,
    tcp_listener,
    stop,
    dns_cfg,
    opt.gate,
  ))
}
