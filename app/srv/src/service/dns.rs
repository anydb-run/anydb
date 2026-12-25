//! Per-core authoritative DNS listener assembly (`UDP` + `TCP` with `SO_REUSEPORT`).

use core::pin::pin;
#[cfg(feature = "mail_send")]
use core::result::Result as CoreResult;
#[cfg(feature = "mail_send")]
use core::time::Duration;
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
#[cfg(feature = "mail_send")]
use hio_ctrl::{BackoffState, ExpBackoff};
#[cfg(feature = "mail_send")]
use hio_exec::sleep;
use hio_sync::AbortSource;
use hio_trait::SockCfg;
use sd_reload::{DrainGate, DrainGuard};

use crate::error::{Error, Result};

#[cfg(feature = "mail_send")]
const CDC_POLL_BATCH_LIMIT: usize = 256;
#[cfg(feature = "mail_send")]
const CDC_ERR_BACKOFF_MIN: Duration = Duration::from_millis(50);
#[cfg(feature = "mail_send")]
const CDC_ERR_BACKOFF_MAX: Duration = Duration::from_secs(5);
#[cfg(feature = "mail_send")]
const CDC_IDLE_BACKOFF_MIN: Duration = Duration::from_millis(25);
#[cfg(feature = "mail_send")]
const CDC_IDLE_BACKOFF_MAX: Duration = Duration::from_secs(5);

/// Internal configuration for spawning per-core authoritative DNS listeners.
#[derive(Clone)]
struct DnsServiceOpt {
  gate: Option<DrainGate>,
  #[cfg(feature = "mail_send")]
  dkim_keyring: DkimKeyring,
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
  let _ = select(pin!(stop.wait()), pin!(gate.wait_draining())).await;
}

struct ServeStopOpt {
  stop: Shutdown,
  gate: Option<DrainGate>,
  drain_guard: Option<DrainGuard>,
}

async fn serve_with_stop<B: KvStore + Clone + 'static, D: DynamicZoneSpi + 'static>(
  listener: DnsListener,
  authority: Rc<AuthorityService<B, D>>,
  dns_cfg: DnsServerConfig,
  opt: ServeStopOpt,
) -> Result<()> {
  let label = listener.label();
  let ServeStopOpt {
    stop,
    gate,
    drain_guard,
  } = opt;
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
fn duration_backoff(min: Duration, max: Duration) -> BackoffState {
  let base_us = u64::try_from(min.as_micros())
    .unwrap_or(u64::MAX)
    .max(1)
    .saturating_mul(2);
  let cap_us = u64::try_from(max.as_micros())
    .unwrap_or(u64::MAX)
    .max(base_us);
  ExpBackoff::new(base_us, cap_us, 63).state()
}

#[cfg(feature = "mail_send")]
fn next_monotonic_backoff(backoff: &mut BackoffState) -> Duration {
  let cfg = backoff.cfg();
  let shift = backoff.attempt().min(cfg.max_shift());
  let ceil_us = cfg
    .base_us()
    .checked_shl(shift)
    .unwrap_or(cfg.cap_us())
    .min(cfg.cap_us())
    .max(1);
  let floor_us = ceil_us / 2;
  let span_us = (ceil_us / 4).max(1);
  let raw_us = u64::try_from(backoff.next_delay().as_micros()).unwrap_or(ceil_us);
  let jitter_us = raw_us.saturating_sub(1) % span_us;
  Duration::from_micros(floor_us.saturating_add(jitter_us).max(1))
}

#[cfg(feature = "mail_send")]
#[derive(Default)]
struct SyncCdcOutcome {
  event_cnt: usize,
  invalidated_cnt: usize,
}

#[cfg(feature = "mail_send")]
async fn sync_cdc_once<B: KvStore + CdcSource + Clone + 'static, D: DynamicZoneSpi + 'static>(
  authority: &AuthorityService<B, D>,
  cursor: &mut CdcCursor,
) -> CoreResult<SyncCdcOutcome, String> {
  let store = authority.dns_plane().store();
  let mut outcome = SyncCdcOutcome::default();
  loop {
    match store.poll_cdc(*cursor, CDC_POLL_BATCH_LIMIT, None).await {
      Ok(page) => {
        outcome.event_cnt = outcome.event_cnt.saturating_add(page.event_li.len());
        for event in &page.event_li {
          if authority.apply_cdc_event(event) {
            outcome.invalidated_cnt = outcome.invalidated_cnt.saturating_add(1);
          }
        }
        if page.next_cursor > *cursor {
          *cursor = page.next_cursor;
        }
        if !page.has_more || page.event_li.is_empty() {
          return Ok(outcome);
        }
      }
      Err(err) => return Err(err.to_string()),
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
  let mut err_backoff = duration_backoff(CDC_ERR_BACKOFF_MIN, CDC_ERR_BACKOFF_MAX);
  let mut idle_backoff = duration_backoff(CDC_IDLE_BACKOFF_MIN, CDC_IDLE_BACKOFF_MAX);
  let mut halt_wait = pin!(wait_stop_or_drain(&stop, gate.as_ref()));
  loop {
    if stop.hit() || gate.as_ref().is_some_and(DrainGate::is_draining) {
      break;
    }
    let delay = match sync_cdc_once(&authority, &mut cursor).await {
      Ok(outcome) => {
        err_backoff.reset();
        if outcome.invalidated_cnt > 0 {
          log::debug!(
            "dns cdc invalidated {} cache entries across {} events",
            outcome.invalidated_cnt,
            outcome.event_cnt
          );
        }
        if outcome.event_cnt > 0 {
          idle_backoff.reset();
        }
        next_monotonic_backoff(&mut idle_backoff)
      }
      Err(err) => {
        log::debug!("dns cdc poll failed: {err}");
        idle_backoff.reset();
        next_monotonic_backoff(&mut err_backoff)
      }
    };
    let mut tick = pin!(sleep(delay));
    if matches!(select(&mut halt_wait, &mut tick).await, Either::Left(())) {
      break;
    }
  }
  Ok(())
}

type ListenerGuards = (Option<DrainGuard>, Option<DrainGuard>);

fn enter_listener_guards(gate: Option<&DrainGate>) -> Option<ListenerGuards> {
  let Some(gate) = gate else {
    return Some((None, None));
  };
  let udp_guard = gate.enter()?;
  let tcp_guard = gate.enter()?;
  Some((Some(udp_guard), Some(tcp_guard)))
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
  // Acquire listener DrainGuards synchronously before `spawn_local` so
  // `gate.in_flight()` reflects bound listeners immediately upon return.
  let Some((udp_guard, tcp_guard)) = enter_listener_guards(gate.as_ref()) else {
    return Vec::new();
  };
  vec![
    spawn_local(serve_with_stop(
      DnsListener::Udp(udp_sock),
      Rc::clone(&authority),
      dns_cfg.clone(),
      ServeStopOpt {
        stop: stop.clone(),
        gate: gate.clone(),
        drain_guard: udp_guard,
      },
    )),
    spawn_local(serve_with_stop(
      DnsListener::Tcp(tcp_listener),
      Rc::clone(&authority),
      dns_cfg,
      ServeStopOpt {
        stop: stop.clone(),
        gate: gate.clone(),
        drain_guard: tcp_guard,
      },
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
  // Acquire listener DrainGuards synchronously before `spawn_local` so
  // `gate.in_flight()` reflects bound listeners immediately upon return.
  let Some((udp_guard, tcp_guard)) = enter_listener_guards(gate.as_ref()) else {
    return Vec::new();
  };
  vec![
    spawn_local(serve_with_stop(
      DnsListener::Udp(udp_sock),
      Rc::clone(&authority),
      dns_cfg.clone(),
      ServeStopOpt {
        stop: stop.clone(),
        gate: gate.clone(),
        drain_guard: udp_guard,
      },
    )),
    spawn_local(serve_with_stop(
      DnsListener::Tcp(tcp_listener),
      authority,
      dns_cfg,
      ServeStopOpt {
        stop: stop.clone(),
        gate,
        drain_guard: tcp_guard,
      },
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
      dkim_keyring: DkimKeyring::new(),
    },
  )
}

/// Spawns per-core authoritative DNS UDP and TCP listeners gated by [`DrainGate`]
/// and configured with an explicit shared [`DkimKeyring`].
#[cfg(feature = "mail_send")]
pub fn spawn_dns_listeners_with_keyring<B: KvStore + CdcSource + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dns_cfg: DnsServerConfig,
  gate: Option<DrainGate>,
  dkim_keyring: DkimKeyring,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  spawn_dns_listeners_with_opt(backend, stop, dns_cfg, DnsServiceOpt { gate, dkim_keyring })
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
  let root_base_opt = dns_cfg
    .root_base
    .as_deref()
    .map(str::trim)
    .filter(|s| !s.is_empty());
  let has_keyring = opt.dkim_keyring.active_ver().is_some();
  if root_base_opt.is_some() && !has_keyring {
    return Err(Error::Invalid(String::from(
      "dynamic dns with root_base requires a non-empty DkimKeyring",
    )));
  }
  if has_keyring || root_base_opt.is_some() {
    anydb_mail_core::register_mail_schemas(plane.rel());
    let root_base = root_base_opt.unwrap_or("");
    let dynamic = MailDynamic::new(plane.rel().clone(), root_base)
      .map_err(|err| Error::Invalid(format!("dns dynamic init failed: {err}")))?
      .with_dkim_keyring(opt.dkim_keyring);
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
