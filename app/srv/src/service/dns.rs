//! Per-core authoritative DNS listener assembly (`UDP` + `TCP` with `SO_REUSEPORT`).

use core::{
  pin::pin,
  sync::atomic::{AtomicU64, Ordering},
};
use std::{
  collections::BTreeSet,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  process,
  rc::Rc,
  time::Duration,
};

use anydb_dns_core::DnsPlane;
use anydb_dns_server::{
  AuthorityService, DnsServerConfig, DynamicZoneSpi, NoDynamic, adopt_tcp, adopt_udp, serve_tcp,
  serve_udp,
};
#[cfg(feature = "mail_send")]
use anydb_dns_server::{DkimKeyring, MailDynamic};
use anydb_dns_verify::{
  HioLookup, LookupSpi, MailVerifyCols, QueueClaimReq, VERIFY_QUEUE_BUCKET_CNT, VerifyConfig,
  VerifyReq, claim_due_verify_queue, patrol_nodes, verify_domain,
};
use anydb_net::Shutdown;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_tenant::{Error as TenantError, TenantPlane};
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, JoinHandle, cold_pin, select, sleep, spawn_local};
use hio_sync::AbortSource;
use hio_trait::SockCfg;
use sd_reload::{DrainGate, DrainGuard};

type TcpListener = hio_tcp::TcpListener<hio::PlatDriver>;
type UdpSock = hio_udp::UdpSock<hio::PlatDriver>;

pub(super) use super::wait_stop_or_drain;
use super::{TenantPlaneEmitter, dns_cdc::watch_cdc, systemd_socket};
use crate::error::{Error, Result};

const VERIFY_INITIAL_DELAY: Duration = Duration::from_millis(250);
const VERIFY_IDLE_MIN_MS: u64 = 500;
const VERIFY_IDLE_MAX_MS: u64 = 5_000;
const VERIFY_ERR_MIN: Duration = Duration::from_millis(500);
const VERIFY_ERR_MAX: Duration = Duration::from_secs(5);
const VERIFY_CLAIM_LIMIT: usize = 64;
const VERIFY_BUCKET_MAX_BATCHES: usize = 16;
const VERIFY_LOOKUP_TIMEOUT: Duration = Duration::from_secs(2);
const DEFAULT_DNS_PORT: u16 = 53;

static VERIFY_OWNER_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_verify_owner_id() -> u64 {
  let seq = VERIFY_OWNER_SEQ.fetch_add(1, Ordering::Relaxed);
  let pid = u64::from(process::id());
  ((pid << 32) ^ seq).max(1)
}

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

/// Resolves the effective DNS bind address combining `listen_addr` and `listen_port`.
///
/// Rejects bare host strings without a port and explicit non-default port mismatches,
/// while applying `listen_port` when `listen_addr` remains on the default port `53`.
fn resolve_dns_listen_addr(dns_cfg: &DnsServerConfig) -> Result<SocketAddr> {
  let mut addr = parse_dns_listen_addr(&dns_cfg.listen_addr)?;
  let cfg_port = dns_cfg.listen_port;
  if cfg_port == 0 || addr.port() == 0 || addr.port() == cfg_port {
    return Ok(addr);
  }
  if addr.port() == DEFAULT_DNS_PORT {
    addr.set_port(cfg_port);
    return Ok(addr);
  }
  if cfg_port == DEFAULT_DNS_PORT {
    return Ok(addr);
  }
  Err(Error::Invalid(format!(
    "dns listen_addr port {} conflicts with listen_port {cfg_port}",
    addr.port()
  )))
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
  let res = match select(&mut halt_wait, &mut serve).await {
    Either::Left(()) => {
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
    }
    Either::Right(serve_res) => {
      serve_res.map_err(|err| Error::Invalid(format!("dns {label} serve failed: {err}")))
    }
  };
  drop(drain_guard);
  res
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
  let udp_authority = Rc::clone(&authority);
  let udp_cfg = dns_cfg.clone();
  let udp_stop = stop.clone();
  let udp_gate = gate.clone();
  let tcp_authority = Rc::clone(&authority);
  let tcp_stop = stop.clone();
  let tcp_gate = gate.clone();
  let cdc_stop = stop.clone();
  vec![
    spawn_local(cold_pin(move || {
      serve_with_stop(
        DnsListener::Udp(udp_sock),
        udp_authority,
        udp_cfg,
        ServeStopOpt {
          stop: udp_stop,
          gate: udp_gate,
          drain_guard: udp_guard,
        },
      )
    })),
    spawn_local(cold_pin(move || {
      serve_with_stop(
        DnsListener::Tcp(tcp_listener),
        tcp_authority,
        dns_cfg,
        ServeStopOpt {
          stop: tcp_stop,
          gate: tcp_gate,
          drain_guard: tcp_guard,
        },
      )
    })),
    spawn_local(cold_pin(move || watch_cdc(authority, cdc_stop, gate))),
  ]
}

/// Spawns per-core authoritative DNS UDP and TCP listeners with `SO_REUSEPORT`.
pub fn spawn_dns_listeners<B: KvStore + CdcSource + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dns_cfg: DnsServerConfig,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  spawn_dns_listeners_with_gate(backend, stop, dns_cfg, None)
}

/// Spawns per-core authoritative DNS UDP and TCP listeners gated by an optional [`DrainGate`].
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
      #[cfg(feature = "mail_send")]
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

/// Spawns per-core authoritative DNS listeners sharing one [`AuthorityService`] with explicit options.
fn spawn_dns_listeners_with_opt<B: KvStore + CdcSource + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dns_cfg: DnsServerConfig,
  opt: DnsServiceOpt,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  if opt.gate.as_ref().is_some_and(DrainGate::is_draining) {
    return Ok(Vec::new());
  }
  let addr = resolve_dns_listen_addr(&dns_cfg)?;
  let port = addr.port();
  let core = hio::current_net_core();
  let udp_sock = match systemd_socket::adopt_udp_socket(port)? {
    Some(std_sock) => adopt_udp(core.clone(), std_sock)
      .map_err(|err| Error::Invalid(format!("dns adopt udp port {port} failed: {err}")))?,
    None => UdpSock::bind_with_cfg(core.clone(), addr, &SockCfg::new().with_reuse_addr_port())
      .map_err(|err| Error::Invalid(format!("dns udp bind failed: {err}")))?,
  };
  let tcp_listener = match systemd_socket::adopt_tcp_listener(port)? {
    Some(std_listener) => adopt_tcp(core.clone(), std_listener)
      .map_err(|err| Error::Invalid(format!("dns adopt tcp port {port} failed: {err}")))?,
    None => TcpListener::bind_reused(core, addr)
      .map_err(|err| Error::Invalid(format!("dns tcp bind failed: {err}")))?,
  };
  let plane = DnsPlane::new(backend)
    .map_err(|err| Error::Invalid(format!("dns plane init failed: {err}")))?;
  #[cfg(feature = "mail_send")]
  {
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
      let root_base = root_base_opt.unwrap_or_default();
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

fn unix_now_ms() -> u64 {
  anydb_base::now_ms()
}

fn verify_idle_bounds(verify_cfg: &VerifyConfig) -> (Duration, Duration) {
  let base_ms = verify_cfg
    .retry_backoff_ms
    .first()
    .copied()
    .unwrap_or(VERIFY_IDLE_MIN_MS)
    .clamp(VERIFY_IDLE_MIN_MS, VERIFY_IDLE_MAX_MS);
  (
    Duration::from_millis(base_ms),
    Duration::from_millis(VERIFY_IDLE_MAX_MS),
  )
}

struct VerifyLoopCtx<'a, B, L>
where
  B: KvStore + CdcSource + Clone,
  L: LookupSpi,
{
  plane: &'a DnsPlane<B>,
  cols: &'a MailVerifyCols,
  lookup: &'a L,
  emitter: &'a TenantPlaneEmitter<B>,
  verify_cfg: &'a VerifyConfig,
}

async fn run_dns_verify_loop<B, L>(
  ctx: VerifyLoopCtx<'_, B, L>,
  stop: Shutdown,
  gate: Option<DrainGate>,
) -> Result<()>
where
  B: KvStore + CdcSource + Clone + 'static,
  L: LookupSpi,
{
  let VerifyLoopCtx {
    plane,
    cols,
    lookup,
    emitter,
    verify_cfg,
  } = ctx;
  let owner_id = next_verify_owner_id();
  let (idle_min, idle_max) = verify_idle_bounds(verify_cfg);
  let mut idle_backoff = ExpBackoff::from_duration(idle_min, idle_max).state();
  let mut err_backoff = ExpBackoff::from_duration(VERIFY_ERR_MIN, VERIFY_ERR_MAX).state();
  let mut last_node_patrol_ms = 0_u64;
  let mut halt_wait = pin!(wait_stop_or_drain(&stop, gate.as_ref()));
  let mut initial_tick = pin!(sleep(VERIFY_INITIAL_DELAY));
  if matches!(
    select(&mut halt_wait, &mut initial_tick).await,
    Either::Left(())
  ) {
    return Ok(());
  }
  loop {
    let now_ms = unix_now_ms();
    let mut kv_err = false;
    let mut claimed_any = false;
    'pass: {
      let due_patrol = last_node_patrol_ms == 0
        || now_ms.saturating_sub(last_node_patrol_ms) >= verify_cfg.node_check_ms;
      if due_patrol {
        let mut patrol = pin!(patrol_nodes(plane.rel(), cols, lookup, verify_cfg, now_ms));
        match select(&mut halt_wait, &mut patrol).await {
          Either::Left(()) => return Ok(()),
          Either::Right(Ok(_)) => last_node_patrol_ms = now_ms,
          Either::Right(Err(err)) => {
            log::debug!("dns verify node patrol failed: {err}");
          }
        }
      }
      let mut synced_cdc = false;
      let mut prepared_tenants = BTreeSet::new();
      let mut skipped_tenants = BTreeSet::new();
      for bucket_id in 0..VERIFY_QUEUE_BUCKET_CNT {
        for _ in 0..VERIFY_BUCKET_MAX_BATCHES {
          let claim_req = QueueClaimReq {
            bucket_id,
            owner_id,
            now_ms,
            limit: VERIFY_CLAIM_LIMIT,
          };
          let mut claim = pin!(claim_due_verify_queue(
            plane.rel(),
            cols,
            verify_cfg,
            claim_req
          ));
          let claimed = match select(&mut halt_wait, &mut claim).await {
            Either::Left(()) => return Ok(()),
            Either::Right(Ok(claimed)) => claimed,
            Either::Right(Err(err)) => {
              log::debug!("dns verify queue claim failed on bucket {bucket_id}: {err}");
              kv_err = true;
              break 'pass;
            }
          };
          if claimed.is_empty() {
            break;
          }
          let full_page = claimed.len() >= VERIFY_CLAIM_LIMIT;
          claimed_any = true;
          if !synced_cdc {
            let mut sync_cdc = pin!(emitter.0.sync_gate_cdc());
            match select(&mut halt_wait, &mut sync_cdc).await {
              Either::Left(()) => return Ok(()),
              Either::Right(Ok(_)) => synced_cdc = true,
              Either::Right(Err(err)) => {
                log::warn!("dns verify gate cdc sync failed: {err}");
                kv_err = true;
                break 'pass;
              }
            }
          }
          for (tenant_id, domain_id) in claimed {
            if skipped_tenants.contains(&tenant_id) {
              continue;
            }
            if !prepared_tenants.contains(&tenant_id) {
              let mut prepare = pin!(emitter.0.prepare_tenant(tenant_id));
              match select(&mut halt_wait, &mut prepare).await {
                Either::Left(()) => return Ok(()),
                Either::Right(Ok(())) => {
                  prepared_tenants.insert(tenant_id);
                }
                Either::Right(Err(TenantError::NotFound)) => {
                  log::debug!("dns verify skipped missing tenant {}", tenant_id.get());
                  skipped_tenants.insert(tenant_id);
                  continue;
                }
                Either::Right(Err(err)) => {
                  log::warn!(
                    "dns verify prepare tenant {} failed: {err}",
                    tenant_id.get()
                  );
                  kv_err = true;
                  skipped_tenants.insert(tenant_id);
                  continue;
                }
              }
            }
            let req = VerifyReq {
              tenant_id,
              domain_id,
              now_ms,
            };
            let mut verify = pin!(verify_domain(
              plane.rel(),
              cols,
              lookup,
              emitter,
              verify_cfg,
              req,
            ));
            match select(&mut halt_wait, &mut verify).await {
              Either::Left(()) => return Ok(()),
              Either::Right(Ok(_)) => {}
              Either::Right(Err(err)) => {
                log::debug!("dns verify domain {domain_id} failed: {err}");
              }
            }
          }
          if !full_page {
            break;
          }
        }
      }
    }
    let delay = if kv_err {
      idle_backoff.reset();
      err_backoff.next_equal_jitter()
    } else if claimed_any {
      err_backoff.reset();
      idle_backoff.reset();
      idle_backoff.next_equal_jitter()
    } else {
      err_backoff.reset();
      idle_backoff.next_equal_jitter()
    };
    let mut tick = pin!(sleep(delay));
    if matches!(select(&mut halt_wait, &mut tick).await, Either::Left(())) {
      return Ok(());
    }
  }
}

/// Spawns the background DNS verification loop when the mail schemas are mounted.
pub(super) fn spawn_dns_verify_task<B: KvStore + CdcSource + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dns_cfg: &DnsServerConfig,
  verify_cfg: VerifyConfig,
  gate: Option<DrainGate>,
) -> Result<Option<JoinHandle<Result<()>>>> {
  if gate.as_ref().is_some_and(DrainGate::is_draining) {
    return Ok(None);
  }
  let mut target_addr = resolve_dns_listen_addr(dns_cfg)?;
  if target_addr.ip().is_unspecified() {
    let host = match target_addr {
      SocketAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
      SocketAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST),
    };
    target_addr.set_ip(host);
  }
  let lookup = HioLookup::new(hio::current_net_core(), target_addr, VERIFY_LOOKUP_TIMEOUT);
  let plane = DnsPlane::new(backend.clone())
    .map_err(|err| Error::Invalid(format!("dns plane init failed: {err}")))?;
  #[cfg(feature = "mail_send")]
  anydb_mail_core::register_mail_schemas(plane.rel());
  let cols = match MailVerifyCols::from_catalog(plane.rel()) {
    Ok(cols) => cols,
    #[cfg(feature = "mail_send")]
    Err(err) => {
      return Err(Error::Invalid(format!(
        "dns verify mail schema init failed: {err}"
      )));
    }
    #[cfg(not(feature = "mail_send"))]
    Err(_) => return Ok(None),
  };
  let tenant_plane = TenantPlane::new(backend)
    .map_err(|err| Error::Invalid(format!("tenant plane init failed: {err}")))?;
  let emitter = TenantPlaneEmitter(Rc::new(tenant_plane));
  let task_stop = stop.clone();
  // Isolate the verify loop future on the heap inside `cold_pin` so neither
  // `spawn_dns_verify_task` nor `take_output_task` reserves its frame size.
  let handle = spawn_local(cold_pin(move || async move {
    let ctx = VerifyLoopCtx {
      plane: &plane,
      cols: &cols,
      lookup: &lookup,
      emitter: &emitter,
      verify_cfg: &verify_cfg,
    };
    run_dns_verify_loop(ctx, task_stop, gate).await
  }));
  Ok(Some(handle))
}
