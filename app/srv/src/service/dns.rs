//! Per-core authoritative DNS listener assembly (`UDP` + `TCP` with `SO_REUSEPORT`).

use core::pin::pin;
use std::net::SocketAddr;

use anydb_dns_core::DnsPlane;
use anydb_dns_server::{AuthorityService, DnsServerConfig, NoDynamic, serve_tcp, serve_udp};
use anydb_net::Shutdown;
use anydb_spi_kv::KvStore;
use hio::{Either, JoinHandle, select, spawn_local, tcp::TcpListener, udp::UdpSock};
use hio_sync::AbortSource;
use hio_trait::SockCfg;
use sd_reload::DrainGate;

use crate::error::{Error, Result};

/// Parses a configured DNS listen socket address (`IP:port` or `[IPv6]:port`).
fn parse_dns_listen_addr(raw: &str) -> Result<SocketAddr> {
  raw
    .parse::<SocketAddr>()
    .map_err(|err| Error::Invalid(format!("invalid dns listen address `{raw}`: {err}")))
}

/// Spawns per-core authoritative DNS UDP and TCP listeners with `SO_REUSEPORT`.
pub fn spawn_dns_listeners<B: KvStore + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dns_cfg: DnsServerConfig,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  spawn_dns_listeners_with_gate(backend, stop, dns_cfg, None)
}

/// Spawns per-core authoritative DNS UDP and TCP listeners gated by an optional [`DrainGate`].
pub fn spawn_dns_listeners_with_gate<B: KvStore + Clone + 'static>(
  backend: B,
  stop: &Shutdown,
  dns_cfg: DnsServerConfig,
  gate: Option<DrainGate>,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  if gate.as_ref().is_some_and(DrainGate::is_draining) {
    return Ok(Vec::new());
  }
  let addr = parse_dns_listen_addr(&dns_cfg.listen_addr)?;
  let core = hio::current_net_core();
  let udp_sock = UdpSock::bind_with_cfg(core.clone(), addr, &SockCfg::new().with_reuse_addr_port())
    .map_err(|err| Error::Invalid(format!("dns udp bind failed: {err}")))?;
  let tcp_listener = TcpListener::bind_reused(core, addr)
    .map_err(|err| Error::Invalid(format!("dns tcp bind failed: {err}")))?;

  let mut handle_li = Vec::with_capacity(2);
  let udp_cfg = dns_cfg.clone();
  let udp_backend = backend.clone();
  let udp_stop = stop.clone();
  handle_li.push(spawn_local(async move {
    let plane = DnsPlane::new(udp_backend)
      .map_err(|err| Error::Invalid(format!("dns plane init failed: {err}")))?;
    let authority = AuthorityService::new(plane, NoDynamic, udp_cfg.clone());
    let abort = AbortSource::new();
    let token = abort.token();
    let mut serve = pin!(serve_udp(udp_sock, &authority, &udp_cfg, &token));
    let mut stop_wait = pin!(udp_stop.wait());
    if matches!(select(&mut stop_wait, &mut serve).await, Either::Left(())) {
      abort.abort();
      if let Err(err) = serve.await {
        log::warn!("dns udp serve shutdown returned error: {err}");
        return Err(Error::Invalid(format!("dns udp shutdown failed: {err}")));
      }
      return Ok(());
    }
    serve
      .await
      .map_err(|err| Error::Invalid(format!("dns udp serve failed: {err}")))
  }));

  let tcp_stop = stop.clone();
  handle_li.push(spawn_local(async move {
    let plane = DnsPlane::new(backend)
      .map_err(|err| Error::Invalid(format!("dns plane init failed: {err}")))?;
    let authority = AuthorityService::new(plane, NoDynamic, dns_cfg.clone());
    let abort = AbortSource::new();
    let token = abort.token();
    let mut serve = pin!(serve_tcp(tcp_listener, &authority, &dns_cfg, &token));
    let mut stop_wait = pin!(tcp_stop.wait());
    if matches!(select(&mut stop_wait, &mut serve).await, Either::Left(())) {
      abort.abort();
      if let Err(err) = serve.await {
        log::warn!("dns tcp serve shutdown returned error: {err}");
        return Err(Error::Invalid(format!("dns tcp shutdown failed: {err}")));
      }
      return Ok(());
    }
    serve
      .await
      .map_err(|err| Error::Invalid(format!("dns tcp serve failed: {err}")))
  }));
  Ok(handle_li)
}
