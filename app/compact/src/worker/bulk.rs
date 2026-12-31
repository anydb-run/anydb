//! Multi-path `BULK`-plane probe, `UpdateEndpoints` reconciliation, and failover helpers.

use core::{cell::Cell, cmp::Reverse};
use std::{
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  rc::Rc,
};

use anydb_spi_obj::{ListPageReq, ObjErr, ObjStore};
use anydb_spi_type::{
  NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, PlaneMask as SpiPlaneMask,
};
use hio_ctrl::ExpBackoff;
use hio_exec::{sleep, timeout};
use hio_rpc::{MAX_PATHS, PathMeta, PathSlotView, PathState, Plane, PlaneMask, RpcErr};

use super::{
  ActiveSeedConn, FailoverInner, FailoverObjClient, ObjClientHandle, PROBE_PREFIX, SharedObj,
  WorkerErr,
  mtls::{
    CompactConn, CompactMp, CompactPeerClient, build_peer_client, is_conn_alive, new_bulk_mp,
    resolve_peer_net_class, to_rpc_net_class,
  },
};
use crate::config::CompactCfg;

const RECONNECT_BASE_US: u64 = 50_000;
const RECONNECT_CAP_US: u64 = 2_000_000;
const RECONNECT_MAX_SHIFT: u32 = 6;

/// Bounded exponential backoff applied only after reconnect attempts fail.
pub(super) struct ReconnectBackoff {
  cfg: ExpBackoff,
  fail_cnt: Cell<u32>,
}

impl ReconnectBackoff {
  pub(super) const fn new() -> Self {
    Self {
      cfg: ExpBackoff::new(RECONNECT_BASE_US, RECONNECT_CAP_US, RECONNECT_MAX_SHIFT),
      fail_cnt: Cell::new(0),
    }
  }

  pub(super) async fn wait(&self) {
    let attempt = self.fail_cnt.get();
    if attempt > 0 {
      sleep(self.cfg.equal_jitter_delay(attempt)).await;
    }
  }

  pub(super) fn record_ok(&self) {
    self.fail_cnt.set(0);
  }

  pub(super) fn record_fail(&self) {
    self.fail_cnt.set(self.fail_cnt.get().saturating_add(1));
  }
}

/// Returns `true` when an object RPC failure must rotate to another configured seed.
pub(super) fn is_failover_err(
  rpc: &Rc<CompactMp>,
  conns: &Rc<Vec<(SocketAddr, CompactConn)>>,
  err: &ObjErr,
) -> bool {
  let any_alive = conns.iter().any(|(_, conn)| is_conn_alive(conn));
  if !any_alive {
    return true;
  }
  let views = rpc.slot_views(Plane::Bulk);
  if views
    .iter()
    .all(|view| view.state == PathState::CircuitOpen)
  {
    return true;
  }
  if views.len() > 1
    && views.iter().any(|view| {
      view.state != PathState::CircuitOpen
        && conns
          .iter()
          .any(|(addr, conn)| *addr == view.meta.addr && is_conn_alive(conn))
    })
  {
    // Another healthy `BULK` slot can absorb transient single-path failures
    // inside the same generation without rotating the active seed connection.
    return false;
  }
  matches!(
    err,
    ObjErr::PeerDraining | ObjErr::RpcTransport(_) | ObjErr::RpcTransient(_)
  )
}

fn endpoint_to_bulk_meta(ep: &NodeEndpoint) -> PathMeta {
  PathMeta::new(ep.addr)
    .with_net_class(to_rpc_net_class(ep.net_class))
    .with_planes(PlaneMask::BULK)
    .with_nic_group(ep.nic_group)
    .with_weight(ep.weight)
}

impl FailoverInner {
  fn order_bulk_metas(&self, endpoints: &NodeEndpointSet) -> Vec<PathMeta> {
    let raw_bulk: Vec<NodeEndpoint> = endpoints.for_plane(SpiPlaneMask::BULK).copied().collect();
    let mut ordered: Vec<NodeEndpoint> = Vec::with_capacity(raw_bulk.len());
    for seed in self.seed_li.iter() {
      if let Some(ep) = raw_bulk.iter().find(|ep| ep.addr == *seed)
        && !ordered.iter().any(|added| added.addr == ep.addr)
      {
        ordered.push(*ep);
      }
    }
    let mut rest: Vec<NodeEndpoint> = raw_bulk
      .into_iter()
      .filter(|ep| !ordered.iter().any(|added| added.addr == ep.addr))
      .collect();
    rest.sort_unstable_by_key(|ep| {
      (
        ep.net_class == SpiNetClass::Public,
        Reverse(ep.weight),
        ep.addr,
      )
    });
    ordered.extend(rest);
    ordered
      .into_iter()
      .take(MAX_PATHS)
      .map(|ep| endpoint_to_bulk_meta(&ep))
      .collect()
  }

  async fn dial_bulk_meta(&self, meta: PathMeta) -> Result<CompactConn, String> {
    let bind_addr = local_bind_for_seed_li(&self.peer_listen_li, self.peer_listen, meta.addr);
    self
      .transport
      .dial(bind_addr, meta.addr, meta.net_class, self.probe_dur)
      .await
  }

  async fn dial_and_probe_metas(
    &self,
    metas: Vec<PathMeta>,
    empty_err: &str,
    attempted: &mut Vec<SocketAddr>,
  ) -> Result<ActiveSeedConn, String> {
    let mut paths: Vec<(PathMeta, CompactConn)> = Vec::new();
    let mut primary_seed: Option<(usize, SocketAddr)> = None;
    let mut last_err = String::from(empty_err);
    for meta in metas.into_iter().take(MAX_PATHS) {
      if attempted.contains(&meta.addr) {
        continue;
      }
      attempted.push(meta.addr);
      let conn = match self.dial_bulk_meta(meta).await {
        Ok(conn) => conn,
        Err(err) => {
          last_err = err;
          continue;
        }
      };
      if let Some(idx) = self.seed_li.iter().position(|seed| *seed == meta.addr)
        && primary_seed.is_none()
      {
        primary_seed = Some((idx, meta.addr));
      }
      paths.push((meta, conn));
    }
    if paths.is_empty() {
      return Err(last_err);
    }
    let (seed_idx, seed) = primary_seed.unwrap_or((0, paths[0].0.addr));
    let rpc = Rc::new(new_bulk_mp());
    let mut conns = Vec::with_capacity(paths.len());
    for (meta, conn) in paths {
      let addr = meta.addr;
      rpc
        .add_path(meta, conn.clone())
        .map_err(|err| format!("register bulk path {addr} failed: {err}"))?;
      conns.push((addr, conn));
    }
    let conns = Rc::new(conns);
    let client: Rc<CompactPeerClient> = Rc::new(
      build_peer_client(Rc::clone(&rpc), Vec::clone(&conns), self.rpc_timeout)
        .map_err(|err| format!("build bulk multipath client failed: {err}"))?,
    );
    match timeout(
      self.probe_dur,
      client.list_page(&ListPageReq::prefix(PROBE_PREFIX, 1)),
    )
    .await
    {
      Ok(Ok(_)) => {
        let gen_id = self.next_gen.get().wrapping_add(1).max(1);
        self.next_gen.set(gen_id);
        self.last_seed_idx.set(seed_idx);
        Ok(ActiveSeedConn {
          gen_id,
          seed_idx,
          seed,
          rpc,
          conns,
          client,
        })
      }
      Ok(Err(err)) => Err(format!("probe list_page on bulk endpoints failed: {err}")),
      Err(_) => Err(format!(
        "probe list_page on bulk endpoints timed out after {:?}",
        self.probe_dur
      )),
    }
  }

  /// Connects every reachable `obj_peer_li` entry as a `BULK` multi-path pool and probes readiness.
  pub(super) async fn probe_obj_peer_li(
    &self,
    attempted: &mut Vec<SocketAddr>,
  ) -> Result<ActiveSeedConn, String> {
    let mut metas: Vec<PathMeta> = Vec::with_capacity(self.obj_peer_li.len().min(MAX_PATHS));
    for &addr in self.obj_peer_li.iter() {
      if attempted.contains(&addr) || metas.iter().any(|seen| seen.addr == addr) {
        continue;
      }
      metas.push(
        PathMeta::new(addr)
          .with_net_class(to_rpc_net_class(resolve_peer_net_class(
            addr,
            self.advertise_endpoints.as_ref(),
            1,
          )))
          .with_planes(PlaneMask::BULK),
      );
      if metas.len() >= MAX_PATHS {
        break;
      }
    }
    self
      .dial_and_probe_metas(
        metas,
        "obj_peer_li exposes no reachable BULK paths",
        attempted,
      )
      .await
  }

  /// Connects every `BULK` endpoint in `endpoints` and verifies readiness with one RPC probe.
  ///
  /// Configured `seed_li` entries are ordered ahead of remaining `BULK` endpoints so the primary
  /// path slot and `connected_seed` align deterministically with `cfg.seed_li`.
  pub(super) async fn probe_bulk_endpoints(
    &self,
    endpoints: &NodeEndpointSet,
    attempted: &mut Vec<SocketAddr>,
  ) -> Result<ActiveSeedConn, String> {
    let metas = self.order_bulk_metas(endpoints);
    self
      .dial_and_probe_metas(metas, "endpoint set exposes no BULK plane paths", attempted)
      .await
  }

  /// Hot-updates `BULK` slots to match `endpoints`, preserving healthy overlapping paths.
  pub(super) async fn update_endpoints(
    &self,
    endpoints: &NodeEndpointSet,
  ) -> Result<(), WorkerErr> {
    let metas = self.order_bulk_metas(endpoints);
    if metas.is_empty() {
      return Err(WorkerErr::ObjUnreachable(Box::from(
        "endpoint set exposes no BULK plane paths",
      )));
    }
    let _guard = self.reconnect_lock.lock().await;
    let cur_opt = self
      .active
      .borrow()
      .as_ref()
      .filter(|c| c.is_alive())
      .cloned();
    let Some(cur) = cur_opt else {
      let target = self
        .probe_bulk_endpoints(endpoints, &mut Vec::new())
        .await
        .map_err(|err| WorkerErr::ObjUnreachable(err.into_boxed_str()))?;
      *self.active.borrow_mut() = Some(target);
      *self.endpoints.borrow_mut() = Some(endpoints.clone());
      self.reconnect_backoff.record_ok();
      return Ok(());
    };

    let views = cur.rpc.slot_views(Plane::Bulk);
    let mut reused_any = false;
    let mut active_metas = Vec::with_capacity(metas.len());
    let mut next_conns: Vec<(SocketAddr, CompactConn)> = Vec::with_capacity(metas.len());
    let mut fresh_addrs: Vec<SocketAddr> = Vec::new();
    let mut last_err = String::from("no reachable BULK endpoint in updated set");

    for meta in metas {
      let healthy_conn = views
        .iter()
        .find(|view| view.matches_healthy(&meta))
        .and_then(|_| {
          cur
            .conns
            .iter()
            .find(|(addr, conn)| *addr == meta.addr && is_conn_alive(conn))
            .map(|(_, conn)| conn.clone())
        });
      if let Some(conn) = healthy_conn {
        reused_any = true;
        active_metas.push(meta);
        next_conns.push((meta.addr, conn));
        continue;
      }
      match self.dial_bulk_meta(meta).await {
        Ok(conn) => {
          fresh_addrs.push(meta.addr);
          active_metas.push(meta);
          next_conns.push((meta.addr, conn));
        }
        Err(err) => {
          last_err = err;
        }
      }
    }

    if next_conns.is_empty() {
      return Err(WorkerErr::ObjUnreachable(last_err.into_boxed_str()));
    }

    let (rpc, conns, client) = if reused_any {
      for addr in fresh_addrs {
        let _ = cur.rpc.remove_path(addr);
      }
      cur
        .rpc
        .sync_paths(&active_metas, |meta| {
          next_conns
            .iter()
            .find(|(addr, _)| *addr == meta.addr)
            .map(|(_, conn)| conn.clone())
            .ok_or(RpcErr::Closed)
        })
        .map_err(|err| {
          WorkerErr::ObjUnreachable(format!("sync bulk paths failed: {err}").into_boxed_str())
        })?;

      let conns = Rc::new(next_conns);
      let client: Rc<CompactPeerClient> = Rc::new(
        build_peer_client(Rc::clone(&cur.rpc), Vec::clone(&conns), self.rpc_timeout).map_err(
          |err| {
            WorkerErr::ObjUnreachable(
              format!("rebuild bulk multipath client failed: {err}").into_boxed_str(),
            )
          },
        )?,
      );
      (Rc::clone(&cur.rpc), conns, client)
    } else {
      // Probe disjoint endpoints on an isolated pool so a failed list_page never mutates cur.rpc.
      let rpc = Rc::new(new_bulk_mp());
      for meta in &active_metas {
        let Some((_, conn)) = next_conns.iter().find(|(addr, _)| *addr == meta.addr) else {
          return Err(WorkerErr::ObjUnreachable(Box::from(
            "missing dialed connection for updated bulk path",
          )));
        };
        rpc.add_path(*meta, conn.clone()).map_err(|err| {
          WorkerErr::ObjUnreachable(
            format!("register bulk path {} failed: {err}", meta.addr).into_boxed_str(),
          )
        })?;
      }
      let conns = Rc::new(next_conns);
      let client: Rc<CompactPeerClient> = Rc::new(
        build_peer_client(Rc::clone(&rpc), Vec::clone(&conns), self.rpc_timeout).map_err(
          |err| {
            WorkerErr::ObjUnreachable(
              format!("build bulk multipath client failed: {err}").into_boxed_str(),
            )
          },
        )?,
      );
      match timeout(
        self.probe_dur,
        client.list_page(&ListPageReq::prefix(PROBE_PREFIX, 1)),
      )
      .await
      {
        Ok(Ok(_)) => {}
        Ok(Err(err)) => {
          return Err(WorkerErr::ObjUnreachable(
            format!("probe updated bulk endpoints failed: {err}").into_boxed_str(),
          ));
        }
        Err(_) => {
          return Err(WorkerErr::ObjUnreachable(
            format!(
              "probe updated bulk endpoints timed out after {:?}",
              self.probe_dur
            )
            .into_boxed_str(),
          ));
        }
      }
      (rpc, conns, client)
    };

    let primary_seed = active_metas
      .iter()
      .find_map(|meta| {
        self
          .seed_li
          .iter()
          .position(|seed| *seed == meta.addr)
          .map(|idx| (idx, meta.addr))
      })
      .unwrap_or((0, active_metas[0].addr));
    let gen_id = self.next_gen.get().wrapping_add(1).max(1);
    self.next_gen.set(gen_id);
    self.last_seed_idx.set(primary_seed.0);
    *self.active.borrow_mut() = Some(ActiveSeedConn {
      gen_id,
      seed_idx: primary_seed.0,
      seed: primary_seed.1,
      rpc,
      conns,
      client,
    });
    *self.endpoints.borrow_mut() = Some(endpoints.clone());
    self.reconnect_backoff.record_ok();
    Ok(())
  }

  /// Live views of the active multi-path `BULK` slots.
  pub(super) fn bulk_slot_views(&self) -> Vec<PathSlotView> {
    match self.active.borrow().as_ref() {
      Some(conn) => conn.rpc.slot_views(Plane::Bulk),
      None => Vec::new(),
    }
  }

  /// Number of active multi-path `BULK` slots.
  pub(super) fn bulk_path_count(&self) -> usize {
    match self.active.borrow().as_ref() {
      Some(conn) => conn.rpc.slot_views(Plane::Bulk).len(),
      None => 0,
    }
  }
}

/// Selects a local UDP bind address matching `seed`'s IP family and reachability.
pub fn local_bind_for_seed(peer_listen: SocketAddr, seed: SocketAddr) -> SocketAddr {
  local_bind_for_seed_li(&[], peer_listen, seed)
}

/// Returns `true` when `candidate` shares `seed`'s IP family and reachability.
fn addr_matches_seed(candidate: SocketAddr, seed: SocketAddr) -> bool {
  match (candidate.ip(), seed.ip()) {
    (IpAddr::V4(v4), IpAddr::V4(s4)) => !v4.is_loopback() || s4.is_loopback(),
    (IpAddr::V6(v6), IpAddr::V6(s6)) => !v6.is_loopback() || s6.is_loopback(),
    _ => false,
  }
}

/// Selects a local UDP bind address matching `seed` from a multi-channel listener list.
///
/// Scans `peer_listen_li` followed by `fallback`, preferring a concrete address over an
/// unspecified one, and falls back to the wildcard address of `seed`'s family on port 0.
pub fn local_bind_for_seed_li(
  peer_listen_li: &[SocketAddr],
  fallback: SocketAddr,
  seed: SocketAddr,
) -> SocketAddr {
  let mut wildcard = None;
  for candidate in peer_listen_li.iter().copied().chain([fallback]) {
    if !addr_matches_seed(candidate, seed) {
      continue;
    }
    if !candidate.ip().is_unspecified() {
      return SocketAddr::new(candidate.ip(), 0);
    }
    if wildcard.is_none() {
      wildcard = Some(candidate.ip());
    }
  }
  let ip = wildcard.unwrap_or(match seed.ip() {
    IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
    IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
  });
  SocketAddr::new(ip, 0)
}

/// Connects every `BULK` endpoint of `endpoints`, ignoring non-`BULK` paths, and probes readiness.
pub async fn connect_bulk_endpoints(
  cfg: &CompactCfg,
  endpoints: &NodeEndpointSet,
) -> Result<ObjClientHandle, WorkerErr> {
  let inner = Rc::new(FailoverInner::new(cfg)?);
  let target = inner
    .probe_bulk_endpoints(endpoints, &mut Vec::new())
    .await
    .map_err(|err| WorkerErr::ObjUnreachable(err.into_boxed_str()))?;
  *inner.active.borrow_mut() = Some(target);
  *inner.endpoints.borrow_mut() = Some(endpoints.clone());
  Ok(ObjClientHandle {
    client: SharedObj(Rc::new(FailoverObjClient { inner })),
  })
}
