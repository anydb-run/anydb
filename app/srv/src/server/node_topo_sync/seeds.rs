//! Seed connection pool, bounded seed retry helper, and topology mutation clients.

#[cfg(feature = "role-kv")]
use core::future::Future;
use core::{result::Result as CoreResult, time::Duration};
use std::{net::SocketAddr, rc::Rc, time::Instant};

use anydb_cluster_topo::TopoSnapshot;
#[cfg(feature = "role-kv")]
use anydb_cluster_topo::encode_endpoint_set;
#[cfg(feature = "role-kv")]
use anydb_net::Shutdown;
#[cfg(feature = "role-kv")]
use hio::{Either, select, time::sleep};
use hio::{PlatDriver, current_net_core, time::timeout};
#[cfg(feature = "role-kv")]
use hio_exec::{Deadline, timeout_at};
use hio_quic_plain::PlainEndpoint;
use hio_rpc::{CallOpts, RpcClient};
use ihash::{HashMap, HashMapExt};

use super::wire_to_sync_payload;
#[cfg(feature = "role-kv")]
use crate::server::node::now_ms;
#[cfg(feature = "role-kv")]
use crate::server::node_topo::{
  M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_SHARD_OP, MemberUpdate, TopoAnnounceReq,
  WireAllocIncReq, WireAllocIncResp, WireAnnounceReq, WireShardOpReq,
};
use crate::{
  error::{Error, Result},
  server::{
    node::{ephemeral_bind_for, plain_cfg},
    node_topo::{M_TOPO_SNAPSHOT, SVC_TOPO, TopoSyncPayload, WireSnapReq, WireSyncResp},
  },
};

pub(super) const CONNECT_TIMEOUT: Duration = Duration::from_millis(1_500);

pub struct SeedConnCache {
  pub(super) v4_ep: Option<Rc<PlainEndpoint<PlatDriver>>>,
  pub(super) v6_ep: Option<Rc<PlainEndpoint<PlatDriver>>>,
  pub(super) conn_map: HashMap<SocketAddr, Rc<RpcClient<PlatDriver>>>,
  pub(super) fail_until: HashMap<SocketAddr, Instant>,
  active_idx: usize,
}

impl SeedConnCache {
  pub fn new() -> Self {
    Self {
      v4_ep: None,
      v6_ep: None,
      conn_map: HashMap::new(),
      fail_until: HashMap::new(),
      active_idx: 0,
    }
  }

  pub(super) async fn get_or_connect(
    &mut self,
    core_idx: usize,
    addr: SocketAddr,
  ) -> CoreResult<Rc<RpcClient<PlatDriver>>, String> {
    self
      .get_or_connect_with_timeout(core_idx, addr, CONNECT_TIMEOUT)
      .await
  }

  async fn get_or_connect_with_timeout(
    &mut self,
    core_idx: usize,
    addr: SocketAddr,
    conn_timeout: Duration,
  ) -> CoreResult<Rc<RpcClient<PlatDriver>>, String> {
    if let Some(existing) = self.conn_map.get(&addr) {
      if !existing.is_peer_draining() && !existing.is_closed() {
        return Ok(Rc::clone(existing));
      }
      self.conn_map.remove(&addr);
    }
    let ep =
      cached_ep_for(core_idx, addr, &mut self.v4_ep, &mut self.v6_ep).map_err(|e| e.to_string())?;
    let conn = timeout(conn_timeout, ep.connect(addr))
      .await
      .map_err(|_| format!("connect `{addr}` timed out"))?
      .map_err(|e| format!("connect `{addr}` failed: {e}"))?;
    let rpc = Rc::new(RpcClient::new(conn));
    self.conn_map.insert(addr, Rc::clone(&rpc));
    Ok(rpc)
  }

  pub(super) fn invalidate(&mut self, addr: SocketAddr) {
    self.conn_map.remove(&addr);
    self
      .fail_until
      .insert(addr, Instant::now() + Duration::from_millis(1_500));
  }

  pub fn clear(&mut self) {
    self.conn_map.clear();
    self.fail_until.clear();
    self.v4_ep = None;
    self.v6_ep = None;
    self.active_idx = 0;
  }
}

pub fn bind_client_ep_for(
  core_idx: usize,
  target: SocketAddr,
) -> Result<Rc<PlainEndpoint<PlatDriver>>> {
  PlainEndpoint::bind(
    current_net_core(),
    ephemeral_bind_for(target),
    plain_cfg(core_idx),
  )
  .map(Rc::new)
  .map_err(|err| Error::Server(format!("kv client bind failed: {err}")))
}

pub(super) fn cached_ep_for(
  core_idx: usize,
  addr: SocketAddr,
  v4_ep: &mut Option<Rc<PlainEndpoint<PlatDriver>>>,
  v6_ep: &mut Option<Rc<PlainEndpoint<PlatDriver>>>,
) -> Result<Rc<PlainEndpoint<PlatDriver>>> {
  let slot = if addr.is_ipv6() { v6_ep } else { v4_ep };
  if let Some(ep) = slot {
    return Ok(Rc::clone(ep));
  }
  let ep = bind_client_ep_for(core_idx, addr)?;
  *slot = Some(Rc::clone(&ep));
  Ok(ep)
}

/// Fetches `(shard_count, TopoSnapshot)` from any responsive peer in `seed_addr_li`.
pub async fn fetch_snapshot_from_seeds(
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
) -> Result<(u32, TopoSnapshot)> {
  if seed_addr_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "kv_peer_li discovery seeds cannot be empty",
    )));
  }
  let mut cache = SeedConnCache::new();
  let mut last_err = String::from("no kv peer seeds tried");
  for &addr in seed_addr_li {
    let Ok(rpc) = cache
      .get_or_connect(core_idx, addr)
      .await
      .map_err(|e| last_err = e)
    else {
      continue;
    };
    let dur = Duration::from_secs(3);
    match timeout(
      dur,
      rpc.unary_with_opts::<WireSnapReq, WireSyncResp>(
        SVC_TOPO,
        M_TOPO_SNAPSHOT,
        &(0, 0),
        CallOpts::default().with_timeout(dur),
      ),
    )
    .await
    {
      Ok(Ok(wire)) => match wire_to_sync_payload(wire) {
        Ok(TopoSyncPayload::Snapshot {
          shard_count, snap, ..
        }) if shard_count > 0 => return Ok((shard_count, snap)),
        Ok(_) => last_err = format!("peer `{addr}` has no authoritative shard topology yet"),
        Err(err) => last_err = err,
      },
      Ok(Err(err)) => {
        cache.invalidate(addr);
        last_err = format!("topo snapshot RPC to `{addr}` failed: {err}");
      }
      Err(_) => {
        cache.invalidate(addr);
        last_err = format!("topo snapshot RPC to `{addr}` timed out");
      }
    }
  }
  Err(Error::Server(format!(
    "kv topology discovery failed across seeds: {last_err}"
  )))
}

#[cfg(feature = "role-kv")]
struct SeedRetry {
  dl_at: Instant,
  dl: Deadline,
  backoff: Duration,
  last_err: Option<Error>,
}

#[cfg(feature = "role-kv")]
impl SeedRetry {
  fn new(budget: Duration) -> Self {
    let dl_at = Instant::now() + budget;
    Self {
      dl_at,
      dl: Deadline::Instant(dl_at),
      backoff: Duration::from_millis(200),
      last_err: None,
    }
  }

  async fn step<T>(
    &mut self,
    label: &str,
    stop: &Shutdown,
    fut: impl Future<Output = Result<T>>,
  ) -> Result<Option<T>> {
    if stop.hit() {
      return Err(
        self
          .last_err
          .take()
          .unwrap_or_else(|| Error::Server(format!("{label} interrupted by shutdown"))),
      );
    }
    match select(stop.wait(), timeout_at(self.dl, fut)).await {
      Either::Left(()) => Err(
        self
          .last_err
          .take()
          .unwrap_or_else(|| Error::Server(format!("{label} interrupted by shutdown"))),
      ),
      Either::Right(Err(_)) => Err(
        self
          .last_err
          .take()
          .unwrap_or_else(|| Error::Server(format!("{label} timed out after 20s"))),
      ),
      Either::Right(Ok(Ok(val))) => Ok(Some(val)),
      Either::Right(Ok(Err(err))) if matches!(err, Error::Invalid(_)) => Err(err),
      Either::Right(Ok(Err(err))) => {
        self.last_err = Some(err);
        let rem = self.dl_at.saturating_duration_since(Instant::now());
        if rem.is_zero() {
          return Err(
            self
              .last_err
              .take()
              .unwrap_or_else(|| Error::Server(format!("{label} timed out"))),
          );
        }
        if matches!(
          select(stop.wait(), sleep(self.backoff.min(rem))).await,
          Either::Left(())
        ) {
          return Err(
            self
              .last_err
              .take()
              .unwrap_or_else(|| Error::Server(format!("{label} interrupted by shutdown"))),
          );
        }
        self.backoff = self.backoff.saturating_mul(2).min(Duration::from_secs(1));
        Ok(None)
      }
    }
  }
}

#[cfg(feature = "role-kv")]
pub async fn allocate_incarnation_from_seeds(
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  update: &MemberUpdate,
  stop: &Shutdown,
) -> Result<(u64, u32, TopoSnapshot)> {
  if seed_addr_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "seed_addr_li cannot be empty for incarnation allocation",
    )));
  }
  let req: WireAllocIncReq = (
    update.id.0,
    update.locality.to_raw_parts(),
    encode_endpoint_set(&update.endpoint_li),
    update.roles.raw(),
    update.ready_roles.raw(),
    update.active,
    now_ms(),
  );
  let (mut cache, mut retry) = (
    SeedConnCache::new(),
    SeedRetry::new(Duration::from_secs(20)),
  );
  loop {
    cache.fail_until.clear();
    let fut = async {
      let mut last_err = String::from("no topology seeds reached");
      for &seed in seed_addr_li {
        let Ok(rpc) = cache
          .get_or_connect(core_idx, seed)
          .await
          .map_err(|e| last_err = e)
        else {
          continue;
        };
        let dur = Duration::from_secs(3);
        match timeout(
          dur,
          rpc.unary_with_opts::<WireAllocIncReq, WireAllocIncResp>(
            SVC_TOPO,
            M_TOPO_ALLOC_INC,
            &req,
            CallOpts::default().with_timeout(dur),
          ),
        )
        .await
        {
          Ok(Ok((true, inc, _ver, sc, snap_bytes, _))) => {
            let snap = TopoSnapshot::decode(&snap_bytes)
              .map_err(|e| Error::Server(format!("invalid topo snapshot after alloc_inc: {e}")))?;
            return Ok((inc, sc, snap));
          }
          Ok(Ok((false, _, _, _, _, err))) => last_err = err,
          Ok(Err(err)) => {
            cache.invalidate(seed);
            last_err = err.to_string();
          }
          Err(_) => {
            cache.invalidate(seed);
            last_err = format!("alloc_inc RPC to `{seed}` timed out");
          }
        }
      }
      Err(Error::Server(format!(
        "allocate incarnation failed across seeds: {last_err}"
      )))
    };
    if let Some(res) = retry.step("incarnation allocation", stop, fut).await? {
      return Ok(res);
    }
  }
}

#[cfg(feature = "role-kv")]
async fn send_topo_mutation_to_seeds<Req: icode::Encode>(
  cache: &mut SeedConnCache,
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  req: &Req,
  meta: (u32, &str, Duration, Duration),
) -> Result<(u32, TopoSnapshot)> {
  let (method_id, label, conn_timeout, rpc_timeout) = meta;
  if seed_addr_li.is_empty() {
    return Err(Error::Invalid(format!(
      "seed_addr_li cannot be empty for {label}"
    )));
  }
  let (len, now, mut last_err, mut tried_any) = (
    seed_addr_li.len(),
    Instant::now(),
    String::from("no kv peer seeds reached"),
    false,
  );
  let start = cache.active_idx % len;
  for off in 0..len {
    let idx = (start + off) % len;
    let addr = seed_addr_li[idx];
    if cache.fail_until.get(&addr).is_some_and(|&dl| now < dl) && (off + 1 < len || tried_any) {
      continue;
    }
    tried_any = true;
    let Ok(rpc) = cache
      .get_or_connect_with_timeout(core_idx, addr, conn_timeout)
      .await
      .map_err(|e| last_err = e)
    else {
      cache.invalidate(addr);
      cache.active_idx = (idx + 1) % len;
      continue;
    };
    match timeout(
      rpc_timeout,
      rpc.unary_with_opts::<Req, WireSyncResp>(
        SVC_TOPO,
        method_id,
        req,
        CallOpts::default().with_timeout(rpc_timeout),
      ),
    )
    .await
    {
      Ok(Ok(wire)) => match wire_to_sync_payload(wire) {
        Ok(TopoSyncPayload::Snapshot {
          shard_count, snap, ..
        }) => {
          cache.fail_until.remove(&addr);
          cache.active_idx = idx;
          return Ok((shard_count, snap));
        }
        Ok(_) => {
          cache.fail_until.remove(&addr);
          cache.active_idx = (idx + 1) % len;
          last_err = format!("unexpected non-snapshot response for {label}");
        }
        Err(err) => {
          cache.fail_until.remove(&addr);
          cache.active_idx = (idx + 1) % len;
          last_err = err;
        }
      },
      Ok(Err(err)) => {
        cache.invalidate(addr);
        cache.active_idx = (idx + 1) % len;
        last_err = err.to_string();
      }
      Err(_) => {
        cache.invalidate(addr);
        cache.active_idx = (idx + 1) % len;
        last_err = format!("topo {label} RPC to `{addr}` timed out");
      }
    }
  }
  Err(Error::Server(format!("topo {label} failed: {last_err}")))
}

#[cfg(feature = "role-kv")]
fn encode_announce_wire(req: &TopoAnnounceReq) -> WireAnnounceReq {
  let raw_grant_li: Vec<(u64, u64, u64)> = req
    .shard_li
    .iter()
    .map(|g| (g.shard_id, g.owner, g.epoch))
    .collect();
  (
    req.node_id,
    req.incarnation,
    req.locality.to_raw_parts(),
    encode_endpoint_set(&req.endpoint_li),
    req.role_bits,
    req.ready_role_bits,
    req.active,
    raw_grant_li,
  )
}

#[cfg(feature = "role-kv")]
pub async fn announce_to_seeds(
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  req: &TopoAnnounceReq,
  stop: &Shutdown,
) -> Result<(u32, TopoSnapshot)> {
  let wire_req = encode_announce_wire(req);
  let (mut cache, mut retry) = (
    SeedConnCache::new(),
    SeedRetry::new(Duration::from_secs(20)),
  );
  loop {
    cache.fail_until.clear();
    let fut = send_topo_mutation_to_seeds(
      &mut cache,
      seed_addr_li,
      core_idx,
      &wire_req,
      (
        M_TOPO_ANNOUNCE,
        "announce",
        CONNECT_TIMEOUT,
        Duration::from_secs(5),
      ),
    );
    if let Some(res) = retry.step("announce", stop, fut).await? {
      return Ok(res);
    }
  }
}

/// Sends one bounded non-active drain announcement to seeds on graceful shutdown.
#[cfg(feature = "role-kv")]
pub(in crate::server) async fn announce_drain_to_seeds(
  cache: &mut SeedConnCache,
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  req: &TopoAnnounceReq,
) -> Result<(u32, TopoSnapshot)> {
  let wire_req = encode_announce_wire(req);
  send_topo_mutation_to_seeds(
    cache,
    seed_addr_li,
    core_idx,
    &wire_req,
    (
      M_TOPO_ANNOUNCE,
      "drain_announce",
      Duration::from_millis(250),
      Duration::from_millis(400),
    ),
  )
  .await
}

/// Submits an authoritative shard grant or clear through Witness consensus using a persistent [`SeedConnCache`] (`IF143`).
#[cfg(feature = "role-kv")]
pub(in super::super) async fn sync_shard_grant_to_seeds_cached(
  cache: &mut SeedConnCache,
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  grant: (u64, u64, u64),
  remove: bool,
) -> Result<(u32, TopoSnapshot)> {
  let req: WireShardOpReq = (grant.0, grant.1, grant.2, remove);
  let (ct, rt) = if seed_addr_li.len() > 1 {
    (CONNECT_TIMEOUT, Duration::from_secs(3))
  } else {
    (CONNECT_TIMEOUT, Duration::from_secs(5))
  };
  send_topo_mutation_to_seeds(
    cache,
    seed_addr_li,
    core_idx,
    &req,
    (M_TOPO_SHARD_OP, "shard op", ct, rt),
  )
  .await
}
