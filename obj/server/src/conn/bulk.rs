//! Multi-path `BULK`-plane RPC client wrapper and slot-selection helpers.

use core::{cmp::Reverse, time::Duration};
use std::{net::SocketAddr, rc::Rc};

use anydb_spi_obj::{ObjErr, ObjResult};
use hio_exec::now_ns;
use hio_rpc::{
  CallOpts, CallPlan, ConnRpcClient, EcfBlestPathSelector, MAX_PATHS, MultiPathCfg,
  MultiPathRpcClient, PathMeta, PathSlotView, PathState, Plane, PlaneMask, RpcConn, RpcErr,
  RpcResult, SchedMode,
};

use crate::client_stream::map_err;

/// Keep tripped `BULK` paths isolated for at least `200ms` (`base / 2`) so consecutive
/// stream roundtrips do not re-enter a blackholed path inside the failover SLA window.
const BULK_CIRCUIT_BASE_BACKOFF: Duration = Duration::from_millis(400);
/// Hedge idempotent `BULK` reads after `100ms` so healthy `< 5ms` local/private reads
/// stay single-path while blackholed links fail over promptly onto alternate NICs.
const BULK_READ_HEDGE_DELAY: Duration = Duration::from_millis(100);

/// Returns the default `MultiPathCfg` tuned for `BULK` bandwidth aggregation and fast failover.
#[must_use]
pub(super) fn bulk_mp_cfg() -> MultiPathCfg {
  MultiPathCfg {
    fail_threshold: 1,
    circuit_base_backoff: BULK_CIRCUIT_BASE_BACKOFF,
    hedge_delay: BULK_READ_HEDGE_DELAY,
    bulk_sched: SchedMode::BandwidthWeighted,
    ..MultiPathCfg::default()
  }
}

/// Builds the canonical `BULK` path metadata for a single peer address.
#[must_use]
pub(super) fn bulk_meta(addr: SocketAddr) -> PathMeta {
  PathMeta::new(addr).with_planes(PlaneMask::BULK)
}

/// Registers every path slot into a fresh `BULK` multi-path client preserving input order.
pub(super) fn assemble_bulk<C: RpcConn + 'static>(
  paths: Vec<(PathMeta, C)>,
) -> ObjResult<BulkClient<C>> {
  let mp = Rc::new(MultiPathRpcClient::<C>::new(
    bulk_mp_cfg(),
    EcfBlestPathSelector::new(),
  ));
  let mut conns = Vec::with_capacity(paths.len().min(MAX_PATHS));
  for (meta, conn) in paths.into_iter().take(MAX_PATHS) {
    let meta = meta.with_planes(PlaneMask::BULK);
    mp.add_path(meta, conn.clone()).map_err(map_err)?;
    conns.push((meta.addr, conn));
  }
  BulkClient::from_multipath(mp, conns)
}

/// Multi-path `BULK`-plane RPC client together with the connection handles for its active generation.
pub struct BulkClient<C: RpcConn> {
  mp: Rc<MultiPathRpcClient<C>>,
  conns: Rc<Vec<(SocketAddr, C)>>,
}

impl<C: RpcConn> Clone for BulkClient<C> {
  fn clone(&self) -> Self {
    Self {
      mp: Rc::clone(&self.mp),
      conns: Rc::clone(&self.conns),
    }
  }
}

impl<C: RpcConn + 'static> BulkClient<C> {
  /// Wraps one established connection as a single-path `BULK` multi-path client.
  #[must_use]
  pub fn from_single(addr: SocketAddr, conn: C) -> Self {
    let mp = Rc::new(MultiPathRpcClient::<C>::new(
      bulk_mp_cfg(),
      Default::default(),
    ));
    let _ = mp.add_path(bulk_meta(addr), conn.clone());
    Self {
      mp,
      conns: Rc::new(vec![(addr, conn)]),
    }
  }

  /// Adopts a pre-assembled multi-path client and its live connection handles.
  pub fn from_multipath(
    mp: Rc<MultiPathRpcClient<C>>,
    conns: Vec<(SocketAddr, C)>,
  ) -> ObjResult<Self> {
    if mp.slot_views(Plane::Bulk).is_empty() {
      return Err(ObjErr::InvalidArg(
        "multi-path bulk client exposes no BULK path".into(),
      ));
    }
    Ok(Self {
      mp,
      conns: Rc::new(conns),
    })
  }

  /// Executes a `BULK`-plane unary RPC with an optional explicit deadline.
  pub async fn unary<Req: icode::Encode, Resp: for<'a> icode::Decode<'a>>(
    &self,
    service_id: u32,
    method_id: u32,
    req: &Req,
    deadline: Option<Duration>,
  ) -> RpcResult<Resp> {
    let mut opts = CallOpts::default();
    if let Some(dur) = deadline {
      opts = opts.with_timeout(dur);
    }
    self.unary_with_opts(service_id, method_id, req, opts).await
  }

  /// Executes an idempotent read-only `BULK`-plane unary RPC with cross-NIC hedging.
  pub async fn unary_read<Req: icode::Encode, Resp: for<'a> icode::Decode<'a>>(
    &self,
    service_id: u32,
    method_id: u32,
    req: &Req,
    deadline: Option<Duration>,
  ) -> RpcResult<Resp> {
    let mut opts = CallOpts::default();
    if let Some(dur) = deadline {
      opts = opts.with_timeout(dur);
    }
    let plan = CallPlan::new(Plane::Bulk)
      .with_mode(SchedMode::Hedged)
      .with_ordered_bulk(true);
    self
      .mp
      .unary_with_plan(plan, service_id, method_id, req, opts)
      .await
  }

  /// Executes a `BULK`-plane unary RPC honoring budget, cancellation, and metadata options.
  pub async fn unary_with_opts<Req: icode::Encode, Resp: for<'a> icode::Decode<'a>>(
    &self,
    service_id: u32,
    method_id: u32,
    req: &Req,
    opts: CallOpts,
  ) -> RpcResult<Resp> {
    self
      .mp
      .unary(Plane::Bulk, service_id, method_id, req, opts)
      .await
  }

  /// Marks `slot` as healthy after a successful stream completion.
  pub fn record_stream_success(&self, slot: usize) {
    self.mp.record_success_at(slot, now_ns());
  }

  /// Records a stream-level failure on `slot`, tripping its circuit breaker when fatal.
  pub fn record_stream_failure(&self, slot: usize, err: &RpcErr) {
    self.mp.record_failure_at(
      slot,
      now_ns(),
      matches!(err, RpcErr::Closed | RpcErr::Draining),
    );
  }

  /// Returns live read-only views of every `BULK` path slot.
  #[must_use]
  pub fn slot_views(&self) -> Vec<PathSlotView> {
    self.mp.slot_views(Plane::Bulk)
  }

  /// Returns `true` when at least one `BULK` slot is not circuit-open.
  #[must_use]
  pub fn has_healthy_bulk_slot(&self) -> bool {
    self
      .mp
      .slot_views(Plane::Bulk)
      .iter()
      .any(|view| view.state != PathState::CircuitOpen)
  }

  /// Counts non-circuit-open `BULK` slots whose indices are not set in `excluded_mask`.
  #[must_use]
  pub(crate) fn untried_bulk_slot_count(&self, excluded_mask: u16) -> usize {
    self
      .mp
      .slot_views(Plane::Bulk)
      .into_iter()
      .filter(|view| {
        view.index < 16
          && (excluded_mask & (1_u16 << view.index)) == 0
          && view.state != PathState::CircuitOpen
      })
      .count()
  }

  /// Returns `true` when an untried, non-circuit-open `BULK` slot remains.
  #[must_use]
  pub(crate) fn has_untried_bulk_slot(&self, excluded_mask: u16) -> bool {
    self.untried_bulk_slot_count(excluded_mask) > 0
  }

  /// Opens a `BULK` stream excluding slot indices set in `excluded_mask`.
  pub(crate) fn open_stream_excluding(
    &self,
    excluded_mask: u16,
  ) -> Result<(usize, C::Stream), (Option<usize>, RpcErr)> {
    let mut last_err: Option<(Option<usize>, RpcErr)> = None;
    if excluded_mask == 0 {
      // A failed first-choice open must not short-circuit the per-slot scan below: the scan
      // records the broken slot so the next retry excludes it and dials the remaining paths.
      match self.mp.open_stream(Plane::Bulk) {
        Ok((path_id, stream)) => {
          if let Some(view) = self
            .mp
            .slot_views(Plane::Bulk)
            .into_iter()
            .find(|v| v.id == path_id)
          {
            return Ok((view.index, stream));
          }
          last_err = Some((None, RpcErr::Closed));
        }
        Err(err) => last_err = Some((None, err)),
      }
    }
    let mut cands: Vec<PathSlotView> = self
      .mp
      .slot_views(Plane::Bulk)
      .into_iter()
      .filter(|view| {
        view.index < 16
          && (excluded_mask & (1_u16 << view.index)) == 0
          && view.state != PathState::CircuitOpen
      })
      .collect();
    cands.sort_unstable_by_key(|view| {
      (
        view.state == PathState::ActiveStale,
        view.inflight_rpcs,
        Reverse(view.meta.weight),
        view.index,
      )
    });
    for view in cands {
      let Some(conn) = self.conn_for(view.meta.addr) else {
        // A cached view for a closed or draining connection must trip its circuit.
        self.record_stream_failure(view.index, &RpcErr::Closed);
        last_err = Some((Some(view.index), RpcErr::Closed));
        continue;
      };
      match RpcConn::open_bidi(&conn) {
        Ok(stream) => return Ok((view.index, stream)),
        Err(err) => {
          self.record_stream_failure(view.index, &err);
          last_err = Some((Some(view.index), err));
        }
      }
    }
    match last_err {
      Some(err) => Err(err),
      None => Err((None, RpcErr::Closed)),
    }
  }

  /// Number of configured `BULK` multi-path slots.
  #[must_use]
  pub fn path_count(&self) -> usize {
    self.mp.slot_views(Plane::Bulk).len()
  }

  /// Returns `true` when at least one underlying connection is still open and not draining.
  #[must_use]
  pub fn is_any_healthy(&self) -> bool {
    self
      .conns
      .iter()
      .any(|(_, conn)| !conn.is_closed() && !conn.is_peer_draining())
  }

  /// Sends an out-of-band cancel frame on the connection backing path `slot`.
  pub async fn cancel_stream(
    &self,
    slot: usize,
    service_id: u32,
    method_id: u32,
    stream_id: u64,
  ) -> RpcResult<()> {
    let addr = self
      .mp
      .slot_views(Plane::Bulk)
      .into_iter()
      .find(|view| view.index == slot)
      .map(|view| view.meta.addr)
      .ok_or(RpcErr::Closed)?;
    let conn = self
      .conns
      .iter()
      .find(|(conn_addr, _)| *conn_addr == addr)
      .map(|(_, conn)| conn.clone())
      .ok_or(RpcErr::Closed)?;
    ConnRpcClient::new(conn)
      .cancel_stream(service_id, method_id, stream_id)
      .await
  }

  /// Returns the cached healthy connection dialed to `addr`, if any.
  pub(super) fn conn_for(&self, addr: SocketAddr) -> Option<C> {
    self
      .conns
      .iter()
      .find(|(conn_addr, conn)| *conn_addr == addr && !conn.is_closed() && !conn.is_peer_draining())
      .map(|(_, conn)| conn.clone())
  }

  /// Returns the cached healthy connection matching `meta` on a non-circuit-open `BULK` slot.
  pub(super) fn conn_for_healthy(&self, meta: &PathMeta) -> Option<C> {
    let meta = meta.with_planes(PlaneMask::BULK);
    self
      .mp
      .slot_views(Plane::Bulk)
      .iter()
      .any(|view| view.matches_healthy(&meta))
      .then(|| self.conn_for(meta.addr))
      .flatten()
  }

  /// Hot-updates `BULK` slots in place against `metas`, keeping healthy overlapping paths.
  ///
  /// Returns `Some((updated_client, has_missing))` when at least one healthy overlapping slot
  /// survives, or `None` when no healthy overlapping slot remains.
  pub(super) fn sync_paths(&self, metas: &[PathMeta]) -> Option<(Self, bool)> {
    let views = self.mp.slot_views(Plane::Bulk);
    let mut seen_addrs = Vec::with_capacity(metas.len().min(MAX_PATHS));
    let mut active_metas = Vec::with_capacity(metas.len().min(MAX_PATHS));
    let mut kept_conns = Vec::with_capacity(metas.len().min(MAX_PATHS));
    let mut has_missing = false;
    for meta in metas.iter().take(MAX_PATHS) {
      let meta = meta.with_planes(PlaneMask::BULK);
      if seen_addrs.contains(&meta.addr) {
        continue;
      }
      seen_addrs.push(meta.addr);
      if views.iter().any(|view| view.matches_healthy(&meta))
        && let Some(conn) = self.conn_for(meta.addr)
      {
        active_metas.push(meta);
        kept_conns.push((meta.addr, conn));
      } else {
        has_missing = true;
      }
    }
    if active_metas.is_empty() {
      return None;
    }
    self
      .mp
      .sync_paths(&active_metas, |_| Err(RpcErr::Closed))
      .ok()?;
    Some((
      Self {
        mp: Rc::clone(&self.mp),
        conns: Rc::new(kept_conns),
      },
      has_missing,
    ))
  }

  /// Reconciles `BULK` slots in place with `paths` and newly dialed `fresh_addrs`.
  pub(super) fn sync_with_paths(
    &self,
    paths: Vec<(PathMeta, C)>,
    fresh_addrs: &[SocketAddr],
  ) -> ObjResult<Self> {
    let mut active_metas = Vec::with_capacity(paths.len().min(MAX_PATHS));
    let mut next_conns = Vec::with_capacity(paths.len().min(MAX_PATHS));
    for (meta, conn) in paths.into_iter().take(MAX_PATHS) {
      let meta = meta.with_planes(PlaneMask::BULK);
      if active_metas
        .iter()
        .any(|seen: &PathMeta| seen.addr == meta.addr)
      {
        continue;
      }
      active_metas.push(meta);
      next_conns.push((meta.addr, conn));
    }
    if active_metas.is_empty() {
      return Err(ObjErr::InvalidArg("bulk path list cannot be empty".into()));
    }
    for &addr in fresh_addrs {
      let _ = self.mp.remove_path(addr);
    }
    self
      .mp
      .sync_paths(&active_metas, |meta| {
        next_conns
          .iter()
          .find(|(addr, _)| *addr == meta.addr)
          .map(|(_, conn)| conn.clone())
          .ok_or(RpcErr::Closed)
      })
      .map_err(map_err)?;
    Ok(Self {
      mp: Rc::clone(&self.mp),
      conns: Rc::new(next_conns),
    })
  }
}

/// Outcome of reconciling dialed `BULK` paths against an optional live client.
pub(super) enum ReconcileBulk<C: RpcConn> {
  Reused(BulkClient<C>),
  Fresh(BulkClient<C>),
}

/// Reconciles `paths` into `current` in place when a reused path remains alive.
pub(super) fn reconcile_bulk<C: RpcConn + 'static>(
  current: Option<BulkClient<C>>,
  paths: Vec<(PathMeta, C)>,
  fresh_addrs: &[SocketAddr],
) -> ObjResult<ReconcileBulk<C>> {
  let reused_alive = paths
    .iter()
    .any(|(meta, _)| !fresh_addrs.contains(&meta.addr));
  if let Some(cur) = current
    && reused_alive
  {
    Ok(ReconcileBulk::Reused(
      cur.sync_with_paths(paths, fresh_addrs)?,
    ))
  } else {
    Ok(ReconcileBulk::Fresh(assemble_bulk(paths)?))
  }
}
