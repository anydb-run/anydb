//! Multi-path per-core `!Send` RPC client with plane isolation, ECF/BLEST scheduling,
//! cross-NIC hedging, and sub-200ms circuit-breaker failover.

mod selector;
mod state;

use std::{cell::RefCell, future::Future, mem, net::SocketAddr, pin::pin, time::Duration};

use hio_ctrl::ExecClock;
use hio_exec::{Either, select, sleep};
use hio_sync::AbortToken;
use hio_trait::Clock;
pub use selector::{
  CallPlan, EcfBlestPathSelector, NetClass, PathId, PathMeta, PathSelector, PathSlotView,
  PathState, Plane, PlaneMask, SchedMode,
};
use state::{ClientInner, InflightGuard, PathSlot, TriedPaths, duration_to_ns};

use crate::{
  client::{CallOpts, ConnRpcClient},
  codec::{decode_msg, encode_msg},
  conn::RpcConn,
  ctx::CallBudget,
  error::{RpcErr, RpcResult},
};

/// Maximum concurrent paths managed per peer inside [`MultiPathRpcClient`].
pub const MAX_PATHS: usize = 8;

const DEFAULT_FRESH_TTL: Duration = Duration::from_millis(500);
const DEFAULT_STALE_TTL: Duration = Duration::from_secs(5);
const DEFAULT_CIRCUIT_BASE_MS: u64 = 50;
const DEFAULT_CIRCUIT_MAX_MS: u64 = 2_000;
const DEFAULT_HEDGE_DELAY: Duration = Duration::from_millis(15);
const NON_LAST_DATA_PATH_CAP: Duration = Duration::from_millis(1_500);
const NON_LAST_BULK_PATH_CAP: Duration = Duration::from_secs(3);

/// Configuration knobs for [`MultiPathRpcClient`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MultiPathCfg {
  /// Duration before an idle sampled path transitions from `ActiveFresh` to `ActiveStale`.
  pub fresh_ttl: Duration,
  /// Duration before an idle sampled path transitions from `ActiveStale` to `Standby`.
  pub stale_ttl: Duration,
  /// Initial circuit-open holdoff duration after path failure.
  pub circuit_base_backoff: Duration,
  /// Maximum exponential circuit-open holdoff duration.
  pub circuit_max_backoff: Duration,
  /// Consecutive non-fatal failures required to trip the path circuit breaker.
  pub fail_threshold: u32,
  /// Delay before launching a hedged request on a distinct NIC/address family.
  pub hedge_delay: Duration,
  /// Default scheduling mode for [`Plane::Control`].
  pub control_sched: SchedMode,
  /// Default scheduling mode for [`Plane::Data`].
  pub data_sched: SchedMode,
  /// Default scheduling mode for [`Plane::Bulk`].
  pub bulk_sched: SchedMode,
}

impl Default for MultiPathCfg {
  fn default() -> Self {
    Self {
      fresh_ttl: DEFAULT_FRESH_TTL,
      stale_ttl: DEFAULT_STALE_TTL,
      circuit_base_backoff: Duration::from_millis(DEFAULT_CIRCUIT_BASE_MS),
      circuit_max_backoff: Duration::from_millis(DEFAULT_CIRCUIT_MAX_MS),
      fail_threshold: 2,
      hedge_delay: DEFAULT_HEDGE_DELAY,
      control_sched: SchedMode::LowestRtt,
      data_sched: SchedMode::LowestRtt,
      bulk_sched: SchedMode::BandwidthWeighted,
    }
  }
}

impl MultiPathCfg {
  /// Returns the default scheduling mode configured for `plane`.
  #[must_use]
  #[inline]
  pub const fn sched_for(&self, plane: Plane) -> SchedMode {
    match plane {
      Plane::Control => self.control_sched,
      Plane::Data => self.data_sched,
      Plane::Bulk => self.bulk_sched,
    }
  }
}

struct HedgedCall<'a> {
  plane: Plane,
  service_id: u32,
  method_id: u32,
  payload: &'a mut Option<Vec<u8>>,
  opts: &'a CallOpts,
}

enum HedgeOutcome {
  Won(Vec<u8>),
  Skipped,
  Exhausted(RpcErr),
}

/// Per-core `!Send` multi-path RPC client with 8-slot pool, plane isolation, and failover.
pub struct MultiPathRpcClient<C: RpcConn, S = EcfBlestPathSelector> {
  inner: RefCell<ClientInner<C, S>>,
}

impl<C: RpcConn> MultiPathRpcClient<C, EcfBlestPathSelector> {
  /// Creates an empty multi-path client using default config and [`EcfBlestPathSelector`].
  #[must_use]
  pub fn with_default() -> Self {
    Self::new(MultiPathCfg::default(), EcfBlestPathSelector::new())
  }
}

impl<C: RpcConn, S: PathSelector> MultiPathRpcClient<C, S> {
  /// Creates a multi-path client with explicit config and path selector.
  #[must_use]
  pub fn new(cfg: MultiPathCfg, selector: S) -> Self {
    Self {
      inner: RefCell::new(ClientInner::new(cfg, selector)),
    }
  }

  /// Registers a path slot up to [`MAX_PATHS`], returning its slot index.
  ///
  /// Replacing an existing address dials a new generation and allocates a fresh
  /// [`PathId`], so in-flight results from the replaced connection are ignored.
  pub fn add_path(&self, meta: PathMeta, conn: C) -> RpcResult<usize> {
    let mut inner = self.inner.borrow_mut();
    if let Some(idx) = inner.slots.iter().position(|s| s.meta.addr == meta.addr) {
      let cfg = inner.cfg;
      let id = inner.alloc_id();
      inner.slots[idx] = PathSlot::new(id, meta, conn, &cfg);
      return Ok(idx);
    }
    if inner.slots.len() >= MAX_PATHS {
      return Err(RpcErr::Overloaded);
    }
    let idx = inner.slots.len();
    let cfg = inner.cfg;
    let id = inner.alloc_id();
    let slot = PathSlot::new(id, meta, conn, &cfg);
    inner.slots.push(slot);
    Ok(idx)
  }

  /// Removes the path matching `addr`, returning `true` if one was removed.
  pub fn remove_path(&self, addr: SocketAddr) -> bool {
    let mut inner = self.inner.borrow_mut();
    if let Some(pos) = inner.slots.iter().position(|s| s.meta.addr == addr) {
      inner.slots.remove(pos);
      true
    } else {
      false
    }
  }

  /// Hot-updates slots to match `metas`, preserving healthy connections whose metadata matches.
  ///
  /// Reused connections keep their [`PathId`]; freshly dialed connections advance
  /// the generation, so late results from removed connections settle nothing.
  pub fn sync_paths(
    &self,
    metas: &[PathMeta],
    mut dial: impl FnMut(&PathMeta) -> RpcResult<C>,
  ) -> RpcResult<()> {
    let mut inner = self.inner.borrow_mut();
    let cfg = inner.cfg;
    let mut next_slots = Vec::with_capacity(metas.len().min(MAX_PATHS));
    let mut existing = mem::take(&mut inner.slots);
    for meta in metas.iter().take(MAX_PATHS) {
      if let Some(pos) = existing.iter().position(|s| {
        s.meta.addr == meta.addr
          && s.meta.net_class == meta.net_class
          && s.meta.nic_group == meta.nic_group
          && !s.conn.is_closed()
          && !s.conn.is_peer_draining()
      }) {
        let mut slot = existing.swap_remove(pos);
        slot.meta = *meta;
        next_slots.push(slot);
      } else {
        let conn = dial(meta)?;
        let id = inner.alloc_id();
        next_slots.push(PathSlot::new(id, *meta, conn, &cfg));
      }
    }
    inner.slots = next_slots;
    Ok(())
  }

  /// Returns the number of configured path slots.
  #[must_use]
  pub fn path_count(&self) -> usize {
    self.inner.borrow().slots.len()
  }

  /// Returns `true` if at least one open path slot serves `plane`.
  #[must_use]
  pub fn has_open_path(&self, plane: Plane) -> bool {
    self
      .inner
      .borrow()
      .slots
      .iter()
      .any(|s| s.meta.planes.contains(plane) && !s.conn.is_closed() && !s.conn.is_peer_draining())
  }

  /// Returns live read-only views of candidate slots matching `plane` at the current time.
  #[must_use]
  pub fn slot_views(&self, plane: Plane) -> Vec<PathSlotView> {
    self.slot_views_at(plane, ExecClock.now_ns())
  }

  /// Returns live read-only views of candidate slots matching `plane` at monotonic `now_ns`.
  #[must_use]
  pub fn slot_views_at(&self, plane: Plane, now_ns: u64) -> Vec<PathSlotView> {
    let mut inner = self.inner.borrow_mut();
    let mut buf = [PathSlotView::ZERO; MAX_PATHS];
    let cnt = inner.collect_views::<false>(plane, now_ns, &TriedPaths::EMPTY, &mut buf);
    buf[..cnt].to_vec()
  }

  /// Selects a primary path slot index at `now`, returning `None` if all matching paths are open.
  ///
  /// The returned position is only valid for the current slot layout; callers that
  /// await before settling must use [`Self::record_success_by_id_at`] or
  /// [`Self::record_failure_by_id_at`] with the [`PathId`] carried by [`PathSlotView`].
  pub fn select_slot_at(
    &self,
    plane: Plane,
    mode: SchedMode,
    payload_bytes: usize,
    ordered_bulk: bool,
    now_ns: u64,
  ) -> Option<usize> {
    let mut inner = self.inner.borrow_mut();
    let mut cands = [PathSlotView::ZERO; MAX_PATHS];
    let cnt = inner.collect_views::<true>(plane, now_ns, &TriedPaths::EMPTY, &mut cands);
    let chosen = inner
      .selector
      .select(&cands[..cnt], mode, payload_bytes, ordered_bulk)?;
    if let Some(slot) = inner.slots.get_mut(chosen)
      && slot.state == PathState::Standby
    {
      slot.cold_probes = slot.cold_probes.saturating_add(1);
    }
    Some(chosen)
  }

  /// Records a successful RPC completion on `slot` at monotonic `now_ns`.
  ///
  /// The position resolves to the slot's [`PathId`] immediately and is not safe
  /// to hold across an await point.
  pub fn record_success_at(&self, slot: usize, now_ns: u64) {
    let mut inner = self.inner.borrow_mut();
    let id = inner.slots.get(slot).map(|s| s.id);
    if let Some(id) = id {
      inner.record_success_by_id(id, now_ns);
    }
  }

  /// Records a successful RPC completion on the slot owning `id` at monotonic `now_ns`.
  ///
  /// Late results for a removed or re-dialed connection are ignored.
  pub fn record_success_by_id_at(&self, id: PathId, now_ns: u64) {
    self.inner.borrow_mut().record_success_by_id(id, now_ns);
  }

  /// Records a path failure on `slot` at monotonic `now_ns`; `fatal` immediately opens the circuit.
  ///
  /// The position resolves to the slot's [`PathId`] immediately and is not safe
  /// to hold across an await point.
  pub fn record_failure_at(&self, slot: usize, now_ns: u64, fatal: bool) {
    let mut inner = self.inner.borrow_mut();
    let id = inner.slots.get(slot).map(|s| s.id);
    if let Some(id) = id {
      inner.record_failure_by_id(id, now_ns, fatal);
    }
  }

  /// Records a path failure on the slot owning `id` at monotonic `now_ns`; `fatal` immediately opens the circuit.
  ///
  /// Late failures for a removed or re-dialed connection are ignored, so they cannot
  /// trip the breaker of a new connection sharing the same address.
  pub fn record_failure_by_id_at(&self, id: PathId, now_ns: u64, fatal: bool) {
    self
      .inner
      .borrow_mut()
      .record_failure_by_id(id, now_ns, fatal);
  }

  /// Opens a raw bidirectional stream on the best healthy path for `plane`.
  ///
  /// Returns the stable [`PathId`] of the chosen connection generation together
  /// with the stream, so later settlement survives hot updates.
  pub fn open_stream(&self, plane: Plane) -> RpcResult<(PathId, C::Stream)> {
    let now = ExecClock.now_ns();
    let mode = self.inner.borrow().cfg.sched_for(plane);
    let plan = CallPlan::new(plane)
      .with_mode(mode)
      .with_ordered_bulk(false);
    let (Some(path), _) = self.select_path(plan, 0, now, &TriedPaths::EMPTY) else {
      return Err(RpcErr::Closed);
    };
    let conn = {
      let inner = self.inner.borrow();
      inner
        .slots
        .iter()
        .find(|s| s.id == path)
        .map(|s| s.conn.clone())
    }
    .ok_or(RpcErr::Closed)?;
    match conn.open_bidi() {
      Ok(stream) => Ok((path, stream)),
      Err(err) => {
        // Stream-credit saturation is backpressure, not a dead path.
        if counts_as_path_failure(&err) {
          self.record_failure_by_id_at(path, now, matches!(err, RpcErr::Closed | RpcErr::Draining));
        }
        Err(err)
      }
    }
  }

  /// Executes a unary RPC on `plane` using the plane's configured default scheduling mode.
  pub async fn unary<Req: icode::Encode, Resp: for<'a> icode::Decode<'a>>(
    &self,
    plane: Plane,
    service_id: u32,
    method_id: u32,
    req: &Req,
    opts: CallOpts,
  ) -> RpcResult<Resp> {
    let mode = self.inner.borrow().cfg.sched_for(plane);
    let plan = CallPlan::new(plane)
      .with_mode(mode)
      .with_ordered_bulk(plane == Plane::Bulk);
    self
      .unary_with_plan(plan, service_id, method_id, req, opts)
      .await
  }

  /// Executes a unary RPC with an explicit [`CallPlan`], failover, and optional hedging.
  pub async fn unary_with_plan<Req: icode::Encode, Resp: for<'a> icode::Decode<'a>>(
    &self,
    plan: CallPlan,
    service_id: u32,
    method_id: u32,
    req: &Req,
    opts: CallOpts,
  ) -> RpcResult<Resp> {
    if opts.cancel.as_ref().is_some_and(AbortToken::is_aborted) {
      return Err(RpcErr::Canceled);
    }
    if opts.budget.is_some_and(CallBudget::is_expired) {
      return Err(RpcErr::Timeout);
    }
    let payload = encode_msg(req)?;
    let payload_len = payload.len();
    let mut payload_opt = Some(payload);
    let mut tried = TriedPaths::EMPTY;
    let mut last_err = RpcErr::Closed;
    if plan.mode == SchedMode::Hedged {
      match self
        .try_hedged_round(
          HedgedCall {
            plane: plan.plane,
            service_id,
            method_id,
            payload: &mut payload_opt,
            opts: &opts,
          },
          &mut tried,
        )
        .await?
      {
        HedgeOutcome::Won(resp) => return decode_msg(&resp),
        HedgeOutcome::Exhausted(err) => last_err = err,
        HedgeOutcome::Skipped => {}
      }
    }

    let max_attempts = self.path_count().clamp(1, MAX_PATHS);
    for attempt in 0..max_attempts {
      if opts.cancel.as_ref().is_some_and(AbortToken::is_aborted) {
        return Err(RpcErr::Canceled);
      }
      if opts.budget.is_some_and(CallBudget::is_expired) {
        return Err(RpcErr::Timeout);
      }
      let now = ExecClock.now_ns();
      let (Some(path), healthy_cnt) = self.select_path(plan, payload_len, now, &tried) else {
        break;
      };
      tried.insert(path);
      let has_more_cands = healthy_cnt > 1 && attempt + 1 < max_attempts;
      let rem_cands = if has_more_cands {
        (healthy_cnt as u32).max(2)
      } else {
        1
      };
      let attempt_opts = cap_attempt_opts(&opts, plan.plane, rem_cands, now)?;
      let req_bytes = if has_more_cands {
        match payload_opt.as_ref() {
          Some(bytes) => bytes.clone(),
          None => break,
        }
      } else {
        match payload_opt.take() {
          Some(bytes) => bytes,
          None => break,
        }
      };
      match self
        .exec_on_path(path, service_id, method_id, req_bytes, attempt_opts)
        .await
      {
        Ok(bytes) => {
          self.record_success_by_id_at(path, ExecClock.now_ns());
          return decode_msg(&bytes);
        }
        Err(err @ (RpcErr::Canceled | RpcErr::Status { .. } | RpcErr::Codec(_))) => {
          return Err(err);
        }
        Err(err) => {
          // Stream-credit saturation switches paths without tripping the circuit.
          if counts_as_path_failure(&err) {
            let fatal = matches!(err, RpcErr::Closed | RpcErr::Draining);
            self.record_failure_by_id_at(path, ExecClock.now_ns(), fatal);
          }
          last_err = err;
        }
      }
    }
    Err(last_err)
  }

  /// Selects the best untried path generation for `plan` at monotonic `now_ns`.
  fn select_path(
    &self,
    plan: CallPlan,
    payload_bytes: usize,
    now_ns: u64,
    tried: &TriedPaths,
  ) -> (Option<PathId>, usize) {
    let mut inner = self.inner.borrow_mut();
    let mut cands = [PathSlotView::ZERO; MAX_PATHS];
    let cnt = inner.collect_views::<true>(plan.plane, now_ns, tried, &mut cands);
    let Some(idx) =
      inner
        .selector
        .select(&cands[..cnt], plan.mode, payload_bytes, plan.ordered_bulk)
    else {
      return (None, cnt);
    };
    let Some(slot) = inner.slots.get_mut(idx) else {
      return (None, cnt);
    };
    if slot.state == PathState::Standby {
      slot.cold_probes = slot.cold_probes.saturating_add(1);
    }
    (Some(slot.id), cnt)
  }

  fn record_cold_probe_by_id(&self, id: PathId) {
    let mut inner = self.inner.borrow_mut();
    if let Some(slot) = inner.slots.iter_mut().find(|s| s.id == id)
      && slot.state == PathState::Standby
    {
      slot.cold_probes = slot.cold_probes.saturating_add(1);
    }
  }

  async fn resolve_hedged_second(
    &self,
    first_path: PathId,
    first_err: RpcErr,
    second_path: PathId,
    second_fut: impl Future<Output = RpcResult<Vec<u8>>>,
  ) -> RpcResult<HedgeOutcome> {
    if matches!(
      first_err,
      RpcErr::Canceled | RpcErr::Status { .. } | RpcErr::Codec(_)
    ) {
      return Err(first_err);
    }
    if counts_as_path_failure(&first_err) {
      self.record_failure_by_id_at(
        first_path,
        ExecClock.now_ns(),
        matches!(first_err, RpcErr::Closed | RpcErr::Draining),
      );
    }
    match second_fut.await {
      Ok(bytes) => {
        self.record_success_by_id_at(second_path, ExecClock.now_ns());
        Ok(HedgeOutcome::Won(bytes))
      }
      Err(err @ (RpcErr::Canceled | RpcErr::Status { .. } | RpcErr::Codec(_))) => Err(err),
      Err(err) => {
        if counts_as_path_failure(&err) {
          self.record_failure_by_id_at(
            second_path,
            ExecClock.now_ns(),
            matches!(err, RpcErr::Closed | RpcErr::Draining),
          );
        }
        Ok(HedgeOutcome::Exhausted(err))
      }
    }
  }

  async fn try_hedged_round(
    &self,
    call: HedgedCall<'_>,
    tried: &mut TriedPaths,
  ) -> RpcResult<HedgeOutcome> {
    let now = ExecClock.now_ns();
    let payload_len = call.payload.as_ref().map_or(0, Vec::len);
    let (primary, hedge, delay, has_fallback_slots) = {
      let mut inner = self.inner.borrow_mut();
      let mut cands = [PathSlotView::ZERO; MAX_PATHS];
      let cnt = inner.collect_views::<true>(call.plane, now, tried, &mut cands);
      let Some(primary_idx) =
        inner
          .selector
          .select(&cands[..cnt], SchedMode::LowestRtt, payload_len, false)
      else {
        return Ok(HedgeOutcome::Skipped);
      };
      let hedge_idx = inner.selector.select_hedge(primary_idx, &cands[..cnt]);
      let Some(primary) = inner.slots.get(primary_idx).map(|s| s.id) else {
        return Ok(HedgeOutcome::Skipped);
      };
      let hedge = hedge_idx.and_then(|idx| inner.slots.get(idx).map(|s| s.id));
      let has_fallback_slots = inner.slots.iter().any(|s| {
        s.meta.planes.contains(call.plane)
          && !tried.contains(s.id)
          && s.id != primary
          && Some(s.id) != hedge
      });
      (primary, hedge, inner.cfg.hedge_delay, has_fallback_slots)
    };
    let Some(hedge_path) = hedge else {
      return Ok(HedgeOutcome::Skipped);
    };

    let p_cand_cnt = if has_fallback_slots { 3 } else { 2 };
    let p_opts = cap_attempt_opts(call.opts, call.plane, p_cand_cnt, now)?;
    tried.insert(primary);
    self.record_cold_probe_by_id(primary);
    let p_payload = call.payload.as_ref().map_or_else(Vec::new, Vec::clone);
    let mut p_fut =
      pin!(self.exec_on_path(primary, call.service_id, call.method_id, p_payload, p_opts));
    let mut timer = pin!(sleep(delay));
    match select(p_fut.as_mut(), timer.as_mut()).await {
      Either::Left(Ok(bytes)) => {
        self.record_success_by_id_at(primary, ExecClock.now_ns());
        return Ok(HedgeOutcome::Won(bytes));
      }
      Either::Left(Err(err @ (RpcErr::Canceled | RpcErr::Status { .. } | RpcErr::Codec(_)))) => {
        return Err(err);
      }
      Either::Left(Err(err)) => {
        if counts_as_path_failure(&err) {
          self.record_failure_by_id_at(
            primary,
            ExecClock.now_ns(),
            matches!(err, RpcErr::Closed | RpcErr::Draining),
          );
        }
        return Ok(HedgeOutcome::Exhausted(err));
      }
      Either::Right(()) => {}
    }

    let h_opts = if has_fallback_slots {
      cap_attempt_opts(call.opts, call.plane, 2, ExecClock.now_ns())?
    } else {
      call.opts.clone()
    };
    tried.insert(hedge_path);
    self.record_cold_probe_by_id(hedge_path);
    let h_payload = if has_fallback_slots {
      call.payload.as_ref().map_or_else(Vec::new, Vec::clone)
    } else {
      call.payload.take().unwrap_or_default()
    };
    let mut h_fut = pin!(self.exec_on_path(
      hedge_path,
      call.service_id,
      call.method_id,
      h_payload,
      h_opts
    ));
    match select(p_fut.as_mut(), h_fut.as_mut()).await {
      Either::Left(Ok(bytes)) => {
        self.record_success_by_id_at(primary, ExecClock.now_ns());
        Ok(HedgeOutcome::Won(bytes))
      }
      Either::Right(Ok(bytes)) => {
        self.record_success_by_id_at(hedge_path, ExecClock.now_ns());
        Ok(HedgeOutcome::Won(bytes))
      }
      Either::Left(Err(err)) => {
        self
          .resolve_hedged_second(primary, err, hedge_path, h_fut)
          .await
      }
      Either::Right(Err(err)) => {
        self
          .resolve_hedged_second(hedge_path, err, primary, p_fut)
          .await
      }
    }
  }

  async fn exec_on_path(
    &self,
    path: PathId,
    service_id: u32,
    method_id: u32,
    payload: Vec<u8>,
    opts: CallOpts,
  ) -> RpcResult<Vec<u8>> {
    let bytes = payload.len() as u64;
    let conn = {
      let mut inner = self.inner.borrow_mut();
      let s = inner
        .slots
        .iter_mut()
        .find(|s| s.id == path)
        .ok_or(RpcErr::Closed)?;
      s.inflight_rpcs = s.inflight_rpcs.saturating_add(1);
      s.queued_bytes = s.queued_bytes.saturating_add(bytes);
      s.conn.clone()
    };
    let _guard = InflightGuard {
      inner: &self.inner,
      path,
      bytes,
      armed: true,
    };
    ConnRpcClient::new(conn)
      .unary_raw_with_opts(service_id, method_id, payload, opts)
      .await
  }
}

/// Caps a per-attempt call budget when additional candidate paths remain.
fn cap_attempt_opts(
  opts: &CallOpts,
  plane: Plane,
  rem_cands: u32,
  now: u64,
) -> RpcResult<CallOpts> {
  match opts.budget {
    Some(b) if rem_cands > 1 => {
      let Some(rem) = b.remaining() else {
        return Err(RpcErr::Timeout);
      };
      let share = rem / rem_cands.max(2);
      let share = if plane == Plane::Bulk {
        share.min(NON_LAST_BULK_PATH_CAP)
      } else {
        share.min(NON_LAST_DATA_PATH_CAP)
      };
      let cap = share.max(Duration::from_millis(10).min(rem));
      let cap_deadline = b
        .deadline_ns()
        .unwrap_or(now)
        .min(now.saturating_add(duration_to_ns(cap)));
      Ok(
        opts
          .clone()
          .with_budget(CallBudget::from_deadline_ns(cap_deadline)),
      )
    }
    _ => Ok(opts.clone()),
  }
}

/// Returns `true` when `err` must count as a path failure for circuit breaking.
///
/// Only [`RpcErr::StreamLimit`] is excluded: it now means the peer's concurrent
/// stream window is saturated, which is backpressure the caller switches paths
/// for. An unusable connection, including one whose handshake never finished or
/// whose peer restarted, surfaces as [`RpcErr::Closed`] or [`RpcErr::Draining`]
/// and therefore does trip the breaker so the stale path gets evicted.
#[inline]
fn counts_as_path_failure(err: &RpcErr) -> bool {
  !matches!(err, RpcErr::StreamLimit)
}
