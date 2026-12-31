//! Slot pool, path generations, and in-flight settlement state for the multi-path client.

use std::{cell::RefCell, time::Duration};

use hio_ctrl::ExpBackoff;

use super::{MAX_PATHS, MultiPathCfg, PathId, PathMeta, PathSlotView, PathState, Plane};
use crate::conn::RpcConn;

/// Maximum generations one logical call records as attempted.
///
/// The failover loop runs at most [`MAX_PATHS`] attempts and a hedged round adds at
/// most one primary plus one secondary attempt, so concurrent re-dials cannot push
/// the tracked set past this bound.
const MAX_TRIED_PATHS: usize = MAX_PATHS * 2;

/// Converts a duration to nanoseconds, saturating on overflow.
pub(super) fn duration_to_ns(duration: Duration) -> u64 {
  u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

pub(super) struct PathSlot<C: RpcConn> {
  pub(super) id: PathId,
  pub(super) meta: PathMeta,
  pub(super) conn: C,
  pub(super) state: PathState,
  pub(super) inflight_rpcs: u32,
  pub(super) queued_bytes: u64,
  pub(super) cold_probes: u32,
  consec_fail: u32,
  trip_cnt: u32,
  open_until: Option<u64>,
  last_sample_at: Option<u64>,
}

impl<C: RpcConn> PathSlot<C> {
  pub(super) fn new(id: PathId, meta: PathMeta, conn: C, _cfg: &MultiPathCfg) -> Self {
    Self {
      id,
      meta,
      conn,
      state: PathState::Standby,
      inflight_rpcs: 0,
      queued_bytes: 0,
      cold_probes: 0,
      consec_fail: 0,
      trip_cnt: 0,
      open_until: None,
      last_sample_at: None,
    }
  }

  fn refresh_state(&mut self, now_ns: u64, cfg: &MultiPathCfg) {
    if self.conn.is_closed() || self.conn.is_peer_draining() {
      self.state = PathState::CircuitOpen;
      return;
    }
    if self.state == PathState::CircuitOpen {
      if self.open_until.is_some_and(|until| now_ns >= until) {
        self.state = PathState::Standby;
        self.open_until = None;
      }
      return;
    }
    let tel = self.conn.telemetry();
    if tel.srtt_us == 0 && self.last_sample_at.is_none() {
      self.state = PathState::Standby;
      return;
    }
    let Some(last) = self.last_sample_at else {
      self.state = PathState::ActiveFresh;
      return;
    };
    let age_ns = now_ns.saturating_sub(last);
    self.state = if age_ns <= duration_to_ns(cfg.fresh_ttl) {
      PathState::ActiveFresh
    } else if age_ns <= duration_to_ns(cfg.stale_ttl) {
      PathState::ActiveStale
    } else {
      PathState::Standby
    };
  }

  fn view(&self, index: usize, now_ns: u64) -> PathSlotView {
    let age_ms = self
      .last_sample_at
      .map_or(u64::MAX, |t| now_ns.saturating_sub(t) / 1_000_000);
    PathSlotView {
      id: self.id,
      index,
      meta: self.meta,
      state: self.state,
      telemetry: self.conn.telemetry(),
      inflight_rpcs: self.inflight_rpcs,
      queued_bytes: self.queued_bytes,
      cold_probes: self.cold_probes,
      last_sample_age_ms: age_ms,
    }
  }
}

/// Bounded set of path generations already attempted by one logical call.
///
/// Keyed by [`PathId`] instead of slot position or a position bitmap, so a hot
/// update that removes, reorders, or re-dials paths between await points cannot
/// hide an untried generation or attempt one generation twice.
#[derive(Clone, Copy)]
pub(super) struct TriedPaths {
  ids: [Option<PathId>; MAX_TRIED_PATHS],
  len: usize,
}

impl TriedPaths {
  pub(super) const EMPTY: Self = Self {
    ids: [None; MAX_TRIED_PATHS],
    len: 0,
  };

  pub(super) fn contains(&self, id: PathId) -> bool {
    self.ids[..self.len].contains(&Some(id))
  }

  pub(super) fn insert(&mut self, id: PathId) {
    if self.contains(id) || self.len >= MAX_TRIED_PATHS {
      return;
    }
    self.ids[self.len] = Some(id);
    self.len += 1;
  }
}

pub(super) struct ClientInner<C: RpcConn, S> {
  pub(super) cfg: MultiPathCfg,
  pub(super) selector: S,
  pub(super) slots: Vec<PathSlot<C>>,
  next_id: u64,
}

impl<C: RpcConn, S> ClientInner<C, S> {
  pub(super) fn new(cfg: MultiPathCfg, selector: S) -> Self {
    Self {
      cfg,
      selector,
      slots: Vec::with_capacity(MAX_PATHS),
      next_id: 1,
    }
  }

  pub(super) fn alloc_id(&mut self) -> PathId {
    let id = PathId::from_raw(self.next_id);
    self.next_id = self.next_id.wrapping_add(1);
    id
  }

  /// Collects slot views matching `plane` and not in `tried` into a stack buffer.
  pub(super) fn collect_views<const SKIP_OPEN: bool>(
    &mut self,
    plane: Plane,
    now_ns: u64,
    tried: &TriedPaths,
    buf: &mut [PathSlotView; MAX_PATHS],
  ) -> usize {
    let cfg = self.cfg;
    let mut cnt = 0;
    for (idx, slot) in self.slots.iter_mut().enumerate() {
      if cnt >= MAX_PATHS {
        break;
      }
      if tried.contains(slot.id) || !slot.meta.planes.contains(plane) {
        continue;
      }
      slot.refresh_state(now_ns, &cfg);
      if SKIP_OPEN && slot.state == PathState::CircuitOpen {
        continue;
      }
      buf[cnt] = slot.view(idx, now_ns);
      cnt += 1;
    }
    cnt
  }

  pub(super) fn record_success_by_id(&mut self, id: PathId, now_ns: u64) {
    if let Some(s) = self.slots.iter_mut().find(|s| s.id == id) {
      s.consec_fail = 0;
      s.trip_cnt = 0;
      s.open_until = None;
      s.last_sample_at = Some(now_ns);
      s.state = PathState::ActiveFresh;
    }
  }

  pub(super) fn record_failure_by_id(&mut self, id: PathId, now_ns: u64, fatal: bool) {
    let base = self.cfg.circuit_base_backoff;
    let policy = ExpBackoff::from_duration(base, self.cfg.circuit_max_backoff);
    let floor = base / 2;
    let thresh = self.cfg.fail_threshold.max(1);
    let multi_path = self.slots.len() > 1;
    if let Some(s) = self.slots.iter_mut().find(|s| s.id == id) {
      s.consec_fail = s.consec_fail.saturating_add(1);
      if fatal || (multi_path && s.consec_fail >= thresh) {
        let wait = policy.equal_jitter_delay(s.trip_cnt).max(floor);
        s.trip_cnt = s.trip_cnt.saturating_add(1);
        s.state = PathState::CircuitOpen;
        s.open_until = Some(now_ns.saturating_add(duration_to_ns(wait)));
      }
    }
  }
}

pub(super) struct InflightGuard<'a, C: RpcConn, S> {
  pub(super) inner: &'a RefCell<ClientInner<C, S>>,
  pub(super) path: PathId,
  pub(super) bytes: u64,
  pub(super) armed: bool,
}

impl<C: RpcConn, S> Drop for InflightGuard<'_, C, S> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    let mut inner = self.inner.borrow_mut();
    if let Some(slot) = inner.slots.iter_mut().find(|s| s.id == self.path) {
      slot.inflight_rpcs = slot.inflight_rpcs.saturating_sub(1);
      slot.queued_bytes = slot.queued_bytes.saturating_sub(self.bytes);
    }
  }
}
