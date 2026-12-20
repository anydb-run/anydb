//! Bounded cross-region page prefetch for a lazy coprocessor stream.

use std::{cell::RefCell, collections::VecDeque, rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv_proto::{coprocessor, tipb::FieldType};
use hio::{rt::tuning::SchedGroup, time::try_now_ns, try_spawn_local_in};
use hipstr::LocalHipStr;
use prost::Message;

use super::{
  CoprBatch, CoprOpt, CoprRun, MAX_PAGING_SIZE, PagingRamp, key_range::KeyRanges,
  route_chunk_forward, route_chunk_reverse,
};
use crate::{
  backend::{CoprReq, CoprTask, KvClient, Route, ScanRange},
  error::{KvError, KvResult},
  join::{FanoutCfg, JoinGuard},
  sched::copr_class,
};

/// Outer task result preserving the lane identifier across backend errors.
type LaneTaskOut = (u64, KvResult<CoprBatch>);

/// One region segment whose next page is pending, in flight, or buffered.
struct Lane {
  id: u64,
  route: Route,
  /// Remaining unconsumed sub-ranges inside this region (in ascending order).
  range_li: KeyRanges,
  /// Active sub-range dispatched by the current in-flight page request.
  active_range: coprocessor::KeyRange,
  /// Page size carried by the in-flight request.
  paging_size: u64,
  state: LaneState,
}

/// One buffered page ready for the stream head.
struct ReadyPage {
  batch: CoprBatch,
  remain_li: KeyRanges,
  byte: usize,
}

/// State of one region lane's current page.
enum LaneState {
  /// Waiting for a concurrency slot.
  Pending,
  /// One request owns the lane.
  Inflight,
  /// Page buffered for the consumer.
  Ready(Box<ReadyPage>),
  /// Backend error retained until the lane reaches the stream head.
  Failed(KvError),
}

/// Outcome of inspecting the head lane.
enum HeadStep {
  /// The head page is ready to return.
  Batch(Box<CoprBatch>),
  /// The head lane failed; the stream is terminal.
  Err(KvError),
  /// The head lane is still waiting.
  Wait,
}

/// Shared lazy-stream state.
pub(super) struct Prefetch<B> {
  backend: Rc<B>,
  desc: bool,
  disables_paging: bool,
  opt: CoprOpt,
  dag_data: Rc<[u8]>,
  out_field_li: Vec<FieldType>,
  start_ts: u64,
  range: coprocessor::KeyRange,
  logical_ranges: KeyRanges,
  ramp: PagingRamp,
  route_cursor: Vec<u8>,
  lane_li: VecDeque<Lane>,
  join: Option<JoinGuard<LaneTaskOut>>,
  cfg: FanoutCfg,
  inflight_cnt: usize,
  buffered_byte: usize,
  next_id: u64,
  terminal: bool,
}

impl<B: KvClient + 'static> Prefetch<B> {
  /// Opens one lazy stream over `run`'s logical range.
  ///
  /// Nothing is dispatched until the first [`super::CoprStream::next_page`]
  /// call; the stream keeps its own page ramp and bounded prefetch window.
  pub(super) fn open(backend: Rc<B>, run: CoprRun<'_>) -> Self {
    let range = backend.keyspace().pack_range(run.begin, run.end);
    let logical_ranges = KeyRanges::single(range.start.clone(), range.end.clone());
    Self::open_with_ranges(backend, run, range, logical_ranges)
  }

  /// Opens one lazy stream over multiple ordered logical sub-ranges.
  pub(super) fn open_ranges(
    backend: Rc<B>,
    run: CoprRun<'_>,
    range_li: &[ScanRange],
  ) -> Self {
    let keyspace = backend.keyspace();
    let mut packed_li: Vec<coprocessor::KeyRange> = range_li
      .iter()
      .map(|(begin, end)| keyspace.pack_range(begin, end))
      .filter(|range| range.end.is_empty() || range.start < range.end)
      .collect();
    packed_li.sort_by(|left, right| left.start.cmp(&right.start));
    let span_start = packed_li
      .first()
      .map_or_else(Vec::new, |range| range.start.clone());
    let span_end = if packed_li.iter().any(|range| range.end.is_empty()) {
      Vec::new()
    } else {
      packed_li
        .iter()
        .map(|range| range.end.as_slice())
        .max()
        .map_or_else(Vec::new, <[u8]>::to_vec)
    };
    let span = coprocessor::KeyRange {
      start: span_start,
      end: span_end,
    };
    let logical_ranges = KeyRanges::new(packed_li);
    Self::open_with_ranges(backend, run, span, logical_ranges)
  }

  fn open_with_ranges(
    backend: Rc<B>,
    run: CoprRun<'_>,
    range: coprocessor::KeyRange,
    logical_ranges: KeyRanges,
  ) -> Self {
    let plan = run.plan;
    let opt = run.opt;
    let out_field_li = if run.out_field_li.is_empty() {
      plan.out_field_li()
    } else {
      run.out_field_li.clone()
    };
    // Encode once; every page of the stream shares the same buffer.
    let dag_data: Rc<[u8]> = Rc::from(plan.to_dag_request().encode_to_vec());
    let desc = plan.root.is_desc_index_scan();
    let disables_paging = plan.disables_paging();
    let size = if disables_paging || opt.paging_size == 0 {
      0
    } else {
      opt.paging_size.min(MAX_PAGING_SIZE)
    };
    let route_cursor = if desc {
      range.end.clone()
    } else {
      range.start.clone()
    };
    let buffer_byte = if opt.prefetch_buffer_byte == 0 {
      usize::MAX
    } else {
      opt.prefetch_buffer_byte
    };
    let terminal = logical_ranges.is_empty();
    Self {
      backend,
      desc,
      disables_paging,
      opt,
      dag_data,
      out_field_li,
      start_ts: run.start_ts,
      range,
      logical_ranges,
      ramp: PagingRamp::new(size, MAX_PAGING_SIZE).with_byte_limit(opt.paging_byte_limit),
      route_cursor,
      lane_li: VecDeque::new(),
      join: None,
      cfg: FanoutCfg::new(opt.prefetch_region_cnt, buffer_byte),
      inflight_cnt: 0,
      buffered_byte: 0,
      next_id: 0,
      terminal,
    }
  }

  /// Bytes retained by returned pages that the caller has not consumed.
  pub(super) fn buffered_byte(&self) -> usize {
    self.buffered_byte
  }

  /// Number of prefetch tasks currently in flight.
  pub(super) fn in_flight_cnt(&self) -> usize {
    self.inflight_cnt
  }

  /// Effective concurrency limit after applying memory-pressure backpressure.
  ///
  /// Once buffered pages reach half of the prefetch budget (and are non-empty),
  /// concurrency throttles down to a single lane so concurrent queries cannot
  /// burst past their `work_mem` share.
  pub(super) fn effective_max_inflight(&self) -> usize {
    if self.buffered_byte > 0
      && self.cfg.max_inflight_byte != usize::MAX
      && self.buffered_byte >= self.cfg.max_inflight_byte / 2
    {
      1
    } else {
      self.cfg.max_inflight
    }
  }

  /// Current adaptive paging row target.
  pub(super) fn paging_ramp_size(&self) -> u64 {
    self.ramp.size()
  }

  /// Whether the routing cursor reached the logical range boundary.
  fn exhausted(&self) -> bool {
    if self.desc {
      self.route_cursor.as_slice() <= self.range.start.as_slice()
    } else {
      self.route_cursor.as_slice() >= self.range.end.as_slice()
    }
  }

  /// Cancels every in-flight task and releases every buffered page.
  fn cancel(&mut self) {
    self.terminal = true;
    self.lane_li.clear();
    self.buffered_byte = 0;
    self.inflight_cnt = 0;
    drop(self.join.take());
  }

  /// Cancels the stream while aborting a locally owned join guard.
  fn abort_with_join(&mut self, join: JoinGuard<LaneTaskOut>) {
    self.join = Some(join);
    self.cancel();
  }

  /// Builds the next pending lane request if admission allows it.
  fn prepare_next_pending(
    &mut self,
    budget: TimeoutBudget,
    now: Instant,
  ) -> Option<(u64, CoprReq)> {
    let idx = self
      .lane_li
      .iter()
      .position(|lane| matches!(lane.state, LaneState::Pending))?;
    // Backpressure: under memory pressure, throttle concurrency to 1 lane;
    // once the prefetch buffer is full, only the anti-livelock slot with zero
    // in-flight tasks may proceed.
    let eff_max = self.effective_max_inflight();
    if self.inflight_cnt >= eff_max {
      return None;
    }
    if !self.cfg.can_admit(self.inflight_cnt, self.buffered_byte, 0) {
      return None;
    }
    let (id, region_id, store_id, active_range) = {
      let lane = self.lane_li.get(idx)?;
      let active = if self.desc {
        lane.range_li.last()?.clone()
      } else {
        lane.range_li.first()?.clone()
      };
      (
        lane.id,
        lane.route.region_id,
        lane.route.store_id,
        active,
      )
    };
    if !active_range.end.is_empty() && active_range.start.as_slice() >= active_range.end.as_slice() {
      return None;
    }
    let window = self.backend.window(store_id);
    let paging_size = if self.disables_paging || self.opt.paging_size == 0 {
      0
    } else {
      self.ramp.size().max(1).min(window.paging_size() as u64)
    };
    let req = CoprReq {
      dag_data: Rc::clone(&self.dag_data),
      out_field_li: self.out_field_li.clone(),
      task_li: vec![CoprTask {
        region_id,
        store_id,
        range: active_range.clone(),
      }],
      desc: self.desc,
      start_ts: self.start_ts,
      paging_size,
      is_cache_enabled: self.opt.is_cache_enabled,
      cache_if_match_version: self.opt.cache_if_match_version,
      req_type: self.opt.req_type,
      single_region: true,
      single_page: true,
      read_mode: self.opt.read_mode,
      busy_threshold_ms: self.opt.busy_threshold_ms,
      not_fill_cache: self.opt.not_fill_cache,
      request_source: LocalHipStr::from(self.opt.request_source),
      budget,
      now,
    };
    let lane = self.lane_li.get_mut(idx)?;
    lane.active_range = active_range;
    lane.paging_size = paging_size;
    lane.state = LaneState::Inflight;
    self.inflight_cnt = self.inflight_cnt.saturating_add(1);
    Some((id, req))
  }

  /// Folds one completed task result into its lane.
  fn apply_task_result(&mut self, result: LaneTaskOut) {
    let (id, result) = result;
    self.inflight_cnt = self.inflight_cnt.saturating_sub(1);
    let Some(idx) = self.lane_li.iter().position(|lane| lane.id == id) else {
      return;
    };
    let batch = match result {
      Ok(batch) => batch,
      Err(err) => {
        if let Some(lane) = self.lane_li.get_mut(idx) {
          lane.state = LaneState::Failed(err);
        }
        return;
      }
    };
    let byte = batch.retained_byte();
    let row_cnt = batch.row_cnt();
    let (remain_li, should_adjust) = {
      let Some(lane) = self.lane_li.get(idx) else {
        return;
      };
      let (remain_li, covered) = resolve_next_ranges(
        self.desc,
        &lane.range_li,
        &lane.active_range,
        &batch,
      );
      (remain_li, covered && lane.paging_size != 0)
    };
    if should_adjust {
      let _ = self.ramp.observe_page(row_cnt, byte);
    }
    self.buffered_byte = self.buffered_byte.saturating_add(byte);
    if let Some(lane) = self.lane_li.get_mut(idx) {
      lane.state = LaneState::Ready(Box::new(ReadyPage {
        batch,
        remain_li,
        byte,
      }));
    }
  }

  /// Removes a ready head page or surfaces its terminal error.
  fn take_head(&mut self) -> HeadStep {
    let Some(front) = self.lane_li.front() else {
      return HeadStep::Wait;
    };
    match &front.state {
      LaneState::Ready(_) | LaneState::Failed(_) => {}
      LaneState::Pending | LaneState::Inflight => return HeadStep::Wait,
    }
    let Some(lane) = self.lane_li.pop_front() else {
      return HeadStep::Wait;
    };
    let Lane {
      id,
      route,
      range_li,
      active_range,
      paging_size,
      state,
    } = lane;
    match state {
      LaneState::Ready(page) => {
        let ReadyPage {
          batch,
          remain_li,
          byte,
        } = *page;
        self.buffered_byte = self.buffered_byte.saturating_sub(byte);
        if !remain_li.is_empty() {
          self.lane_li.push_front(Lane {
            id,
            route,
            range_li: remain_li,
            active_range: coprocessor::KeyRange::default(),
            paging_size,
            state: LaneState::Pending,
          });
        }
        HeadStep::Batch(Box::new(batch))
      }
      LaneState::Failed(err) => {
        self.terminal = true;
        self.lane_li.clear();
        self.buffered_byte = 0;
        self.inflight_cnt = 0;
        HeadStep::Err(err)
      }
      state @ (LaneState::Pending | LaneState::Inflight) => {
        self.lane_li.push_front(Lane {
          id,
          route,
          range_li,
          active_range,
          paging_size,
          state,
        });
        HeadStep::Wait
      }
    }
  }
}

/// Computes the remaining sub-ranges of one lane via `KeyRanges::split`.
///
/// Mirrors TiDB's `calculateRemain`:
/// - Forward (`desc == false`): keeps every key `>= split.end` when `split`
///   strictly advances past `active_range.start` and stops before the end of
///   the active sub-range.
/// - Reverse (`desc == true`): keeps every key `< split.start` when `split`
///   strictly retreats below `active_range.end` and stops past its start.
/// - When `batch.next_range` is `None` or makes no progress, pops the active
///   sub-range so remaining disjoint sub-ranges still execute without looping.
///
/// Returns `(remain_li, covered_paging_boundary)`.
fn resolve_next_ranges(
  desc: bool,
  range_li: &KeyRanges,
  active_range: &coprocessor::KeyRange,
  batch: &CoprBatch,
) -> (KeyRanges, bool) {
  if let Some(split) = batch.next_range.as_ref() {
    let progressed = if desc {
      split.start.as_slice() >= active_range.start.as_slice()
        && (active_range.end.is_empty() || split.start.as_slice() < active_range.end.as_slice())
    } else {
      split.end.as_slice() > active_range.start.as_slice()
        && (active_range.end.is_empty() || split.end.as_slice() < active_range.end.as_slice())
    };
    if progressed {
      let remain = range_li.calculate_remain(Some(split), desc);
      return (remain, true);
    }
    if desc && split.start.as_slice() < active_range.start.as_slice() {
      let remain = range_li.calculate_remain(Some(split), true);
      return (remain, true);
    }
    if !desc
      && (split.end.is_empty()
        || (!active_range.end.is_empty() && split.end.as_slice() >= active_range.end.as_slice()))
    {
      let remain = range_li.calculate_remain(Some(split), false);
      return (remain, false);
    }
  }
  let mut remain = range_li.clone();
  let _ = remain.pop_active(desc);
  (remain, false)
}

/// Cancels the shared prefetch state if the pull future is dropped.
struct CancelGuard<B: KvClient + 'static> {
  state: Rc<RefCell<Prefetch<B>>>,
  armed: bool,
}

impl<B: KvClient + 'static> CancelGuard<B> {
  /// Disarms the guard after a normal completion or explicit abort.
  fn disarm(mut self) {
    self.armed = false;
  }
}

impl<B: KvClient + 'static> Drop for CancelGuard<B> {
  fn drop(&mut self) {
    if self.armed {
      self.state.borrow_mut().cancel();
    }
  }
}

/// Pulls the next page from the shared prefetch state.
///
/// The cancellation guard is created before the returned future is polled so
/// dropping an unpolled future still cancels every in-flight task and clears
/// buffered pages.
pub(super) fn next_page<B: KvClient + 'static>(
  state: Rc<RefCell<Prefetch<B>>>,
  budget: TimeoutBudget,
  now: Instant,
) -> impl Future<Output = KvResult<Option<CoprBatch>>> + 'static {
  let guard = CancelGuard {
    state: Rc::clone(&state),
    armed: true,
  };
  async move {
    let mut join = state.borrow_mut().join.take().unwrap_or_default();
    let out = pull(&state, &mut join, budget, now).await;
    match out {
      Ok(batch) => {
        state.borrow_mut().join = Some(join);
        guard.disarm();
        Ok(batch)
      }
      Err(err) => {
        state.borrow_mut().abort_with_join(join);
        guard.disarm();
        Err(err)
      }
    }
  }
}

/// Main pull loop: route a window, dispatch bounded lanes, and deliver in order.
async fn pull<B: KvClient + 'static>(
  state: &Rc<RefCell<Prefetch<B>>>,
  join: &mut JoinGuard<LaneTaskOut>,
  budget: TimeoutBudget,
  now: Instant,
) -> KvResult<Option<CoprBatch>> {
  loop {
    let need_route = {
      let mut st = state.borrow_mut();
      if st.terminal {
        return Ok(None);
      }
      if st.lane_li.is_empty() {
        if st.exhausted() {
          st.terminal = true;
          return Ok(None);
        }
        true
      } else {
        false
      }
    };
    if need_route {
      route_window(state, budget).await?;
    }
    dispatch_pending(state, join, budget, now).await?;
    let head = {
      let mut st = state.borrow_mut();
      st.take_head()
    };
    match head {
      HeadStep::Batch(batch) => return Ok(Some(*batch)),
      HeadStep::Err(err) => return Err(err),
      HeadStep::Wait => {}
    }
    match join.join_next().await {
      Some(Ok(result)) => {
        let mut st = state.borrow_mut();
        st.apply_task_result(result);
      }
      Some(Err(_)) => {
        return Err(KvError::RegionError("coprocessor prefetch task failed"));
      }
      None => {
        let st = state.borrow();
        if st.terminal {
          return Ok(None);
        }
        if st.inflight_cnt == 0 && st.lane_li.is_empty() {
          continue;
        }
        return Err(KvError::Coprocessor(
          "no coprocessor prefetch task in flight",
        ));
      }
    }
  }
}

/// Routes up to one prefetch window of contiguous regions from the frontier.
async fn route_window<B: KvClient + 'static>(
  state: &Rc<RefCell<Prefetch<B>>>,
  budget: TimeoutBudget,
) -> KvResult<()> {
  let (backend, desc, route_cursor, range_start, range_end, max_region) = {
    let st = state.borrow();
    (
      Rc::clone(&st.backend),
      st.desc,
      st.route_cursor.clone(),
      st.range.start.clone(),
      st.range.end.clone(),
      st.cfg.max_inflight,
    )
  };
  let route_li = if desc {
    route_chunk_reverse(
      backend.as_ref(),
      &route_cursor,
      &range_start,
      max_region,
      budget,
    )
    .await?
  } else {
    route_chunk_forward(
      backend.as_ref(),
      &route_cursor,
      &range_end,
      max_region,
      budget,
    )
    .await?
  };
  if route_li.is_empty() {
    return Err(KvError::Coprocessor("no region covers the request range"));
  }
  let mut st = state.borrow_mut();
  let Some(last_route) = route_li.last() else {
    return Err(KvError::Coprocessor("no region covers the request range"));
  };
  let next_cursor = if desc {
    last_route.start.clone()
  } else {
    last_route.end.clone()
  };
  let progressed = if desc {
    next_cursor.as_slice() < route_cursor.as_slice()
  } else {
    next_cursor.as_slice() > route_cursor.as_slice()
  };
  if !progressed {
    return Err(KvError::Coprocessor("region routing made no progress"));
  }
  for route in route_li {
    let range_li = st.logical_ranges.clip(&route.start, &route.end);
    if range_li.is_empty() {
      continue;
    }
    st.next_id = st.next_id.wrapping_add(1);
    let id = st.next_id;
    st.lane_li.push_back(Lane {
      id,
      route,
      range_li,
      active_range: coprocessor::KeyRange::default(),
      paging_size: 0,
      state: LaneState::Pending,
    });
  }
  st.route_cursor = next_cursor;
  Ok(())
}

/// Spawns pending lane requests up to the configured concurrency and byte limits.
async fn dispatch_pending<B: KvClient + 'static>(
  state: &Rc<RefCell<Prefetch<B>>>,
  join: &mut JoinGuard<LaneTaskOut>,
  budget: TimeoutBudget,
  now: Instant,
) -> KvResult<()> {
  let group: SchedGroup = {
    let st = state.borrow();
    copr_class(
      st.opt.req_type,
      st.opt.not_fill_cache,
      st.opt.request_source,
    )
    .group()
  };
  loop {
    let next = {
      let mut st = state.borrow_mut();
      st.prepare_next_pending(budget, now)
    };
    let Some((lane_id, req)) = next else {
      return Ok(());
    };
    let backend = Rc::clone(&state.borrow().backend);
    let fut = async move {
      let result = backend.coprocessor(req).await;
      (lane_id, result)
    };
    if try_now_ns().is_ok() {
      match try_spawn_local_in(group, fut) {
        Ok(handle) => join.push(handle),
        Err(_) => {
          return Err(KvError::RegionError(
            "coprocessor prefetch task failed to spawn",
          ));
        }
      }
    } else {
      // No entered executor: preserve the demand-driven inline path.
      let result = fut.await;
      state.borrow_mut().apply_task_result(result);
    }
  }
}
