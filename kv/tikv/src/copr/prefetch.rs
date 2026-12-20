//! Bounded cross-region page prefetch for a lazy coprocessor stream.

use std::{cell::RefCell, collections::VecDeque, rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv_proto::{coprocessor, tipb::FieldType};
use hio::{rt::tuning::SchedGroup, time::try_now_ns, try_spawn_local_in};
use hipstr::LocalHipStr;
use prost::Message;

use super::{
  CoprBatch, CoprOpt, CoprRun, MAX_PAGING_SIZE, PagingRamp, route_chunk_forward,
  route_chunk_reverse,
};
use crate::{
  backend::{CoprReq, CoprTask, KvClient, Route},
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
  /// Forward scan: next page lower bound. Descending scan: next page upper bound.
  cursor: Vec<u8>,
  /// Page size carried by the in-flight request.
  paging_size: u64,
  state: LaneState,
}

/// One buffered page ready for the stream head.
struct ReadyPage {
  batch: CoprBatch,
  next_cursor: Vec<u8>,
  more: bool,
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
    let plan = run.plan;
    let opt = run.opt;
    let out_field_li = if run.out_field_li.is_empty() {
      plan.out_field_li()
    } else {
      run.out_field_li.clone()
    };
    let range = backend.keyspace().pack_range(run.begin, run.end);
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
    Self {
      backend,
      desc,
      disables_paging,
      opt,
      dag_data,
      out_field_li,
      start_ts: run.start_ts,
      range,
      ramp: PagingRamp::new(size, MAX_PAGING_SIZE),
      route_cursor,
      lane_li: VecDeque::new(),
      join: None,
      cfg: FanoutCfg::new(opt.prefetch_region_cnt, buffer_byte),
      inflight_cnt: 0,
      buffered_byte: 0,
      next_id: 0,
      terminal: false,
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
    // Buffered bytes act as the in-flight byte charge: once the prefetch
    // buffer is full, only the anti-livelock slot with zero in-flight tasks
    // may proceed.
    if !self.cfg.can_admit(self.inflight_cnt, self.buffered_byte, 0) {
      return None;
    }
    let (id, region_id, store_id, route_start, route_end, cursor) = {
      let lane = self.lane_li.get(idx)?;
      (
        lane.id,
        lane.route.region_id,
        lane.route.store_id,
        lane.route.start.clone(),
        lane.route.end.clone(),
        lane.cursor.clone(),
      )
    };
    let (start, end) = if self.desc {
      (route_start, cursor)
    } else {
      (cursor, route_end)
    };
    if start.as_slice() >= end.as_slice() {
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
        range: coprocessor::KeyRange { start, end },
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
    let (next_cursor, more, should_grow) = {
      let Some(lane) = self.lane_li.get(idx) else {
        return;
      };
      let (next_cursor, more, covered) = resolve_next(
        self.desc,
        &lane.cursor,
        &lane.route.start,
        &lane.route.end,
        &batch,
      );
      (next_cursor, more, covered && lane.paging_size != 0)
    };
    if should_grow {
      let _ = self.ramp.grow();
    }
    let byte = batch.retained_byte();
    self.buffered_byte = self.buffered_byte.saturating_add(byte);
    if let Some(lane) = self.lane_li.get_mut(idx) {
      lane.state = LaneState::Ready(Box::new(ReadyPage {
        batch,
        next_cursor,
        more,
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
      cursor,
      paging_size,
      state,
    } = lane;
    match state {
      LaneState::Ready(page) => {
        let ReadyPage {
          batch,
          next_cursor,
          more,
          byte,
        } = *page;
        self.buffered_byte = self.buffered_byte.saturating_sub(byte);
        if more {
          self.lane_li.push_front(Lane {
            id,
            route,
            cursor: next_cursor,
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
          cursor,
          paging_size,
          state,
        });
        HeadStep::Wait
      }
    }
  }
}

/// Computes the next page cursor and whether a lane has another page.
///
/// Returns `(next_cursor, has_more, covered_boundary)`.
fn resolve_next(
  desc: bool,
  cursor: &[u8],
  route_start: &[u8],
  route_end: &[u8],
  batch: &CoprBatch,
) -> (Vec<u8>, bool, bool) {
  if desc {
    let covered_start = batch
      .next_range
      .as_ref()
      .map(|next| next.start.clone())
      .filter(|start| start.as_slice() <= cursor && start.as_slice() >= route_start);
    match covered_start {
      Some(start) => {
        let more = start.as_slice() > route_start;
        (start, more, true)
      }
      None => (route_start.to_vec(), false, false),
    }
  } else {
    let covered_end = batch
      .next_range
      .as_ref()
      .map(|next| next.end.clone())
      .filter(|end| {
        end.as_slice() > cursor && (route_end.is_empty() || end.as_slice() < route_end)
      });
    match covered_end {
      Some(end) => {
        let more = route_end.is_empty() || end.as_slice() < route_end;
        (end, more, true)
      }
      None => (route_end.to_vec(), false, false),
    }
  }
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
  for route in route_li {
    let cursor = if desc {
      route.end.clone()
    } else {
      route.start.clone()
    };
    st.next_id = st.next_id.wrapping_add(1);
    let id = st.next_id;
    st.lane_li.push_back(Lane {
      id,
      route,
      cursor,
      paging_size: 0,
      state: LaneState::Pending,
    });
  }
  let Some(last) = st.lane_li.back() else {
    return Err(KvError::Coprocessor("no region covers the request range"));
  };
  let next_cursor = if desc {
    last.route.start.clone()
  } else {
    last.route.end.clone()
  };
  let progressed = if desc {
    next_cursor.as_slice() < route_cursor.as_slice()
  } else {
    next_cursor.as_slice() > route_cursor.as_slice()
  };
  if !progressed {
    return Err(KvError::Coprocessor("region routing made no progress"));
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
