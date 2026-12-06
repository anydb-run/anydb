//! Coprocessor scheduling over one backend.

use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_flow::AdaptiveWindow;
use anydb_kv_proto::tipb::FieldType;
use hio::try_spawn_local_in;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};
use prost::Message;

use super::{
  AnalyzeRun, COPR_CHUNK_REGION_CNT, CoprBatch, CoprOpt, CoprRun, CoprStream, DagPlan,
  MAX_PAGING_SIZE, PagingRamp, REQ_TYPE_ANALYZE, task_from,
};
use crate::{
  backend::{CoprReq, CoprTask, KvClient, Route},
  error::{KvError, KvResult},
  region::JoinGuard,
  sched::copr_class,
  txn::ReadMode,
  usage::RpcUsage,
};

/// Inputs shared by every chunk of one coprocessor dispatch.
struct CoprDispatch<'a> {
  plan: &'a DagPlan,
  opt: CoprOpt,
  dag_data: &'a [u8],
  out_field_li: &'a [FieldType],
  start_ts: u64,
  budget: TimeoutBudget,
  now: Instant,
  /// Descending index scan: pull and merge regions from the top down.
  desc: bool,
}

impl CoprDispatch<'_> {
  /// Builds one backend request for the given tasks.
  fn request(&self, task_li: Vec<CoprTask>, paging_size: u64, single_region: bool) -> CoprReq {
    CoprReq {
      dag_data: self.dag_data.to_vec(),
      out_field_li: self.out_field_li.to_vec(),
      task_li,
      plan: self.plan.clone(),
      start_ts: self.start_ts,
      paging_size,
      is_cache_enabled: self.opt.is_cache_enabled,
      cache_if_match_version: self.opt.cache_if_match_version,
      req_type: self.opt.req_type,
      single_region,
      single_page: false,
      read_mode: self.opt.read_mode,
      busy_threshold_ms: self.opt.busy_threshold_ms,
      not_fill_cache: self.opt.not_fill_cache,
      request_source: LocalHipStr::from(self.opt.request_source),
      budget: self.budget,
      now: self.now,
    }
  }
}

/// Coprocessor scheduling client over one backend.
pub struct CoprClient<B> {
  backend: Rc<B>,
}

impl<B: KvClient + 'static> CoprClient<B> {
  /// Wraps one backend.
  pub fn new(backend: B) -> Self {
    Self {
      backend: Rc::new(backend),
    }
  }

  /// Borrows the underlying KV backend.
  #[inline]
  pub fn backend(&self) -> &B {
    &self.backend
  }

  /// Returns the adaptive window shared with the backend's KV path.
  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.backend.window(store_id)
  }

  /// Resolves the page size used for one store.
  fn paging_size(&self, plan: &DagPlan, opt: CoprOpt, store_id: u64) -> u64 {
    if plan.disables_paging() {
      return 0;
    }
    opt
      .paging_size
      .min(self.window(store_id).paging_size() as u64)
  }

  /// Resolves the contiguous covered prefix of `[start, end)`.
  ///
  /// A chunk stays below the region-cache capacity, so a range spanning more
  /// regions than the cache can hold still dispatches instead of failing the
  /// whole-range coverage check.
  async fn covered_route_li(&self, start: &[u8], end: &[u8]) -> KvResult<Vec<Route>> {
    let mut route_li = self.backend.route(start, end);
    if route_li
      .first()
      .is_none_or(|route| route.start.as_slice() != start)
    {
      self.backend.warm_range(start, end).await?;
      route_li = self.backend.route(start, end);
    }
    let mut out = Vec::new();
    let mut cursor = start.to_vec();
    for route in route_li {
      if route.start.as_slice() != cursor.as_slice() {
        break;
      }
      cursor = route.end.clone();
      out.push(route);
      if out.len() >= COPR_CHUNK_REGION_CNT {
        break;
      }
    }
    Ok(out)
  }

  /// Resolves the contiguous covered suffix of `[lower, upper)` in descending
  /// region order.
  async fn covered_route_li_reverse(&self, upper: &[u8], lower: &[u8]) -> KvResult<Vec<Route>> {
    let mut route_li = self.backend.route(lower, upper);
    if route_li
      .last()
      .is_none_or(|route| route.end.as_slice() != upper && !route.end.is_empty())
    {
      self.backend.warm_range(lower, upper).await?;
      route_li = self.backend.route(lower, upper);
    }
    let mut out = Vec::new();
    let mut cursor = upper.to_vec();
    for route in route_li.into_iter().rev() {
      if route.end.as_slice() != cursor.as_slice() {
        break;
      }
      cursor = route.start.clone();
      out.push(route);
      if out.len() >= COPR_CHUNK_REGION_CNT {
        break;
      }
    }
    Ok(out)
  }

  /// Runs one coprocessor request in bounded region chunks.
  pub async fn execute(&self, run: CoprRun<'_>) -> KvResult<CoprBatch> {
    let plan = run.plan;
    let opt = run.opt;
    let start_ts = run.start_ts;
    let budget = run.budget;
    let now = run.now;
    let desc = plan.root.is_desc_index_scan();
    let out_field_li = if run.out_field_li.is_empty() {
      plan.out_field_li()
    } else {
      run.out_field_li.clone()
    };
    let range = self.backend.keyspace().pack_range(run.begin, run.end);
    // The simulator executes the Rust-level plan directly and never reads the
    // encoded bytes, so only a real backend pays for the protobuf encoding.
    let dag_data = if self.backend.uses_encoded_plan() {
      plan.to_dag_request().encode_to_vec()
    } else {
      Vec::new()
    };
    let mut out = CoprBatch {
      row_li: Vec::new(),
      raw_li: Vec::new(),
      region_cnt: 0,
      is_cache_hit: false,
      cache_last_version: 0,
      paging_size: 0,
      slow_score: 1,
      rtt_us: 0,
      usage: RpcUsage::default(),
      next_range: None,
    };
    if desc {
      // A descending index scan consumes regions from the exclusive upper bound
      // downward so the merged rows keep the plan's order.
      let mut upper = range.end.clone();
      while range.start.as_slice() < upper.as_slice() {
        let route_li = self.covered_route_li_reverse(&upper, &range.start).await?;
        let Some(chunk_start) = route_li.last().map(|route| route.start.clone()) else {
          return Err(KvError::Coprocessor("no region covers the request range"));
        };
        if chunk_start.as_slice() >= upper.as_slice() {
          break;
        }
        out.region_cnt = out.region_cnt.saturating_add(route_li.len());
        self
          .dispatch_route_li(
            route_li,
            &CoprDispatch {
              plan,
              opt,
              dag_data: &dag_data,
              out_field_li: &out_field_li,
              start_ts,
              budget,
              now,
              desc: true,
            },
            &mut out,
          )
          .await?;
        upper = chunk_start;
      }
      return Ok(out);
    }
    let mut cursor = range.start.clone();
    while cursor < range.end {
      let route_li = self.covered_route_li(&cursor, &range.end).await?;
      let Some(chunk_end) = route_li.last().map(|route| route.end.clone()) else {
        return Err(KvError::Coprocessor("no region covers the request range"));
      };
      if chunk_end <= cursor {
        break;
      }
      out.region_cnt = out.region_cnt.saturating_add(route_li.len());
      self
        .dispatch_route_li(
          route_li,
          &CoprDispatch {
            plan,
            opt,
            dag_data: &dag_data,
            out_field_li: &out_field_li,
            start_ts,
            budget,
            now,
            desc: false,
          },
          &mut out,
        )
        .await?;
      // A paged backend reports how far it advanced; honour it before moving
      // to the next region so no page is dropped.
      match out.next_range.take() {
        Some(next)
          if next.end.as_slice() > cursor.as_slice()
            && next.end.as_slice() <= chunk_end.as_slice() =>
        {
          cursor = next.end;
        }
        _ => cursor = chunk_end,
      }
    }
    Ok(out)
  }

  /// Dispatches one bounded route chunk and merges the results into `out`.
  async fn dispatch_route_li(
    &self,
    route_li: Vec<Route>,
    dispatch: &CoprDispatch<'_>,
    out: &mut CoprBatch,
  ) -> KvResult<()> {
    let plan = dispatch.plan;
    let opt = dispatch.opt;
    if dispatch.desc {
      // Pull one region at a time from the highest key; store grouping or
      // concurrent stores would lose the descending merge order.
      for route in route_li {
        let paging_size = self.paging_size(plan, opt, route.store_id);
        let req = dispatch.request(vec![task_from(&route)], paging_size, true);
        let batch = self.backend.coprocessor(req).await?;
        out.paging_size = paging_size;
        merge(out, batch);
      }
      return Ok(());
    }
    if opt.is_cache_enabled {
      for route in route_li {
        let paging_size = self.paging_size(plan, opt, route.store_id);
        let req = dispatch.request(vec![task_from(&route)], paging_size, true);
        let batch = self.backend.coprocessor(req).await?;
        out.paging_size = paging_size;
        let has_more = batch.next_range.is_some();
        merge(out, batch);
        // A paged backend stopped inside this region; let the caller resume
        // from the reported range before dispatching another region.
        if has_more {
          return Ok(());
        }
      }
      return Ok(());
    }
    let mut store_map: HashMap<u64, Vec<CoprTask>> = HashMap::new();
    for route in route_li {
      store_map
        .entry(route.store_id)
        .or_default()
        .push(task_from(&route));
    }
    if store_map.len() <= 1 {
      for (store_id, task_li) in store_map {
        let paging_size = self.paging_size(plan, opt, store_id);
        let req = dispatch.request(task_li, paging_size, false);
        let batch = self.backend.coprocessor(req).await?;
        out.paging_size = paging_size;
        merge(out, batch);
      }
      return Ok(());
    }
    // Different stores are independent, so their batch RPCs run on the same
    // core concurrently and the caller waits for the slowest one only.
    let mut handle_li = JoinGuard::new();
    for (store_id, task_li) in store_map {
      let paging_size = self.paging_size(plan, opt, store_id);
      let backend = Rc::clone(&self.backend);
      let req = dispatch.request(task_li, paging_size, false);
      let spawn_req = req.clone();
      let class = copr_class(opt.req_type, opt.not_fill_cache, opt.request_source);
      match try_spawn_local_in(class.group(), async move {
        let batch = backend.coprocessor(spawn_req).await?;
        Ok::<_, KvError>((batch, paging_size))
      }) {
        Ok(handle) => handle_li.push(handle),
        // No local executor: run this store synchronously instead of panicking.
        Err(_) => {
          let batch = self.backend.coprocessor(req).await?;
          out.paging_size = out.paging_size.max(paging_size);
          merge(out, batch);
        }
      }
    }
    while let Some(handle) = handle_li.next_handle() {
      let (batch, paging_size) = match handle.await {
        Ok(result) => result?,
        Err(_) => {
          return Err(KvError::Coprocessor("coprocessor store task failed"));
        }
      };
      out.paging_size = out.paging_size.max(paging_size);
      merge(out, batch);
    }
    Ok(())
  }

  /// Opens a lazy page stream over `run`'s range.
  ///
  /// Nothing is dispatched until the first [`CoprStream::next_page`] call; the
  /// stream keeps its own [`PagingRamp`] so one page is fetched per demand.
  pub fn open_stream(&self, run: CoprRun<'_>) -> CoprStream<B> {
    let plan = run.plan;
    let opt = run.opt;
    let out_field_li = if run.out_field_li.is_empty() {
      plan.out_field_li()
    } else {
      run.out_field_li.clone()
    };
    let range = self.backend.keyspace().pack_range(run.begin, run.end);
    let dag_data = if self.backend.uses_encoded_plan() {
      plan.to_dag_request().encode_to_vec()
    } else {
      Vec::new()
    };
    let size = if plan.disables_paging() || opt.paging_size == 0 {
      0
    } else {
      opt.paging_size.min(MAX_PAGING_SIZE)
    };
    // A descending stream starts at the exclusive upper bound and walks down.
    let cursor = if plan.root.is_desc_index_scan() {
      range.end.clone()
    } else {
      range.start.clone()
    };
    CoprStream {
      backend: Rc::clone(&self.backend),
      plan: plan.clone(),
      opt,
      dag_data,
      out_field_li,
      start_ts: run.start_ts,
      cursor,
      range,
      ramp: PagingRamp::new(size, MAX_PAGING_SIZE),
      done: false,
    }
  }

  /// Dispatches a native `REQ_TYPE_ANALYZE` statistics request across matching regions.
  pub async fn execute_analyze(&self, run: AnalyzeRun<'_>) -> KvResult<CoprBatch> {
    let range = self.backend.keyspace().pack_range(run.begin, run.end);
    let mut out: Option<CoprBatch> = None;
    let mut cursor = range.start.clone();
    while cursor < range.end {
      let route_li = self.covered_route_li(&cursor, &range.end).await?;
      let Some(next) = route_li.last().map(|route| route.end.clone()) else {
        return Err(KvError::Coprocessor("no region covers the analyze range"));
      };
      if next <= cursor {
        break;
      }
      cursor = next;
      let single_region = route_li.len() == 1;
      let task_li: Vec<CoprTask> = route_li.iter().map(task_from).collect();
      let req = CoprReq {
        dag_data: run.analyze_data.to_vec(),
        out_field_li: Vec::new(),
        task_li,
        plan: DagPlan::table_scan(0, Vec::new()),
        start_ts: run.start_ts,
        paging_size: 0,
        is_cache_enabled: false,
        cache_if_match_version: 0,
        req_type: REQ_TYPE_ANALYZE,
        single_region,
        single_page: false,
        read_mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: LocalHipStr::from("internal_stats"),
        budget: run.budget,
        now: run.now,
      };
      let batch = self.backend.coprocessor(req).await?;
      match out.as_mut() {
        Some(out) => merge(out, batch),
        None => out = Some(batch),
      }
    }
    out.ok_or(KvError::Coprocessor("no region covers the analyze range"))
  }
}

/// Merges one backend batch into the accumulated result.
fn merge(out: &mut CoprBatch, batch: CoprBatch) {
  out.row_li.extend(batch.row_li);
  out.raw_li.extend(batch.raw_li);
  out.is_cache_hit |= batch.is_cache_hit;
  out.cache_last_version = out.cache_last_version.max(batch.cache_last_version);
  out.slow_score = out.slow_score.max(batch.slow_score);
  out.rtt_us = out.rtt_us.max(batch.rtt_us);
  out.usage.add(batch.usage);
  if batch.next_range.is_some() {
    out.next_range = batch.next_range;
  }
}
