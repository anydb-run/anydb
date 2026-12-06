//! Coprocessor dispatch, paging and per-store task batching.

use std::{rc::Rc, time::Instant};

use anydb_flow::{AdaptiveWindow, RetryBackoff, RetryCfg, RetryClass};
use anydb_grpc::GrpcError;
use anydb_kv_proto::{coprocessor, kvrpcpb, metapb, path};
use hio::{time::sleep, try_spawn_local_in};
use ihash::{HashMap, HashMapExt};

use super::{
  TiKvClient, clamp_region_end, empty_copr_batch, merge_copr_batch,
  retry::AttemptUsage,
  route::{ReadRoute, classify_region_error},
};
use crate::{
  backend::{CoprReq, CoprTask},
  copr::{CoprBatch, MAX_PAGING_SIZE, PagingRamp, REQ_TYPE_ANALYZE, decode_select},
  error::{KvError, KvResult, LockedKey},
  region::RegionMeta,
  sched::copr_class,
  transport::is_conn_gone,
  txn::ReadMode,
};

pub(super) type StoreBatchEntry = (
  Rc<RegionMeta>,
  Option<metapb::Peer>,
  coprocessor::KeyRange,
  ReadMode,
);

/// Per-store, per-read-mode batch grouping.
pub(super) type StoreBatchMap = HashMap<(u64, u8), Vec<StoreBatchEntry>>;

/// Compact hashable tag of one read mode.
const fn mode_tag(mode: ReadMode) -> u8 {
  match mode {
    ReadMode::Leader => 0,
    ReadMode::Follower => 1,
    ReadMode::StaleRead => 2,
    ReadMode::RcCheckTs => 3,
  }
}

impl TiKvClient {
  pub(super) async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    if req.single_page {
      let [task] = req.task_li.as_slice() else {
        return Err(KvError::Coprocessor(
          "single-page coprocessor request requires exactly one task",
        ));
      };
      let mut out = empty_copr_batch(&req);
      self.run_single_page(&req, task, &mut out).await?;
      return Ok(out);
    }
    let batch = !req.single_region && req.task_li.len() > 1;
    if batch && req.paging_size > 0 {
      // Paged tasks must stay single-region: TiKV cannot page a batch task.
      // Each region runs its own paging loop concurrently, and every page
      // acquires an `AdaptiveWindow` permit of its store.
      let class = copr_class(
        req.req_type,
        req.not_fill_cache,
        req.request_source.as_str(),
      );
      let mut out = empty_copr_batch(&req);
      let mut handle_li = Vec::with_capacity(req.task_li.len());
      for task in &req.task_li {
        let client = self.clone();
        let req_cloned = req.clone();
        let task_cloned = task.clone();
        match try_spawn_local_in(class.group(), async move {
          let mut batch = empty_copr_batch(&req_cloned);
          client
            .run_single_task(&req_cloned, &task_cloned, &mut batch)
            .await?;
          Ok::<_, KvError>(batch)
        }) {
          Ok(handle) => handle_li.push(handle),
          Err(_) => {
            let mut batch = empty_copr_batch(&req);
            self.run_single_task(&req, task, &mut batch).await?;
            merge_copr_batch(&mut out, batch);
          }
        }
      }
      for handle in handle_li {
        let batch = match handle.await {
          Ok(result) => result?,
          Err(_) => {
            return Err(KvError::RegionError("paged coprocessor task failed"));
          }
        };
        merge_copr_batch(&mut out, batch);
      }
      return Ok(out);
    }
    if batch {
      // Every region task belongs to one leader store. Group by store so one
      // `StoreBatchTask` request reaches each store, and run the stores on the
      // same core concurrently.
      let mut store_map: HashMap<u64, Vec<CoprTask>> = HashMap::new();
      for task in &req.task_li {
        store_map
          .entry(task.store_id)
          .or_default()
          .push(task.clone());
      }
      if store_map.len() <= 1 {
        return self.run_store_batch(&req).await;
      }
      let mut handle_li = Vec::with_capacity(store_map.len());
      let mut out = empty_copr_batch(&req);
      for (_, task_li) in store_map {
        let client = self.clone();
        let mut sub = req.clone();
        sub.task_li = task_li;
        let class = copr_class(
          req.req_type,
          req.not_fill_cache,
          req.request_source.as_str(),
        );
        let spawn_sub = sub.clone();
        match try_spawn_local_in(class.group(), async move {
          client.run_store_batch(&spawn_sub).await
        }) {
          Ok(handle) => handle_li.push(handle),
          // No local executor: run this store on the calling task.
          Err(_) => merge_copr_batch(&mut out, self.run_store_batch(&sub).await?),
        }
      }
      for handle in handle_li {
        let batch = match handle.await {
          Ok(result) => result?,
          Err(_) => {
            return Err(KvError::RegionError("store batch task failed"));
          }
        };
        merge_copr_batch(&mut out, batch);
      }
      return Ok(out);
    }
    let mut out = empty_copr_batch(&req);
    for task in &req.task_li {
      self.run_single_task(&req, task, &mut out).await?;
    }
    Ok(out)
  }

  /// Runs one single-region coprocessor task with paging.
  pub(super) async fn run_single_task(
    &self,
    req: &CoprReq,
    task: &CoprTask,
    out: &mut CoprBatch,
  ) -> KvResult<()> {
    let desc = req.plan.root.is_desc_index_scan();
    // An ascending scan advances its lower bound; a descending index scan
    // starts at the task's upper bound and walks down from there.
    let mut cursor = if desc {
      task.range.end.clone()
    } else {
      task.range.start.clone()
    };
    let mut ramp = PagingRamp::new(req.paging_size, MAX_PAGING_SIZE);
    loop {
      // A page boundary or region split may land in a new region. Ascending
      // scans resolve the region holding the lower bound; a descending scan
      // resolves the region just below its current upper bound.
      let meta = if desc {
        let Some(meta) = self.region_before_async(&cursor, &task.range.start).await? else {
          break;
        };
        meta
      } else {
        self.region_for_async(&cursor).await?
      };
      let region_lower = task.range.start.clone().max(meta.start_key.clone());
      let upper = if desc {
        clamp_region_end(&meta.end_key, &cursor)
      } else {
        clamp_region_end(&meta.end_key, &task.range.end)
      };
      let window = self.window(meta.store_id);
      let at = Instant::now();
      let permit = window
        .acquire_permit(req.budget, at, None)
        .await
        .map_err(KvError::from)?;
      let mut ctx = self.context(
        &meta,
        req.budget,
        at,
        ReadRoute::read(req.read_mode, req.start_ts),
      )?;
      ctx.busy_threshold_ms = req.busy_threshold_ms;
      ctx.not_fill_cache = req.not_fill_cache;
      ctx.request_source = req.request_source.to_string();
      let call = coprocessor::Request {
        context: Some(ctx),
        tp: req.req_type,
        data: req.dag_data.clone(),
        range_li: vec![coprocessor::KeyRange {
          start: if desc {
            region_lower.clone()
          } else {
            cursor.clone()
          },
          end: upper,
        }],
        is_cache_enabled: req.is_cache_enabled,
        cache_if_match_version: req.cache_if_match_version,
        start_ts: req.start_ts,
        schema_ver: 0,
        is_trace_enabled: false,
        paging_size: ramp.size(),
        task_li: Vec::new(),
        connection_id: 0,
        connection_alias: String::new(),
      };
      let (resp, effective_meta) = self
        .retry_copr(
          &meta,
          &call,
          ReadRoute::read(req.read_mode, req.start_ts),
          req.budget,
          at,
        )
        .await?;
      if resp.latest_bucket_version != 0 {
        self
          .transport
          .cache()
          .borrow_mut()
          .set_bucket_version(effective_meta.id, resp.latest_bucket_version);
      }
      if let Some(locked) = resp.locked.as_ref() {
        let lock = LockedKey::from_info(locked);
        self
          .resolve_locked(&lock, req.budget, Instant::now())
          .await?;
        drop(permit);
        continue;
      }
      if !resp.other_error.is_empty() {
        return Err(KvError::Coprocessor("tikv coprocessor failed"));
      }
      out.is_cache_hit |= resp.is_cache_hit;
      out.cache_last_version = out.cache_last_version.max(resp.cache_last_version);
      self.record_usage(
        Some(req.request_source.as_str()),
        resp.exec_details_v2.as_deref(),
      );
      sample_detail(
        out,
        resp.exec_details_v2.as_deref(),
        Some(req.request_source.as_str()),
      );
      if req.req_type == REQ_TYPE_ANALYZE {
        if !resp.data.is_empty() {
          out.raw_li.push(resp.data);
        }
      } else {
        decode_select(&mut out.row_li, &resp.data, &req.out_field_li)?;
      }
      record_window(&window, out.rtt_us);
      drop(permit);
      let has_more_region = !effective_meta.end_key.is_empty()
        && (task.range.end.is_empty() || effective_meta.end_key < task.range.end);
      if desc {
        // TiKV reports the covered prefix; the next page starts at its start.
        let Some(range) = resp
          .range
          .filter(|range| range.start < cursor && ramp.size() != 0)
        else {
          // No page boundary: continue into the previous region when the task
          // spans a split or several regions.
          let lower = effective_meta.start_key.clone();
          if lower.as_slice() > task.range.start.as_slice() && lower.as_slice() < cursor.as_slice()
          {
            cursor = lower;
            continue;
          }
          break;
        };
        if range.start <= region_lower {
          if region_lower.as_slice() <= task.range.start.as_slice() {
            break;
          }
          cursor = region_lower;
          continue;
        }
        cursor = range.start;
        ramp.grow();
        continue;
      }
      match resp.range {
        Some(range)
          if ramp.size() != 0
            && range.end > cursor
            && (task.range.end.is_empty() || range.end < task.range.end) =>
        {
          cursor = range.end;
          // Grow the page size geometrically so a long range converges in
          // `O(log n)` round trips instead of `O(n / min_size)`.
          ramp.grow();
        }
        _ if has_more_region && effective_meta.end_key > cursor => {
          cursor = effective_meta.end_key.clone();
        }
        _ => break,
      }
    }
    Ok(())
  }

  /// Runs exactly one coprocessor page of one region.
  ///
  /// Region errors go through the full retry matrix and a blocking lock is
  /// resolved before the page is replayed, but the cursor never advances past
  /// one page. The covered range is reported through [`CoprBatch::next_range`]
  /// so a stream can continue the same region on demand.
  pub(super) async fn run_single_page(
    &self,
    req: &CoprReq,
    task: &CoprTask,
    out: &mut CoprBatch,
  ) -> KvResult<()> {
    let cursor = task.range.start.clone();
    loop {
      let meta = self.region_for_async(&cursor).await?;
      let region_end = clamp_region_end(&meta.end_key, &task.range.end);
      let window = self.window(meta.store_id);
      let at = Instant::now();
      let permit = window
        .acquire_permit(req.budget, at, None)
        .await
        .map_err(KvError::from)?;
      let mut ctx = self.context(
        &meta,
        req.budget,
        at,
        ReadRoute::read(req.read_mode, req.start_ts),
      )?;
      ctx.busy_threshold_ms = req.busy_threshold_ms;
      ctx.not_fill_cache = req.not_fill_cache;
      ctx.request_source = req.request_source.to_string();
      let call = coprocessor::Request {
        context: Some(ctx),
        tp: req.req_type,
        data: req.dag_data.clone(),
        range_li: vec![coprocessor::KeyRange {
          start: cursor.clone(),
          end: region_end.clone(),
        }],
        is_cache_enabled: req.is_cache_enabled,
        cache_if_match_version: req.cache_if_match_version,
        start_ts: req.start_ts,
        schema_ver: 0,
        is_trace_enabled: false,
        paging_size: req.paging_size,
        task_li: Vec::new(),
        connection_id: 0,
        connection_alias: String::new(),
      };
      let (resp, effective_meta) = self
        .retry_copr(
          &meta,
          &call,
          ReadRoute::read(req.read_mode, req.start_ts),
          req.budget,
          at,
        )
        .await?;
      if resp.latest_bucket_version != 0 {
        self
          .transport
          .cache()
          .borrow_mut()
          .set_bucket_version(effective_meta.id, resp.latest_bucket_version);
      }
      // A split moved the cursor into the right sibling and the cache still
      // points at the stale left half; evict it and route the page again.
      if !effective_meta.contains(&cursor) {
        self
          .transport
          .cache()
          .borrow_mut()
          .invalidate(effective_meta.id);
        drop(permit);
        continue;
      }
      if let Some(locked) = resp.locked.as_ref() {
        let lock = LockedKey::from_info(locked);
        self
          .resolve_locked(&lock, req.budget, Instant::now())
          .await?;
        drop(permit);
        continue;
      }
      if !resp.other_error.is_empty() {
        return Err(KvError::Coprocessor("tikv coprocessor failed"));
      }
      out.is_cache_hit |= resp.is_cache_hit;
      out.cache_last_version = out.cache_last_version.max(resp.cache_last_version);
      self.record_usage(
        Some(req.request_source.as_str()),
        resp.exec_details_v2.as_deref(),
      );
      sample_detail(
        out,
        resp.exec_details_v2.as_deref(),
        Some(req.request_source.as_str()),
      );
      if req.req_type == REQ_TYPE_ANALYZE {
        if !resp.data.is_empty() {
          out.raw_li.push(resp.data);
        }
      } else {
        decode_select(&mut out.row_li, &resp.data, &req.out_field_li)?;
      }
      record_window(&window, out.rtt_us);
      drop(permit);
      let covered = resp.range.filter(|range| range.end > range.start);
      out.next_range = match covered {
        Some(range) if range.end > cursor => Some(range),
        // A split may move the requested key into the right sibling before the
        // page starts; report the region end as the covered prefix so the
        // stream re-routes instead of dropping the remainder.
        _ if effective_meta.end_key > cursor => Some(coprocessor::KeyRange {
          start: cursor,
          end: clamp_region_end(&effective_meta.end_key, &task.range.end),
        }),
        _ => None,
      };
      return Ok(());
    }
  }

  /// Sends store batches grouped per `store_id` with full split recovery.
  pub(super) async fn run_store_batch(&self, req: &CoprReq) -> KvResult<CoprBatch> {
    let mut out = empty_copr_batch(req);
    let cfg = RetryCfg::default();
    let backoff = RetryBackoff::new(cfg);
    let mut remaining_li: Vec<(coprocessor::KeyRange, ReadMode)> = req
      .task_li
      .iter()
      .map(|task| (task.range.clone(), req.read_mode))
      .collect();
    let mut attempt = 0_u32;
    while !remaining_li.is_empty() {
      let mut store_group: StoreBatchMap = HashMap::new();
      for (range, mode) in &remaining_li {
        let missing = self
          .transport
          .cache()
          .borrow()
          .split_range(&range.start, &range.end)
          .is_none();
        if missing {
          self.warm_range_async(&range.start, &range.end).await?;
        }
        let split_opt = self
          .transport
          .cache()
          .borrow()
          .split_range(&range.start, &range.end);
        let piece_li = match split_opt {
          Some(piece_li) if !piece_li.is_empty() => piece_li,
          // The cache still cannot split the range after warming it; walk the
          // remaining interval region by region instead of truncating it.
          _ => self.copr_piece_li(&range.start, &range.end).await?,
        };
        for (meta, start, end) in piece_li {
          // Follower and stale reads must reach a replica, not always the
          // leader store, so group by the peer the read mode selected.
          let peer = meta.select_peer(*mode, attempt as usize).copied();
          let store_id = peer.map_or(meta.store_id, |peer| peer.store_id);
          store_group
            .entry((store_id, mode_tag(*mode)))
            .or_default()
            .push((meta, peer, coprocessor::KeyRange { start, end }, *mode));
        }
      }
      if store_group.is_empty() {
        return Ok(out);
      }
      let mut next_remaining_li: Vec<(coprocessor::KeyRange, ReadMode)> = Vec::new();
      let mut retry_class: Option<RetryClass> = None;
      let mut last_err: Option<KvError> = None;
      let mut store_outcome_li = Vec::with_capacity(store_group.len());
      let make_route = |entry_li: &[StoreBatchEntry]| {
        let mode = entry_li.first().map_or(req.read_mode, |entry| entry.3);
        let mut route = ReadRoute::read(mode, req.start_ts);
        route.is_retry_request = attempt != 0;
        route
      };
      if store_group.len() <= 1 {
        for ((store_id, _), entry_li) in store_group {
          let route = make_route(&entry_li);
          let outcome = self
            .exec_one_store_batch(store_id, entry_li, req, route)
            .await;
          store_outcome_li.push(outcome);
        }
      } else {
        let mut handle_li = Vec::with_capacity(store_group.len());
        let class = copr_class(
          req.req_type,
          req.not_fill_cache,
          req.request_source.as_str(),
        );
        for ((store_id, _), entry_li) in store_group {
          let route = make_route(&entry_li);
          let client = self.clone();
          let req_cloned = req.clone();
          let spawn_entry_li = entry_li.clone();
          match try_spawn_local_in(class.group(), async move {
            client
              .exec_one_store_batch(store_id, spawn_entry_li, &req_cloned, route)
              .await
          }) {
            Ok(handle) => handle_li.push(handle),
            Err(_) => store_outcome_li.push(
              self
                .exec_one_store_batch(store_id, entry_li, req, route)
                .await,
            ),
          }
        }
        for handle in handle_li {
          match handle.await {
            Ok(outcome) => store_outcome_li.push(outcome),
            Err(_) => return Err(KvError::RegionError("store batch task failed")),
          }
        }
      }
      for (store_id, entry_li, result) in store_outcome_li {
        let mode = entry_li.first().map_or(req.read_mode, |entry| entry.3);
        let resp = match result {
          Ok(resp) => resp,
          Err(
            error @ KvError::Grpc(GrpcError::Closed | GrpcError::Unavailable | GrpcError::Io(_)),
          ) => {
            retry_class = Some(RetryClass::TransientIo);
            last_err = Some(error);
            for entry in &entry_li {
              next_remaining_li.push((entry.2.clone(), entry.3));
            }
            continue;
          }
          Err(error) => return Err(error),
        };
        let window = self.window(store_id);
        let mut attempt_usage = AttemptUsage::default();
        // The main request carries task 0; its failure must not discard the
        // responses of the other tasks already executed by the same store.
        let mut main_failed = false;
        if let Some(error) = resp.region_error.as_ref()
          && let Some(first) = entry_li.first()
        {
          let class = classify_region_error(error);
          let mapped = self.region_error(&first.0, error.clone());
          if !class.is_retryable() {
            return Err(mapped);
          }
          retry_class = Some(class);
          last_err = Some(mapped);
          // A follower that has not applied the read timestamp must retry on
          // the leader instead of the same replica.
          let next_mode = if class == RetryClass::DataIsNotReady && mode != ReadMode::Leader {
            ReadMode::Leader
          } else {
            mode
          };
          next_remaining_li.push((first.2.clone(), next_mode));
          main_failed = true;
        }
        if !main_failed {
          if let Some(locked) = resp.locked.as_ref() {
            let lock = LockedKey::from_info(locked);
            self
              .resolve_locked(&lock, req.budget, Instant::now())
              .await?;
            if let Some(first) = entry_li.first() {
              next_remaining_li.push((first.2.clone(), first.3));
            }
            retry_class = Some(retry_class.unwrap_or(RetryClass::ServerIsBusy { backoff_ms: 0 }));
            main_failed = true;
          } else if !resp.other_error.is_empty() {
            return Err(KvError::Coprocessor("tikv store batch failed"));
          } else {
            attempt_usage.accumulate(
              Some(req.request_source.as_str()),
              resp.exec_details_v2.as_deref(),
            );
            sample_rtt(&mut out, resp.exec_details_v2.as_deref());
            out.cache_last_version = out.cache_last_version.max(resp.cache_last_version);
            if req.req_type == REQ_TYPE_ANALYZE {
              if !resp.data.is_empty() {
                out.raw_li.push(resp.data);
              }
            } else {
              decode_select(&mut out.row_li, &resp.data, &req.out_field_li)?;
            }
          }
        }
        if main_failed && resp.batch_response_li.is_empty() {
          attempt_usage.accept(&mut out.usage);
          self.add_usage(attempt_usage.value());
          record_window(&window, out.rtt_us);
          continue;
        }
        for batch_resp in resp.batch_response_li {
          let task_index = usize::try_from(batch_resp.task_id).ok();
          let entry = task_index.and_then(|idx| entry_li.get(idx));
          if let Some(error) = batch_resp.region_error {
            let failing = entry
              .map(|entry| Rc::clone(&entry.0))
              .or_else(|| self.transport.cache().borrow().by_id(batch_resp.task_id))
              .ok_or(KvError::RegionError("region batch miss"))?;
            let class = classify_region_error(&error);
            let mapped = self.region_error(&failing, error);
            if !class.is_retryable() {
              return Err(mapped);
            }
            retry_class = Some(class);
            last_err = Some(mapped);
            if let Some(entry) = entry {
              let next_mode = if class == RetryClass::DataIsNotReady && entry.3 != ReadMode::Leader
              {
                ReadMode::Leader
              } else {
                entry.3
              };
              next_remaining_li.push((entry.2.clone(), next_mode));
            }
            continue;
          }
          if let Some(locked) = batch_resp.locked.as_ref() {
            let lock = LockedKey::from_info(locked);
            self
              .resolve_locked(&lock, req.budget, Instant::now())
              .await?;
            retry_class = Some(retry_class.unwrap_or(RetryClass::ServerIsBusy { backoff_ms: 0 }));
            if let Some(entry) = entry {
              next_remaining_li.push((entry.2.clone(), entry.3));
            }
            continue;
          }
          if !batch_resp.other_error.is_empty() {
            return Err(KvError::Coprocessor("tikv store batch task failed"));
          }
          let detail = batch_resp.exec_details_v2.as_deref();
          attempt_usage.accumulate(Some(req.request_source.as_str()), detail);
          sample_rtt(&mut out, detail);
          if req.req_type == REQ_TYPE_ANALYZE {
            if !batch_resp.data.is_empty() {
              out.raw_li.push(batch_resp.data);
            }
          } else {
            decode_select(&mut out.row_li, &batch_resp.data, &req.out_field_li)?;
          }
        }
        attempt_usage.accept(&mut out.usage);
        self.add_usage(attempt_usage.value());
        record_window(&window, out.rtt_us);
      }
      if next_remaining_li.is_empty() {
        return Ok(out);
      }
      attempt = attempt.saturating_add(1);
      if attempt >= cfg.max_attempt {
        return Err(last_err.unwrap_or(KvError::RegionError("tikv store batch retry exhausted")));
      }
      let class = retry_class.unwrap_or(RetryClass::ServerIsBusy { backoff_ms: 0 });
      if let Some(delay) = backoff.delay(class, attempt, req.budget.remaining_dur(Instant::now())) {
        sleep(delay).await;
      } else if let Some(err) = last_err {
        return Err(err);
      }
      remaining_li = next_remaining_li;
    }
    Ok(out)
  }

  /// Executes one per-store batch request over the store pool with eviction on close.
  ///
  /// Task 0 travels in the main request (`context` + `range_li`) and tasks
  /// `1..N` in `task_li`, matching the TiDB wire shape; an empty main range
  /// would make TiKV acquire a redundant snapshot and run an empty DAG.
  pub(super) async fn exec_one_store_batch(
    &self,
    store_id: u64,
    entry_li: Vec<StoreBatchEntry>,
    req: &CoprReq,
    route: ReadRoute,
  ) -> (u64, Vec<StoreBatchEntry>, KvResult<coprocessor::Response>) {
    let Some((head_meta, head_peer, head_range, _)) = entry_li.first() else {
      return (store_id, entry_li, Ok(coprocessor::Response::default()));
    };
    let task_li: Vec<coprocessor::StoreBatchTask> = entry_li
      .iter()
      .enumerate()
      .skip(1)
      .map(
        |(index, (task_meta, peer, range, _))| coprocessor::StoreBatchTask {
          region_id: task_meta.id,
          region_epoch: Some(task_meta.epoch),
          peer: *peer,
          range_li: vec![range.clone()],
          task_id: u64::try_from(index).unwrap_or(u64::MAX),
        },
      )
      .collect();
    let window = self.window(store_id);
    let at = Instant::now();
    let _permit = match window.acquire_permit(req.budget, at, None).await {
      Ok(permit) => permit,
      Err(err) => return (store_id, entry_li, Err(KvError::from(err))),
    };
    let mut ctx = match self.context(head_meta, req.budget, at, route) {
      Ok(ctx) => ctx,
      Err(err) => return (store_id, entry_li, Err(err)),
    };
    ctx.busy_threshold_ms = req.busy_threshold_ms;
    ctx.not_fill_cache = req.not_fill_cache;
    ctx.request_source = req.request_source.to_string();
    if let Some(peer) = head_peer {
      ctx.peer = Some(*peer);
    }
    let request = coprocessor::Request {
      context: Some(ctx),
      tp: req.req_type,
      data: req.dag_data.clone(),
      range_li: vec![head_range.clone()],
      is_cache_enabled: req.is_cache_enabled,
      cache_if_match_version: req.cache_if_match_version,
      start_ts: req.start_ts,
      schema_ver: 0,
      is_trace_enabled: false,
      paging_size: 0,
      task_li,
      connection_id: 0,
      connection_alias: String::new(),
    };
    let conn = match self.transport.store_conn(store_id).await {
      Ok(conn) => conn,
      Err(err) => return (store_id, entry_li, Err(err)),
    };
    let result = match conn
      .channel
      .unary(path::tikv::COPROCESSOR, &request, req.budget, at)
      .await
    {
      Ok(resp) => Ok(resp),
      Err(error) => {
        if is_conn_gone(&error) {
          self.transport.evict_store(store_id);
        }
        Err(error.into())
      }
    };
    (store_id, entry_li, result)
  }
}

/// Copies RTT and usage counters from one response.
fn sample_detail(
  out: &mut CoprBatch,
  detail: Option<&kvrpcpb::ExecDetailsV2>,
  request_source: Option<&str>,
) {
  let Some(detail) = detail else {
    return;
  };
  out.usage.accumulate(request_source, Some(detail));
  sample_rtt(out, Some(detail));
}

/// Copies only the RTT hint, leaving usage to a caller-managed accumulator.
fn sample_rtt(out: &mut CoprBatch, detail: Option<&kvrpcpb::ExecDetailsV2>) {
  let Some(time) = detail.and_then(|detail| detail.time_detail_v2.as_ref()) else {
    return;
  };
  out.rtt_us = out.rtt_us.max(time.total_rpc_wall_time_ns / 1_000);
}

/// Applies one RTT sample from the response details.
///
/// Slow-node backoff is driven by `BatchCmdMux` health feedback alone, so the
/// coprocessor path never replays a cached slow score into the window.
fn record_window(window: &AdaptiveWindow, rtt_us: u64) {
  window.record_feedback(None, 1, rtt_us);
}
