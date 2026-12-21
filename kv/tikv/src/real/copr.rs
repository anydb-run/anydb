//! Coprocessor dispatch and paging.

use core::cmp::Ordering;
use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_kv_proto::{coprocessor, kvrpcpb};
use hio::try_spawn_local_in;

use super::{
  TiKvClient, clamp_region_end,
  copr_retry::{CoprCallCtx, covers_upper},
  empty_copr_batch,
  read::{record_window, response_rtt, sample_detail},
  retry_mode::RequestRound,
  route::ReadRoute,
  support::{decode_copr_payload, drain_ready_slot_li},
};
use crate::{
  backend::{CoprReq, CoprTask, boxed_fut},
  copr::{CoprBatch, CoprCacheProbe, CoprCacheStat, MAX_PAGING_SIZE, PagingRamp},
  error::{KvError, KvResult, LockedKey},
  join::JoinGuard,
  lock::ResolvedLockCache,
  sched::copr_class,
};

/// Builds the label and cache hints carried across every coprocessor retry.
fn coprocessor_hint(req: &CoprReq) -> kvrpcpb::Context {
  kvrpcpb::Context {
    busy_threshold_ms: req.busy_threshold_ms,
    not_fill_cache: req.not_fill_cache,
    request_source: req.request_source.to_string(),
    txn_protocol_version: kvrpcpb::TxnProtocolVersion::SharedLock as u32,
    ..kvrpcpb::Context::default()
  }
}

/// Compares two exclusive upper bounds in descending scan order, treating empty as `+inf`.
fn cmp_end_desc(left: &[u8], right: &[u8]) -> Ordering {
  match (left.is_empty(), right.is_empty()) {
    (true, true) => Ordering::Equal,
    (true, false) => Ordering::Less,
    (false, true) => Ordering::Greater,
    (false, false) => right.cmp(left),
  }
}

/// Region tasks ordered in the plan's scan direction.
///
/// Ascending scans sort from the lowest start key upward; descending scans
/// sort from the highest start key downward so per-region ordered delivery
/// preserves the plan's key order.
fn ordered_task_li(req: &CoprReq, desc: bool) -> Vec<&CoprTask> {
  let mut task_li: Vec<&CoprTask> = req.task_li.iter().collect();
  if desc {
    task_li.sort_unstable_by(|left, right| {
      right
        .range
        .start
        .cmp(&left.range.start)
        .then_with(|| cmp_end_desc(&left.range.end, &right.range.end))
    });
  } else {
    task_li.sort_unstable_by(|left, right| left.range.start.cmp(&right.range.start));
  }
  task_li
}

impl TiKvClient {
  /// Prepares one TiKV coprocessor request for the client cache protocol.
  pub(super) async fn prepare_copr_cache_async(
    &self,
    req: &mut coprocessor::Request,
    region_id: u64,
  ) -> CoprCacheProbe {
    match self.copr_cache.as_ref() {
      Some(cache) => cache.prepare_async(req, region_id).await,
      None => {
        if req.is_cache_enabled {
          req.is_cache_enabled = false;
          req.cache_if_match_version = 0;
        }
        CoprCacheProbe::inactive()
      }
    }
  }

  /// Applies the client cache reply and stores fresh admitted responses.
  pub(super) async fn finish_copr_cache_async(
    &self,
    probe: &CoprCacheProbe,
    region_id: u64,
    resp: &mut coprocessor::Response,
  ) -> KvResult<CoprCacheStat> {
    match self.copr_cache.as_ref() {
      Some(cache) => cache.finish_async(probe, region_id, resp).await,
      None => Ok(CoprCacheStat::default()),
    }
  }

  pub(super) async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    // Share one immutable request across every region/store task.
    let req = Rc::new(req);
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
    let task_li = ordered_task_li(&req, req.desc);
    if task_li.len() <= 1 {
      let mut out = empty_copr_batch(&req);
      if let Some(task) = task_li.first() {
        self.run_single_task(&req, task, &mut out).await?;
      }
      return Ok(out);
    }
    // Single-store non-paged requests (both ascending and descending) coalesce into `StoreBatchTask`.
    if !req.single_region
      && !req.is_cache_enabled
      && req.paging_size == 0
      && let Some(first_store) = task_li.first().map(|task| task.store_id)
      && task_li.iter().all(|task| task.store_id == first_store)
    {
      let batch_li: Rc<[CoprTask]> = task_li.into_iter().cloned().collect();
      return boxed_fut(|| self.run_store_batch(req, batch_li)).await;
    }
    boxed_fut(|| self.run_ordered_region_task_li(Rc::clone(&req), &task_li)).await
  }

  /// Joins one completed region task and drains any contiguous ready prefix.
  async fn join_region_slot(
    handle_li: &mut JoinGuard<KvResult<(usize, CoprBatch)>>,
    slot_li: &mut [Option<CoprBatch>],
    out: &mut CoprBatch,
    next_emit: &mut usize,
  ) -> KvResult<bool> {
    let Some(joined) = handle_li.join_next().await else {
      return Ok(false);
    };
    let (idx, batch) = match joined {
      Ok(result) => result?,
      Err(_) => {
        return Err(KvError::RegionError("coprocessor region task failed"));
      }
    };
    if let Some(slot) = slot_li.get_mut(idx) {
      *slot = Some(batch);
    }
    drain_ready_slot_li(out, slot_li, next_emit)?;
    Ok(true)
  }

  /// Fetches region tasks through a bounded window and merges results in scan order.
  async fn run_ordered_region_task_li(
    &self,
    req: Rc<CoprReq>,
    task_li: &[&CoprTask],
  ) -> KvResult<CoprBatch> {
    let class = copr_class(
      req.req_type,
      req.not_fill_cache,
      req.request_source.as_str(),
    );
    let max_inflight = self.fanout_cfg.max_inflight.max(1);
    let mut handle_li = JoinGuard::new();
    let mut inflight_cnt = 0_usize;
    let mut slot_li: Vec<Option<CoprBatch>> = vec![None; task_li.len()];
    let mut out = empty_copr_batch(&req);
    let mut next_emit = 0_usize;
    for (idx, &task) in task_li.iter().enumerate() {
      // Bound concurrent region tasks to `FanoutCfg` so cache fallback or
      // multi-store scans never spawn hundreds of tasks on one core.
      while inflight_cnt >= max_inflight {
        if !Self::join_region_slot(&mut handle_li, &mut slot_li, &mut out, &mut next_emit).await? {
          inflight_cnt = 0;
          break;
        }
        inflight_cnt = inflight_cnt.saturating_sub(1);
      }
      let client = self.clone();
      let req_cloned = Rc::clone(&req);
      let task_cloned = task.clone();
      match try_spawn_local_in(class.group(), async move {
        let mut batch = empty_copr_batch(&req_cloned);
        client
          .run_single_task(&req_cloned, &task_cloned, &mut batch)
          .await?;
        Ok::<_, KvError>((idx, batch))
      }) {
        Ok(handle) => {
          handle_li.push(handle);
          inflight_cnt = inflight_cnt.saturating_add(1);
        }
        // No local executor: run this region synchronously and keep its slot order.
        Err(_) => {
          let mut batch = empty_copr_batch(&req);
          self.run_single_task(&req, task, &mut batch).await?;
          if let Some(slot) = slot_li.get_mut(idx) {
            *slot = Some(batch);
          }
          drain_ready_slot_li(&mut out, &mut slot_li, &mut next_emit)?;
        }
      }
    }
    while Self::join_region_slot(&mut handle_li, &mut slot_li, &mut out, &mut next_emit).await? {}
    drain_ready_slot_li(&mut out, &mut slot_li, &mut next_emit)?;
    Ok(out)
  }

  /// Runs one single-region coprocessor task with paging.
  pub(super) async fn run_single_task(
    &self,
    req: &CoprReq,
    task: &CoprTask,
    out: &mut CoprBatch,
  ) -> KvResult<()> {
    boxed_fut(|| self.run_single_task_inner(req, task, out)).await
  }

  async fn run_single_task_inner(
    &self,
    req: &CoprReq,
    task: &CoprTask,
    out: &mut CoprBatch,
  ) -> KvResult<()> {
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let desc = req.desc;
    // An ascending scan advances its lower bound; a descending index scan
    // starts at the task's upper bound and walks down from there.
    let mut cursor = if desc {
      task.range.end.clone()
    } else {
      task.range.start.clone()
    };
    if desc && cursor <= task.range.start {
      return Ok(());
    }
    let mut ramp = PagingRamp::new(req.paging_size, MAX_PAGING_SIZE);
    let mut round = RequestRound::new(req.budget, self.abort());
    loop {
      if desc && cursor <= task.range.start {
        break;
      }
      // A page boundary or region split may land in a new region. Ascending
      // scans resolve the region holding the lower bound; a descending scan
      // resolves the region just below its current upper bound.
      let meta = if desc {
        self
          .region_before_async_with(&cursor, &task.range.start, req.budget)
          .await?
      } else {
        self.region_for_async_with(&cursor, req.budget).await?
      };
      let region_lower = task.range.start.clone().max(meta.start_key.clone());
      let upper = if desc {
        // Route metadata may cross the keyspace bounds; the read itself stays
        // clipped to the requested range.
        cursor.clone()
      } else {
        clamp_region_end(&meta.end_key, &task.range.end)
      };
      let window = self.window(meta.store_id);
      let at = Instant::now();
      let permit = window
        .acquire_permit(req.budget, at, None)
        .await
        .map_err(KvError::from)?;
      // `retry_copr` rebuilds the routing context on every attempt; only the
      // caller's label and cache hints travel in the request.
      let call = coprocessor::Request {
        context: Some(coprocessor_hint(req)),
        tp: req.req_type,
        data: req.wire_dag_body(),
        range_li: vec![coprocessor::KeyRange {
          start: if desc {
            region_lower.clone()
          } else {
            cursor.clone()
          },
          end: upper.clone(),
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
      let (resp, effective_meta, cache_stat) = self
        .retry_copr(
          &meta,
          &call,
          ReadRoute::read(req.read_mode, req.start_ts),
          desc,
          CoprCallCtx {
            budget: req.budget,
            lock_cache: &lock_cache,
          },
        )
        .await?;
      // Clamp progress to the range that was actually sent to TiKV. A region
      // merge widens `effective_meta` beyond the stale cached range, and
      // following the merged boundary would silently skip the expanded part.
      let sent_start = region_lower.clone().max(effective_meta.start_key.clone());
      let sent_end = clamp_region_end(&effective_meta.end_key, &upper);
      // Verify the returned region still covers the requested boundary before
      // any response is merged. A descending scan follows the upper bound; an
      // ascending scan follows its lower bound. Using `contains` for a
      // descending scan would reject a valid right sibling and spin forever.
      let covered = if desc {
        covers_upper(&effective_meta, &upper)
      } else {
        effective_meta.contains(&cursor)
      };
      if !covered {
        self
          .transport
          .cache()
          .borrow_mut()
          .invalidate(effective_meta.id);
        drop(permit);
        if !round.advance() {
          return Err(KvError::RegionError("region coverage did not converge"));
        }
        round.pause().await?;
        continue;
      }
      if resp.latest_bucket_version != 0 {
        self
          .transport
          .cache()
          .borrow_mut()
          .advance_bucket_version(effective_meta.id, resp.latest_bucket_version);
      }
      if let Some(locked) = resp.locked.as_ref() {
        let lock = LockedKey::from_info(locked);
        self
          .resolve_locked(&lock_cache, &lock, req.budget, Instant::now())
          .await?;
        drop(permit);
        if !round.advance() {
          return Err(KvError::KeyLocked(Box::new(lock)));
        }
        round.pause().await?;
        continue;
      }
      if !resp.other_error.is_empty() {
        return Err(KvError::Coprocessor("tikv coprocessor failed"));
      }
      out.is_cache_hit |= resp.is_cache_hit;
      out.cache_last_version = out.cache_last_version.max(resp.cache_last_version);
      out.cache_stat.add(cache_stat);
      let source = Some(req.request_source.as_str());
      let detail = resp.exec_detail_v2.as_deref();
      self.record_usage(source, detail);
      self.record_extra_read_rows(source, detail, cache_stat.keys_read, 0);
      sample_detail(out, detail, source);
      if cache_stat.keys_read > 0 {
        out.usage.add_read_rows(cache_stat.keys_read);
        out.usage.processed_key_cnt = out
          .usage
          .processed_key_cnt
          .saturating_add(cache_stat.keys_read);
      }
      decode_copr_payload(req, out, resp.data)?;
      // Report this RPC's own latency; the cumulative maximum of earlier pages
      // would keep replaying one slow sample into the window.
      record_window(&window, response_rtt(resp.exec_detail_v2.as_deref()));
      drop(permit);
      if desc {
        // TiKV reports the covered prefix; the next page starts at its start.
        let Some(range) = resp
          .range
          .filter(|range| range.start < cursor && ramp.size() != 0)
        else {
          // No page boundary: continue into the previous region when the task
          // spans a split or several regions.
          let lower = sent_start;
          if lower.as_slice() > task.range.start.as_slice() && lower.as_slice() < cursor.as_slice()
          {
            cursor = lower;
            round = RequestRound::new(req.budget, self.abort());
            continue;
          }
          break;
        };
        let range_start = range.start.max(sent_start.clone());
        if range_start <= sent_start {
          if sent_start.as_slice() <= task.range.start.as_slice() {
            break;
          }
          cursor = sent_start;
          round = RequestRound::new(req.budget, self.abort());
          continue;
        }
        cursor = range_start;
        round = RequestRound::new(req.budget, self.abort());
        ramp.grow();
        continue;
      }
      let page_end = resp
        .range
        .filter(|range| ramp.size() != 0 && range.end > cursor)
        .map(|range| range.end.min(sent_end.clone()))
        .filter(|end| {
          end.as_slice() > cursor.as_slice()
            && (task.range.end.is_empty() || end.as_slice() < task.range.end.as_slice())
        });
      match page_end {
        Some(end) => {
          cursor = end;
          round = RequestRound::new(req.budget, self.abort());
          // Grow the page size geometrically so a long range converges in
          // `O(log n)` round trips instead of `O(n / min_size)`.
          ramp.grow();
        }
        _ if sent_end > cursor && (task.range.end.is_empty() || sent_end < task.range.end) => {
          cursor = sent_end;
          round = RequestRound::new(req.budget, self.abort());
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
    boxed_fut(|| self.run_single_page_inner(req, task, out)).await
  }

  async fn run_single_page_inner(
    &self,
    req: &CoprReq,
    task: &CoprTask,
    out: &mut CoprBatch,
  ) -> KvResult<()> {
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let desc = req.desc;
    // An ascending page resumes from the task's lower bound; a descending page
    // starts at its exclusive upper bound and walks down one region at a time.
    let cursor = if desc {
      task.range.end.clone()
    } else {
      task.range.start.clone()
    };
    if desc && cursor <= task.range.start {
      return Ok(());
    }
    let mut round = RequestRound::new(req.budget, self.abort());
    loop {
      let meta = if desc {
        self
          .region_before_async_with(&cursor, &task.range.start, req.budget)
          .await?
      } else {
        self.region_for_async_with(&cursor, req.budget).await?
      };
      let region_lower = if desc {
        task.range.start.clone().max(meta.start_key.clone())
      } else {
        cursor.clone()
      };
      let region_end = if desc {
        // Route metadata may cross the keyspace bounds; the read itself stays
        // clipped to the requested range.
        cursor.clone()
      } else {
        clamp_region_end(&meta.end_key, &task.range.end)
      };
      if region_end <= region_lower {
        return Err(KvError::RegionError(
          "descending coprocessor region does not cover upper bound",
        ));
      }
      let window = self.window(meta.store_id);
      let at = Instant::now();
      let permit = window
        .acquire_permit(req.budget, at, None)
        .await
        .map_err(KvError::from)?;
      // `retry_copr` rebuilds the routing context on every attempt; only the
      // caller's label and cache hints travel in the request.
      let call = coprocessor::Request {
        context: Some(coprocessor_hint(req)),
        tp: req.req_type,
        data: req.wire_dag_body(),
        range_li: vec![coprocessor::KeyRange {
          start: region_lower.clone(),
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
      let (resp, effective_meta, cache_stat) = self
        .retry_copr(
          &meta,
          &call,
          ReadRoute::read(req.read_mode, req.start_ts),
          desc,
          CoprCallCtx {
            budget: req.budget,
            lock_cache: &lock_cache,
          },
        )
        .await?;
      let sent_start = region_lower.clone().max(effective_meta.start_key.clone());
      let sent_end = clamp_region_end(&effective_meta.end_key, &region_end);
      // Validate coverage before touching the output or decoding rows. A split
      // can move the requested boundary into the right sibling while the cache
      // still points at the stale left half; evict it and route the page again.
      // A descending page follows the upper boundary, so `contains` on the
      // lower bound would reject a valid right sibling and loop forever.
      let covered = if desc {
        covers_upper(&effective_meta, &region_end)
      } else {
        effective_meta.contains(&region_lower)
      };
      if !covered {
        self
          .transport
          .cache()
          .borrow_mut()
          .invalidate(effective_meta.id);
        drop(permit);
        if !round.advance() {
          return Err(KvError::RegionError("region coverage did not converge"));
        }
        round.pause().await?;
        continue;
      }
      if resp.latest_bucket_version != 0 {
        self
          .transport
          .cache()
          .borrow_mut()
          .advance_bucket_version(effective_meta.id, resp.latest_bucket_version);
      }
      if let Some(locked) = resp.locked.as_ref() {
        let lock = LockedKey::from_info(locked);
        self
          .resolve_locked(&lock_cache, &lock, req.budget, Instant::now())
          .await?;
        drop(permit);
        if !round.advance() {
          return Err(KvError::KeyLocked(Box::new(lock)));
        }
        round.pause().await?;
        continue;
      }
      if !resp.other_error.is_empty() {
        return Err(KvError::Coprocessor("tikv coprocessor failed"));
      }
      out.is_cache_hit |= resp.is_cache_hit;
      out.cache_last_version = out.cache_last_version.max(resp.cache_last_version);
      out.cache_stat.add(cache_stat);
      let source = Some(req.request_source.as_str());
      let detail = resp.exec_detail_v2.as_deref();
      self.record_usage(source, detail);
      self.record_extra_read_rows(source, detail, cache_stat.keys_read, 0);
      sample_detail(out, detail, source);
      if cache_stat.keys_read > 0 {
        out.usage.add_read_rows(cache_stat.keys_read);
        out.usage.processed_key_cnt = out
          .usage
          .processed_key_cnt
          .saturating_add(cache_stat.keys_read);
      }
      decode_copr_payload(req, out, resp.data)?;
      record_window(&window, response_rtt(detail));
      drop(permit);
      if desc {
        // The stream resumes from the lowest key this page covered.
        let next_upper = match resp.range.filter(|range| range.end > range.start) {
          Some(range) if range.start.as_slice() < cursor.as_slice() => range.start.max(sent_start),
          _ => sent_start,
        };
        out.next_range =
          (next_upper.as_slice() < cursor.as_slice()).then(|| coprocessor::KeyRange {
            start: next_upper,
            end: cursor.clone(),
          });
        return Ok(());
      }
      let covered = resp.range.filter(|range| range.end > range.start);
      out.next_range = match covered {
        Some(range) if range.end > cursor => {
          let end = range.end.min(sent_end.clone());
          (end > cursor).then_some(coprocessor::KeyRange {
            start: range.start,
            end,
          })
        }
        // A split may move the requested key into the right sibling before the
        // page starts; report the region end as the covered prefix so the
        // stream re-routes instead of dropping the remainder.
        _ if sent_end > cursor => Some(coprocessor::KeyRange {
          start: cursor,
          end: sent_end,
        }),
        _ => None,
      };
      return Ok(());
    }
  }
}
