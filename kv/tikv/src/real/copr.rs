//! Coprocessor dispatch and paging.

use std::time::Instant;

use anydb_kv_proto::coprocessor;
use hio::try_spawn_local_in;
use ihash::{HashMap, HashMapExt};

use super::{
  TiKvClient, clamp_region_end, empty_copr_batch, merge_copr_batch,
  read::{record_window, response_rtt, sample_detail},
  route::ReadRoute,
};
use crate::{
  backend::{CoprReq, CoprTask},
  copr::{CoprBatch, MAX_PAGING_SIZE, PagingRamp, REQ_TYPE_ANALYZE, decode_select},
  error::{KvError, KvResult, LockedKey},
  join::JoinGuard,
  sched::copr_class,
};

/// Region tasks ordered in the plan's scan direction.
///
/// An ascending dispatch already carries tasks in range order. A descending
/// index scan must start from the highest region so merging the batches keeps
/// the rows in descending order.
fn ordered_task_li(req: &CoprReq, desc: bool) -> Vec<&CoprTask> {
  let mut task_li: Vec<&CoprTask> = req.task_li.iter().collect();
  if desc {
    task_li.sort_unstable_by(|left, right| right.range.start.cmp(&left.range.start));
  }
  task_li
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
    let desc = req.plan.root.is_desc_index_scan();
    let batch = !req.single_region && req.task_li.len() > 1;
    if batch && req.paging_size > 0 {
      // Paged tasks must stay single-region: TiKV cannot page a batch task.
      // Each region runs its own paging loop, and every page acquires an
      // `AdaptiveWindow` permit of its store.
      let mut out = empty_copr_batch(&req);
      if desc {
        // A descending index scan must merge regions from the highest key
        // downward; concurrent completion order would scramble the rows.
        for task in ordered_task_li(&req, true) {
          self.run_single_task(&req, task, &mut out).await?;
        }
        return Ok(out);
      }
      let class = copr_class(
        req.req_type,
        req.not_fill_cache,
        req.request_source.as_str(),
      );
      let mut handle_li = JoinGuard::new();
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
      // A failed region returns immediately and aborts the sibling tasks.
      while let Some(handle) = handle_li.next_handle() {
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
      if desc {
        // Keep the merged rows in descending region order by running the tasks
        // sequentially from the highest start key downward.
        let mut out = empty_copr_batch(&req);
        for task in ordered_task_li(&req, true) {
          self.run_single_task(&req, task, &mut out).await?;
        }
        return Ok(out);
      }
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
      let mut handle_li = JoinGuard::new();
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
      while let Some(handle) = handle_li.next_handle() {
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
    for task in ordered_task_li(&req, desc) {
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
      let (resp, effective_meta) = self
        .retry_copr(
          &meta,
          &call,
          ReadRoute::read(req.read_mode, req.start_ts),
          desc,
          req.budget,
        )
        .await?;
      // Verify the returned region still covers the requested boundary before
      // any response is merged. A descending scan follows the upper bound; an
      // ascending scan follows its lower bound. Using `contains` for a
      // descending scan would reject a valid right sibling and spin forever.
      let covered = if desc {
        effective_meta.start_key.as_slice() < upper.as_slice()
          && (effective_meta.end_key.is_empty()
            || effective_meta.end_key.as_slice() >= upper.as_slice())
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
        continue;
      }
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
        resp.exec_detail_v2.as_deref(),
      );
      sample_detail(
        out,
        resp.exec_detail_v2.as_deref(),
        Some(req.request_source.as_str()),
      );
      if req.req_type == REQ_TYPE_ANALYZE {
        if !resp.data.is_empty() {
          out.raw_li.push(resp.data);
        }
      } else {
        decode_select(&mut out.row_li, &resp.data, &req.out_field_li)?;
      }
      // Report this RPC's own latency; the cumulative maximum of earlier pages
      // would keep replaying one slow sample into the window.
      record_window(&window, response_rtt(resp.exec_detail_v2.as_deref()));
      drop(permit);
      let has_more_region = !effective_meta.end_key.is_empty()
        && (task.range.end.is_empty() || effective_meta.end_key < task.range.end);
      if desc {
        // A split shrinks the served region below the requested upper bound;
        // the right half `[effective_meta.end_key, upper)` was not scanned and
        // must be consumed before descending below the left half.
        if !effective_meta.end_key.is_empty()
          && effective_meta.end_key.as_slice() < upper.as_slice()
        {
          cursor = upper.clone();
          continue;
        }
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
    let desc = req.plan.root.is_desc_index_scan();
    // An ascending page resumes from the task's lower bound; a descending page
    // starts at its exclusive upper bound and walks down one region at a time.
    let cursor = if desc {
      task.range.end.clone()
    } else {
      task.range.start.clone()
    };
    loop {
      let meta = if desc {
        let Some(meta) = self.region_before_async(&cursor, &task.range.start).await? else {
          return Ok(());
        };
        meta
      } else {
        self.region_for_async(&cursor).await?
      };
      let region_lower = if desc {
        task.range.start.clone().max(meta.start_key.clone())
      } else {
        cursor.clone()
      };
      let region_end = if desc {
        clamp_region_end(&meta.end_key, &cursor)
      } else {
        clamp_region_end(&meta.end_key, &task.range.end)
      };
      if region_end <= region_lower {
        return Ok(());
      }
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
      let (resp, effective_meta) = self
        .retry_copr(
          &meta,
          &call,
          ReadRoute::read(req.read_mode, req.start_ts),
          desc,
          req.budget,
        )
        .await?;
      // Validate coverage before touching the output or decoding rows. A split
      // can move the requested boundary into the right sibling while the cache
      // still points at the stale left half; evict it and route the page again.
      // A descending page follows the upper boundary, so `contains` on the
      // lower bound would reject a valid right sibling and loop forever.
      let covered = if desc {
        effective_meta.start_key.as_slice() < region_end.as_slice()
          && (effective_meta.end_key.is_empty()
            || effective_meta.end_key.as_slice() >= region_end.as_slice())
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
        continue;
      }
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
      let detail = resp.exec_detail_v2.as_deref();
      self.record_usage(Some(req.request_source.as_str()), detail);
      sample_detail(out, detail, Some(req.request_source.as_str()));
      if req.req_type == REQ_TYPE_ANALYZE {
        if !resp.data.is_empty() {
          out.raw_li.push(resp.data);
        }
      } else {
        decode_select(&mut out.row_li, &resp.data, &req.out_field_li)?;
      }
      record_window(&window, response_rtt(detail));
      drop(permit);
      if desc {
        // A split shrank the served region below the page's upper bound; the
        // right remainder must be re-routed before descending further.
        if !effective_meta.end_key.is_empty()
          && effective_meta.end_key.as_slice() < cursor.as_slice()
        {
          out.next_range = Some(coprocessor::KeyRange {
            start: cursor.clone(),
            end: cursor.clone(),
          });
          return Ok(());
        }
        // The stream resumes from the lowest key this page covered.
        let next_upper = match resp.range.filter(|range| range.end > range.start) {
          Some(range) if range.start.as_slice() < cursor.as_slice() => range.start,
          _ => effective_meta
            .start_key
            .clone()
            .max(task.range.start.clone()),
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
}
