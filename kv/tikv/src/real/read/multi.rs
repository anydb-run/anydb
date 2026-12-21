//! Batched multi-range scans.

use std::{cell::RefCell, mem::take, rc::Rc, time::Instant};

use anydb_base::next_key;
use anydb_grpc::sched::OLTP_GROUP;
use anydb_kv_proto::{kvrpcpb, tikvpb};
use hio::try_spawn_local_in;
use ihash::{HashMap, HashMapExt};

use super::{
  super::{
    TiKvClient, clamp_region_end,
    route::{ReadRoute, pick_scan},
    support::select_stale_peer_pair,
  },
  budget::{PairProj, SCAN_REQ_BYTE_MAX, ScanProjection, scan_req_limit},
};
use crate::{
  backend::{PairLi, ScanReq},
  error::{KvError, KvResult},
  join::JoinGuard,
  lock::ResolvedLockCache,
  region::RegionMeta,
};

/// Largest number of scan commands one store batch carries.
const SCAN_MULTI_CMD_MAX: usize = 64;
/// Largest number of store batches in flight for one multi-range scan.
const SCAN_MULTI_BATCH_CONCURRENCY: usize = 16;

/// Mutable progress of one range inside a multi-range scan.
struct MultiScanState {
  /// Physical cursor of the next unscanned key.
  cursor: Vec<u8>,
  /// Exclusive physical end of the logical range.
  physical_end: Vec<u8>,
  /// Logical rows collected so far.
  out: PairLi,
  /// Per-range row cap.
  limit: u32,
  /// Whether this range no longer needs a request.
  done: bool,
}

/// One range slice prepared for a store batch.
#[derive(Clone)]
struct MultiScanTask {
  /// Position of the range in the caller's input list.
  range_idx: usize,
  /// Region serving the slice.
  meta: Rc<RegionMeta>,
  /// Exclusive physical end of the slice inside the region.
  region_end: Vec<u8>,
  /// Row limit issued to the server for this slice.
  issued_limit: u32,
}

/// One prepared scan command paired with its range metadata.
type ScanEntry = (MultiScanTask, tikvpb::batch_req::Cmd);

/// Prepared scan commands grouped by target store.
type ScanBatchMap = HashMap<u64, Vec<ScanEntry>>;

impl TiKvClient {
  /// Scans several ranges at one snapshot with per-store batched requests.
  ///
  /// Ranges of the same store share one bounded `BatchCommands` round trip.
  /// A range that hits a region or lock error is retried by the ordinary scan
  /// path from its own cursor, so completed ranges keep their results.
  pub(in super::super) async fn scan_multi(&self, req_li: Vec<ScanReq>) -> KvResult<Vec<PairLi>> {
    let base = match req_li.as_slice() {
      [] => return Ok(Vec::new()),
      [req] => return Ok(vec![self.scan_mode::<PairProj>(req, req.mode).await?]),
      [first, ..] => first,
    };
    let mixed = req_li.iter().any(|req| {
      req.ts != base.ts
        || req.mode != base.mode
        || req.busy_threshold_ms != base.busy_threshold_ms
        || req.not_fill_cache != base.not_fill_cache
        || req.request_source.as_str() != base.request_source.as_str()
    });
    if mixed {
      let mut out_li = Vec::with_capacity(req_li.len());
      for req in &req_li {
        out_li.push(self.scan_mode::<PairProj>(req, req.mode).await?);
      }
      return Ok(out_li);
    }
    let ts = base.ts;
    let mode = base.mode;
    let busy_threshold_ms = base.busy_threshold_ms;
    let not_fill_cache = base.not_fill_cache;
    let source = base.request_source.clone();
    let budget = base.budget;
    let mut state_li = Vec::with_capacity(req_li.len());
    for req in &req_li {
      let packed = self.keyspace.pack_range(&req.begin, &req.end);
      let done = packed.start >= packed.end || req.limit == 0;
      state_li.push(MultiScanState {
        cursor: if done {
          packed.end.clone()
        } else {
          packed.start
        },
        physical_end: packed.end,
        out: Vec::new(),
        limit: req.limit,
        done,
      });
    }
    let mut err_li: Vec<Option<KvError>> = (0..req_li.len()).map(|_| None).collect();
    loop {
      if state_li.iter().all(|state| state.done) {
        break;
      }
      let lock_cache = RefCell::new(ResolvedLockCache::new());
      let mut group: ScanBatchMap = HashMap::new();
      for (range_idx, state) in state_li.iter_mut().enumerate() {
        if state.done {
          continue;
        }
        let usize_limit = usize::try_from(state.limit).unwrap_or(usize::MAX);
        if state.out.len() >= usize_limit || state.cursor >= state.physical_end {
          state.done = true;
          continue;
        }
        let meta = match self.region_for_async_with(&state.cursor, budget).await {
          Ok(meta) => meta,
          Err(error) => {
            state.done = true;
            err_li[range_idx] = Some(error);
            continue;
          }
        };
        let region_end = clamp_region_end(&meta.end_key, &state.physical_end);
        if region_end <= state.cursor {
          state.done = true;
          continue;
        }
        let taken = u32::try_from(state.out.len()).unwrap_or(u32::MAX);
        let remaining_limit = state.limit.saturating_sub(taken);
        if remaining_limit == 0 {
          state.done = true;
          continue;
        }
        let issued_limit = scan_req_limit::<PairProj>(remaining_limit, SCAN_REQ_BYTE_MAX);
        let peer = if mode.is_stale() {
          select_stale_peer_pair(&self.transport, &meta, self.transport.next_peer_cursor()).0
        } else {
          meta
            .select_peer(mode, self.transport.next_peer_cursor())
            .copied()
        };
        let store_id = peer.map_or(meta.store_id, |peer| peer.store_id);
        let route = ReadRoute {
          peer,
          ..ReadRoute::read(mode, ts)
        };
        let mut ctx = match self.context(&meta, budget, Instant::now(), route, &lock_cache) {
          Ok(ctx) => ctx,
          Err(error) => {
            state.done = true;
            err_li[range_idx] = Some(error);
            continue;
          }
        };
        ctx.busy_threshold_ms = busy_threshold_ms;
        ctx.not_fill_cache = not_fill_cache;
        ctx.request_source = source.to_string();
        let cmd = tikvpb::batch_req::Cmd::Scan(kvrpcpb::ScanRequest {
          context: Some(ctx),
          start_key: state.cursor.clone(),
          limit: issued_limit,
          version: ts,
          key_only: PairProj::KEY_ONLY,
          reverse: false,
          end_key: region_end.clone(),
          sample_step: 0,
        });
        group.entry(store_id).or_default().push((
          MultiScanTask {
            range_idx,
            meta,
            region_end,
            issued_limit,
          },
          cmd,
        ));
      }
      if group.is_empty() {
        break;
      }
      let mut batch_li = Vec::new();
      for (store_id, entry_li) in group {
        let mut iter = entry_li.into_iter();
        loop {
          let mut task_li = Vec::with_capacity(SCAN_MULTI_CMD_MAX);
          let mut cmd_li = Vec::with_capacity(SCAN_MULTI_CMD_MAX);
          for _ in 0..SCAN_MULTI_CMD_MAX {
            let Some((task, cmd)) = iter.next() else {
              break;
            };
            task_li.push(task);
            cmd_li.push(cmd);
          }
          if task_li.is_empty() {
            break;
          }
          batch_li.push((store_id, task_li, cmd_li));
        }
      }
      let mut fallback_li = Vec::new();
      for window in batch_li.chunks_mut(SCAN_MULTI_BATCH_CONCURRENCY) {
        let single_store = window.len() == 1;
        let mut handle_li = JoinGuard::new();
        let mut done_li = Vec::with_capacity(window.len());
        for (store_id, task_li, cmd_li) in window.iter_mut() {
          let store_id = *store_id;
          let task_li = take(task_li);
          let cmd_li = take(cmd_li);
          if single_store {
            let result = self
              .kv_call_multi(store_id, cmd_li, pick_scan, budget)
              .await;
            done_li.push((task_li, result));
            continue;
          }
          let spawn_task_li = task_li.clone();
          let spawn_cmd_li = cmd_li.clone();
          let client = self.clone();
          match try_spawn_local_in(OLTP_GROUP, async move {
            let result = client
              .kv_call_multi(store_id, spawn_cmd_li, pick_scan, budget)
              .await;
            (spawn_task_li, result)
          }) {
            Ok(handle) => handle_li.push(handle),
            Err(_) => {
              let result = self
                .kv_call_multi(store_id, cmd_li, pick_scan, budget)
                .await;
              done_li.push((task_li, result));
            }
          }
        }
        while let Some(joined) = handle_li.join_next().await {
          match joined {
            Ok(completed) => done_li.push(completed),
            Err(_) => return Err(KvError::RegionError("scan batch task failed")),
          }
        }
        for (task_li, result) in done_li {
          let result_li = match result {
            Ok(result_li) => result_li,
            Err(_) => {
              for task in task_li {
                fallback_li.push(task.range_idx);
              }
              continue;
            }
          };
          for (task, result) in task_li.into_iter().zip(result_li) {
            let range_idx = task.range_idx;
            let state = &mut state_li[range_idx];
            let resp = match result {
              Ok(resp) => resp,
              Err(_) => {
                fallback_li.push(range_idx);
                continue;
              }
            };
            if let Some(error) = resp.region_error {
              let _ = self.region_error(&task.meta, error);
              fallback_li.push(range_idx);
              continue;
            }
            if resp.error.is_some() {
              fallback_li.push(range_idx);
              continue;
            }
            let pair_cnt = u32::try_from(resp.pair_li.len()).unwrap_or(u32::MAX);
            let mut retry = false;
            let mut fatal = None;
            let mut accepted_cnt = 0_u64;
            for pair in resp.pair_li {
              if pair.error.is_some() {
                retry = true;
                break;
              }
              let converted = match PairProj::convert(&self.keyspace, &pair.key, pair.value) {
                Ok(converted) => converted,
                Err(error) => {
                  fatal = Some(error);
                  break;
                }
              };
              state.cursor = next_key(&pair.key);
              state.out.push(converted);
              accepted_cnt = accepted_cnt.saturating_add(1);
              if state.out.len() >= usize::try_from(state.limit).unwrap_or(usize::MAX) {
                state.done = true;
                break;
              }
            }
            self.record_extra_read_rows(Some(source.as_str()), None, 0, accepted_cnt);
            if retry {
              fallback_li.push(range_idx);
              continue;
            }
            self.record_usage(Some(source.as_str()), None);
            if let Some(error) = fatal {
              state.done = true;
              err_li[range_idx] = Some(error);
              continue;
            }
            if state.done {
              continue;
            }
            if state.out.len() >= usize::try_from(state.limit).unwrap_or(usize::MAX) {
              state.done = true;
              continue;
            }
            if state.cursor >= state.physical_end {
              state.done = true;
              continue;
            }
            if pair_cnt < task.issued_limit || state.cursor >= task.region_end {
              if task.region_end >= state.physical_end {
                state.done = true;
              } else {
                state.cursor = task.region_end;
              }
            }
          }
        }
      }
      if !fallback_li.is_empty() {
        fallback_li.sort_unstable();
        fallback_li.dedup();
        for range_idx in fallback_li {
          let state = &mut state_li[range_idx];
          if state.done {
            continue;
          }
          let usize_limit = usize::try_from(state.limit).unwrap_or(usize::MAX);
          if state.out.len() >= usize_limit || state.cursor >= state.physical_end {
            state.done = true;
            continue;
          }
          let logical_begin = match self.keyspace.strip_key(&state.cursor) {
            Ok(key) => key.to_vec(),
            Err(error) => {
              state.done = true;
              err_li[range_idx] = Some(error);
              continue;
            }
          };
          let taken = u32::try_from(state.out.len()).unwrap_or(u32::MAX);
          let remaining_limit = state.limit.saturating_sub(taken);
          if remaining_limit == 0 {
            state.done = true;
            continue;
          }
          let fallback_req = ScanReq {
            begin: logical_begin,
            end: req_li[range_idx].end.clone(),
            limit: remaining_limit,
            ts,
            mode,
            busy_threshold_ms,
            not_fill_cache,
            request_source: source.clone(),
            budget: req_li[range_idx].budget,
            now: Instant::now(),
          };
          match self.scan_mode::<PairProj>(&fallback_req, mode).await {
            Ok(pair_li) => {
              state.out.extend(pair_li);
              state.done = true;
            }
            Err(error) => {
              state.done = true;
              err_li[range_idx] = Some(error);
            }
          }
        }
      }
    }
    if let Some(error) = err_li.into_iter().flatten().next() {
      return Err(error);
    }
    Ok(state_li.into_iter().map(|state| state.out).collect())
  }
}
