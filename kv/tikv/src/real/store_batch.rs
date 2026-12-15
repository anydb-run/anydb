//! Per-store coprocessor batching and split recovery.

use core::ops::{Deref, DerefMut};
use std::{
  cell::{Cell, RefCell},
  mem::take,
  rc::Rc,
  time::Instant,
};

use anydb_grpc::GrpcError;
use anydb_kv_proto::{coprocessor, metapb, path};
use hio::try_spawn_local_in;
use ihash::{HashMap, HashMapExt};

use super::{
  REGION_WARM_MAX, TiKvClient, copr_wire_range_li, empty_copr_batch,
  read::{record_window, response_rtt, sample_rtt},
  retry::AttemptUsage,
  retry_mode::{map_retry_error, terminal_region_error},
  route::{ReadRoute, classify_region_error},
};
use crate::{
  backend::{CoprReq, CoprTask},
  copr::{CoprBatch, REQ_TYPE_ANALYZE, decode_select},
  error::{KvError, KvResult, LockedKey},
  join::JoinGuard,
  lock::ResolvedLockCache,
  region::RegionMeta,
  retry::{RetryClass, RetryFailure, run_with_retry},
  sched::copr_class,
  transport::is_conn_gone,
  txn::ReadMode,
};

/// One region task of a store batch: metadata, peer, range and read mode.
pub(super) type StoreBatchEntry = (
  Rc<RegionMeta>,
  Option<metapb::Peer>,
  coprocessor::KeyRange,
  ReadMode,
);

/// Per-store, per-read-mode batch grouping.
pub(super) type StoreBatchMap = HashMap<(u64, u8), Vec<StoreBatchEntry>>;

/// Owns the accumulator while a round runs and writes it back on drop.
///
/// Taking the value out of the cell keeps no `RefCell` borrow across the round's
/// await points, while the destructor still preserves every row accumulated by
/// a cancelled or failed round.
struct OutGuard<'a> {
  slot: &'a RefCell<CoprBatch>,
  value: CoprBatch,
}

impl<'a> OutGuard<'a> {
  fn take(slot: &'a RefCell<CoprBatch>) -> Self {
    Self {
      slot,
      value: slot.take(),
    }
  }
}

impl Deref for OutGuard<'_> {
  type Target = CoprBatch;

  fn deref(&self) -> &CoprBatch {
    &self.value
  }
}

impl DerefMut for OutGuard<'_> {
  fn deref_mut(&mut self) -> &mut CoprBatch {
    &mut self.value
  }
}

impl Drop for OutGuard<'_> {
  fn drop(&mut self) {
    *self.slot.borrow_mut() = take(&mut self.value);
  }
}

/// Mutable progress of one store-batch dispatch across retry rounds.
struct StoreBatchState {
  out: RefCell<CoprBatch>,
  remaining: RefCell<Vec<(coprocessor::KeyRange, ReadMode)>>,
  attempt: Cell<u32>,
  /// Lock resolutions shared by every store of one dispatch.
  lock_cache: Rc<RefCell<ResolvedLockCache>>,
}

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
  /// Sends store batches grouped per `store_id` with full split recovery.
  ///
  /// The retry policy, deadline and cooperative abort all come from the shared
  /// retry loop, so this path no longer keeps its own `RetryCfg`/`sleep` copy.
  pub(super) async fn run_store_batch(
    &self,
    req: Rc<CoprReq>,
    task_li: Rc<[CoprTask]>,
  ) -> KvResult<CoprBatch> {
    let state = StoreBatchState {
      out: RefCell::new(empty_copr_batch(&req)),
      remaining: RefCell::new(
        task_li
          .iter()
          .map(|task| (task.range.clone(), req.read_mode))
          .collect(),
      ),
      attempt: Cell::new(0),
      lock_cache: Rc::new(RefCell::new(ResolvedLockCache::new())),
    };
    let req_ref = &req;
    let state_ref = &state;
    let outcome = run_with_retry(
      self.retry_cfg,
      req.budget,
      Some(self.abort()),
      Instant::now,
      || {
        let this = self;
        let req = req_ref;
        let state = state_ref;
        async move {
          match this.store_batch_round(req, state).await {
            Ok(()) => Ok(()),
            Err((class, error)) => Err(RetryFailure::new(class, error)),
          }
        }
      },
    )
    .await;
    match outcome {
      Ok(()) => Ok(state.out.into_inner()),
      Err(error) => Err(map_retry_error(error)),
    }
  }

  /// Sends every pending store batch of the current retry round.
  ///
  /// Returns `Ok(())` once every requested range was acknowledged. A round that
  /// still has unacknowledged ranges reports the retry class of the last
  /// failure, which the shared retry loop turns into the next backoff.
  async fn store_batch_round(
    &self,
    req: &Rc<CoprReq>,
    state: &StoreBatchState,
  ) -> Result<(), (RetryClass, KvError)> {
    let remaining_li = take(&mut *state.remaining.borrow_mut());
    if remaining_li.is_empty() {
      return Ok(());
    }
    let attempt = state.attempt.get();
    let mut store_group: StoreBatchMap = HashMap::new();
    for (range, mode) in &remaining_li {
      let missing = self
        .transport
        .cache()
        .borrow()
        .split_range(&range.start, &range.end)
        .is_none();
      if missing {
        self
          .warm_prefix_async(&range.start, &range.end, REGION_WARM_MAX as usize)
          .await
          .map_err(|error| (RetryClass::Fatal, error))?;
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
        _ => self
          .copr_piece_li(&range.start, &range.end)
          .await
          .map_err(|error| (RetryClass::Fatal, error))?,
      };
      for (meta, start, end) in piece_li {
        // Follower and stale reads must reach a replica, not always the
        // leader store, so group by the peer the read mode selected.
        let peer = meta.select_peer(*mode, attempt as usize).copied();
        let store_id = peer.map_or(meta.store_id, |peer| peer.store_id);
        // Split at the region's hot bucket boundaries so one store's batch
        // spreads its ranges exactly like the ordinary route path instead of
        // sending a whole region as one task and losing bucket parallelism.
        let piece_li = match meta.bucket.as_ref() {
          Some(bucket) if !bucket.key_li.is_empty() => bucket.sub_range_li(&start, &end),
          _ => vec![(start, end)],
        };
        let bucket_li = store_group.entry((store_id, mode_tag(*mode))).or_default();
        for (start, end) in piece_li {
          bucket_li.push((
            Rc::clone(&meta),
            peer,
            coprocessor::KeyRange { start, end },
            *mode,
          ));
        }
      }
    }
    if store_group.is_empty() {
      return Ok(());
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
        let entry_li = Rc::new(entry_li);
        let result = self
          .exec_one_store_batch(
            store_id,
            entry_li.as_slice(),
            req,
            route,
            state.lock_cache.as_ref(),
          )
          .await;
        store_outcome_li.push((store_id, entry_li, result));
      }
    } else {
      let mut handle_li = JoinGuard::new();
      let class = copr_class(
        req.req_type,
        req.not_fill_cache,
        req.request_source.as_str(),
      );
      let lock_cache = Rc::clone(&state.lock_cache);
      for ((store_id, _), entry_li) in store_group {
        let route = make_route(&entry_li);
        let client = self.clone();
        let entry_li = Rc::new(entry_li);
        let spawn_entry = Rc::clone(&entry_li);
        let result_entry = Rc::clone(&entry_li);
        let spawn_cache = Rc::clone(&lock_cache);
        let spawn_req = Rc::clone(req);
        match try_spawn_local_in(class.group(), async move {
          let result = client
            .exec_one_store_batch(
              store_id,
              spawn_entry.as_slice(),
              &spawn_req,
              route,
              &spawn_cache,
            )
            .await;
          (store_id, result_entry, result)
        }) {
          Ok(handle) => handle_li.push(handle),
          Err(_) => store_outcome_li.push((
            store_id,
            Rc::clone(&entry_li),
            self
              .exec_one_store_batch(store_id, entry_li.as_slice(), req, route, &lock_cache)
              .await,
          )),
        }
      }
      while let Some(joined) = handle_li.join_next().await {
        match joined {
          Ok(outcome) => store_outcome_li.push(outcome),
          Err(_) => {
            return Err((
              RetryClass::Fatal,
              KvError::RegionError("store batch task failed"),
            ));
          }
        }
      }
    }
    let mut out = OutGuard::take(&state.out);
    for (store_id, entry_li, result) in store_outcome_li {
      let mode = entry_li.first().map_or(req.read_mode, |entry| entry.3);
      let resp = match result {
        Ok(resp) => resp,
        Err(
          error @ KvError::Grpc(GrpcError::Closed | GrpcError::Unavailable | GrpcError::Io(_)),
        ) => {
          retry_class = Some(RetryClass::TransientIo);
          last_err = Some(error);
          for entry in entry_li.iter() {
            next_remaining_li.push((entry.2.clone(), entry.3));
          }
          continue;
        }
        Err(error) => return Err((RetryClass::Fatal, error)),
      };
      let window = self.window(store_id);
      // One store batch is one RPC; report its measured latency once instead
      // of replaying the cumulative maximum of every earlier batch.
      let mut attempt_rtt = response_rtt(resp.exec_detail_v2.as_deref());
      let mut attempt_usage = AttemptUsage::default();
      // The main request carries task 0; its failure must not discard the
      // responses of the other tasks already executed by the same store.
      let mut main_failed = false;
      // Tracks which tasks of this store batch were acknowledged. A busy
      // read pool may return the main region error with no per-task
      // responses, and unacknowledged tasks must be replayed, not dropped.
      let mut handled_li = vec![false; entry_li.len()];
      if let Some(error) = resp.region_error.as_ref()
        && let Some(first) = entry_li.first()
      {
        let class = classify_region_error(error);
        let mapped = self.region_error(&first.0, error.clone());
        if !class.is_retryable() {
          return Err((RetryClass::Fatal, mapped));
        }
        retry_class = Some(class);
        last_err = Some(mapped);
        // An unready replica keeps the caller's routing mode instead of being
        // downgraded to a leader read.
        next_remaining_li.push((first.2.clone(), mode));
        main_failed = true;
      }
      if !main_failed {
        if let Some(locked) = resp.locked.as_ref() {
          let lock = LockedKey::from_info(locked);
          if let Err(error) = self
            .resolve_locked(state.lock_cache.as_ref(), &lock, req.budget, Instant::now())
            .await
          {
            return Err((RetryClass::Fatal, error));
          }
          if let Some(first) = entry_li.first() {
            next_remaining_li.push((first.2.clone(), first.3));
          }
          retry_class = Some(retry_class.unwrap_or(RetryClass::ServerIsBusy { backoff_ms: 0 }));
        } else if !resp.other_error.is_empty() {
          return Err((
            RetryClass::Fatal,
            KvError::Coprocessor("tikv store batch failed"),
          ));
        } else {
          attempt_usage.accumulate(
            Some(req.request_source.as_str()),
            resp.exec_detail_v2.as_deref(),
          );
          sample_rtt(&mut out, resp.exec_detail_v2.as_deref());
          out.cache_last_version = out.cache_last_version.max(resp.cache_last_version);
          if req.req_type == REQ_TYPE_ANALYZE {
            if !resp.data.is_empty() {
              out.raw_li.push(resp.data);
            }
          } else if let Err(error) = decode_select(&mut out, &resp.data, &req.out_field_li) {
            return Err((RetryClass::Fatal, error));
          }
        }
      }
      if let Some(handled) = handled_li.first_mut() {
        *handled = true;
      }
      for batch_resp in resp.batch_response_li {
        let task_index = usize::try_from(batch_resp.task_id).ok();
        if let Some(handled) = task_index.and_then(|idx| handled_li.get_mut(idx)) {
          *handled = true;
        }
        let entry = task_index.and_then(|idx| entry_li.get(idx));
        if let Some(error) = batch_resp.region_error {
          let failing = entry
            .map(|entry| Rc::clone(&entry.0))
            .or_else(|| self.transport.cache().borrow().by_id(batch_resp.task_id))
            .ok_or((RetryClass::Fatal, KvError::RegionError("region batch miss")))?;
          let class = classify_region_error(&error);
          let mapped = self.region_error(&failing, error);
          if !class.is_retryable() {
            return Err((RetryClass::Fatal, mapped));
          }
          retry_class = Some(class);
          last_err = Some(mapped);
          if let Some(entry) = entry {
            // An unready replica keeps the caller's routing mode.
            next_remaining_li.push((entry.2.clone(), entry.3));
          }
          continue;
        }
        if let Some(locked) = batch_resp.locked.as_ref() {
          let lock = LockedKey::from_info(locked);
          if let Err(error) = self
            .resolve_locked(state.lock_cache.as_ref(), &lock, req.budget, Instant::now())
            .await
          {
            return Err((RetryClass::Fatal, error));
          }
          retry_class = Some(retry_class.unwrap_or(RetryClass::ServerIsBusy { backoff_ms: 0 }));
          if let Some(entry) = entry {
            next_remaining_li.push((entry.2.clone(), entry.3));
          }
          continue;
        }
        if !batch_resp.other_error.is_empty() {
          return Err((
            RetryClass::Fatal,
            KvError::Coprocessor("tikv store batch task failed"),
          ));
        }
        let detail = batch_resp.exec_detail_v2.as_deref();
        attempt_usage.accumulate(Some(req.request_source.as_str()), detail);
        sample_rtt(&mut out, detail);
        attempt_rtt = attempt_rtt.max(response_rtt(detail));
        if req.req_type == REQ_TYPE_ANALYZE {
          if !batch_resp.data.is_empty() {
            out.raw_li.push(batch_resp.data);
          }
        } else if let Err(error) = decode_select(&mut out, &batch_resp.data, &req.out_field_li) {
          return Err((RetryClass::Fatal, error));
        }
      }
      // Any task without an explicit response was not executed (a busy read
      // pool returns only the main region error); replay it instead of
      // silently dropping its range.
      for (idx, entry) in entry_li.iter().enumerate() {
        if handled_li.get(idx).is_some_and(|handled| *handled) {
          continue;
        }
        next_remaining_li.push((entry.2.clone(), entry.3));
        retry_class.get_or_insert(RetryClass::ServerIsBusy { backoff_ms: 0 });
        last_err
          .get_or_insert_with(|| terminal_region_error(RetryClass::ServerIsBusy { backoff_ms: 0 }));
      }
      attempt_usage.accept(&mut out.usage);
      self.add_usage(attempt_usage.value());
      record_window(&window, attempt_rtt);
    }
    drop(out);
    if next_remaining_li.is_empty() {
      return Ok(());
    }
    state.attempt.set(attempt.saturating_add(1));
    *state.remaining.borrow_mut() = next_remaining_li;
    let class = retry_class.unwrap_or(RetryClass::ServerIsBusy { backoff_ms: 0 });
    let error = match last_err {
      Some(error) => error,
      None => terminal_region_error(class),
    };
    Err((class, error))
  }

  /// Executes one per-store batch request over the store pool with eviction on close.
  ///
  /// Task 0 travels in the main request (`context` + `range_li`) and tasks
  /// `1..N` in `task_li`, matching the TiDB wire shape; an empty main range
  /// would make TiKV acquire a redundant snapshot and run an empty DAG.
  pub(super) async fn exec_one_store_batch(
    &self,
    store_id: u64,
    entry_li: &[StoreBatchEntry],
    req: &CoprReq,
    route: ReadRoute,
    lock_cache: &RefCell<ResolvedLockCache>,
  ) -> KvResult<coprocessor::Response> {
    let Some((head_meta, head_peer, head_range, _)) = entry_li.first() else {
      return Ok(coprocessor::Response::default());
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
          range_li: copr_wire_range_li(range.start.clone(), range.end.clone()),
          task_id: u64::try_from(index).unwrap_or(u64::MAX),
        },
      )
      .collect();
    let window = self.window(store_id);
    let at = Instant::now();
    let _permit = match window.acquire_permit(req.budget, at, None).await {
      Ok(permit) => permit,
      Err(err) => return Err(KvError::from(err)),
    };
    let mut ctx = self.context(head_meta, req.budget, at, route, lock_cache)?;
    ctx.busy_threshold_ms = req.busy_threshold_ms;
    ctx.not_fill_cache = req.not_fill_cache;
    ctx.request_source = req.request_source.to_string();
    if let Some(peer) = head_peer {
      ctx.peer = Some(*peer);
    }
    let request = coprocessor::Request {
      context: Some(ctx),
      tp: req.req_type,
      data: req.wire_dag_body(),
      range_li: copr_wire_range_li(head_range.start.clone(), head_range.end.clone()),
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
    let conn = self
      .transport
      .store_conn_within(store_id, req.budget)
      .await?;
    match conn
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
    }
  }
}
