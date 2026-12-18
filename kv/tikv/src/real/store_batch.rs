//! Per-store coprocessor batching and split recovery.

use core::mem::replace;
use std::{
  cell::{Cell, RefCell},
  mem::take,
  rc::Rc,
  time::Instant,
};

use anydb_grpc::GrpcError;
use anydb_kv_proto::{
  coprocessor,
  metapb::{Peer, PeerRole},
  path,
};
use hio::try_spawn_local_in;
use ihash::{HashMap, HashMapExt};

use super::{
  REGION_WARM_MAX, TiKvClient, copr_wire_range_li, empty_copr_batch,
  read::{record_window, response_rtt, sample_rtt},
  retry_mode::{map_retry_error, terminal_region_error},
  route::{ReadRoute, classify_region_error},
  support::{
    ReadyBatchSlot, decode_copr_payload, drain_ready_slot_li, run_stale_hedge,
    select_stale_peer_pair, stale_hedge_delay,
  },
};
use crate::{
  backend::{CoprReq, CoprTask},
  copr::CoprBatch,
  error::{KvError, KvResult, LockedKey},
  join::JoinGuard,
  lock::ResolvedLockCache,
  region::RegionMeta,
  retry::{RetryClass, RetryFailure, run_with_retry},
  sched::copr_class,
  transport::{TiKvTransport, is_conn_gone},
  txn::ReadMode,
  usage::RpcUsage,
};

/// One leaf task dispatched inside a per-store coprocessor batch.
pub(super) struct StoreBatchEntry {
  /// Position in the round's ordered slot list.
  slot_idx: usize,
  meta: Rc<RegionMeta>,
  peer: Option<Peer>,
  range: coprocessor::KeyRange,
  mode: ReadMode,
}

/// Per-store, per-read-mode batch grouping.
type StoreBatchMap = HashMap<(u64, u8), Vec<StoreBatchEntry>>;

/// Ordered slot tracking progress of one key-range segment across retry rounds.
enum BatchSlot {
  /// Segment still needing dispatch or retry (may split into multiple regions/buckets).
  Pending {
    range: coprocessor::KeyRange,
    mode: ReadMode,
  },
  /// Completed segment ready to merge once all preceding slots are ready.
  Ready(CoprBatch),
  /// Already merged into `StoreBatchState::out`.
  Drained,
}

impl ReadyBatchSlot for BatchSlot {
  #[inline]
  fn take_ready(&mut self) -> Option<CoprBatch> {
    match replace(self, Self::Drained) {
      Self::Ready(batch) => Some(batch),
      other @ (Self::Pending { .. } | Self::Drained) => {
        *self = other;
        None
      }
    }
  }
}

/// Mutable progress of one store-batch dispatch across retry rounds.
struct StoreBatchState {
  out: RefCell<CoprBatch>,
  /// Un-emitted slots kept in strict scan order.
  slot_li: RefCell<Vec<BatchSlot>>,
  attempt: Cell<u32>,
  /// Lock resolutions shared by every store of one dispatch.
  lock_cache: Rc<RefCell<ResolvedLockCache>>,
}

/// Round-local accumulator passed to [`TiKvClient::apply_store_outcome`].
struct RoundAcc<'a> {
  req: &'a Rc<CoprReq>,
  state: &'a StoreBatchState,
  expanded_li: &'a mut [BatchSlot],
  retry_class: Option<RetryClass>,
  last_err: Option<KvError>,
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
      slot_li: RefCell::new(
        task_li
          .iter()
          .map(|task| BatchSlot::Pending {
            range: task.range.clone(),
            mode: req.read_mode,
          })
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
  /// Pending slots are expanded in-place into region/bucket leaf slots so
  /// split retries and multi-store responses never reorder rows; only the
  /// contiguous ready prefix is drained into `state.out` at the end of a round.
  async fn store_batch_round(
    &self,
    req: &Rc<CoprReq>,
    state: &StoreBatchState,
  ) -> Result<(), (RetryClass, KvError)> {
    let prev_slot_li = take(&mut *state.slot_li.borrow_mut());
    if prev_slot_li.is_empty() {
      return Ok(());
    }
    let attempt = state.attempt.get();
    let round_cursor = if attempt == 0 {
      self.transport.next_peer_cursor()
    } else {
      attempt as usize
    };
    let mut expanded_li: Vec<BatchSlot> = Vec::with_capacity(prev_slot_li.len());
    let mut store_group: StoreBatchMap = HashMap::new();
    for slot in prev_slot_li {
      match slot {
        BatchSlot::Ready(batch) => expanded_li.push(BatchSlot::Ready(batch)),
        BatchSlot::Drained => {}
        BatchSlot::Pending { range, mode } => {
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
          let mut piece_li = match split_opt {
            Some(piece_li) if !piece_li.is_empty() => piece_li,
            // The cache still cannot split the range after warming it; walk the
            // remaining interval region by region instead of truncating it.
            _ => self
              .copr_piece_li(&range.start, &range.end)
              .await
              .map_err(|error| (RetryClass::Fatal, error))?,
          };
          if req.desc {
            piece_li.reverse();
          }
          for (meta, start, end) in piece_li {
            // Follower and stale reads must reach a replica, not always the
            // leader store, so group by the peer the read mode selected.
            let peer = if mode.is_stale() {
              select_stale_peer_pair(&self.transport, &meta, round_cursor).0
            } else {
              meta.select_peer(mode, attempt as usize).copied()
            };
            let store_id = peer.map_or(meta.store_id, |peer| peer.store_id);
            // Split at the region's hot bucket boundaries so one store's batch
            // spreads its ranges exactly like the ordinary route path instead of
            // sending a whole region as one task and losing bucket parallelism.
            let mut sub_li = match meta.bucket.as_ref() {
              Some(bucket) if !bucket.key_li.is_empty() => bucket.sub_range_li(&start, &end),
              _ => vec![(start, end)],
            };
            if req.desc {
              sub_li.reverse();
            }
            let bucket_li = store_group.entry((store_id, mode_tag(mode))).or_default();
            for (sub_start, sub_end) in sub_li {
              let sub_range = coprocessor::KeyRange {
                start: sub_start,
                end: sub_end,
              };
              let slot_idx = expanded_li.len();
              expanded_li.push(BatchSlot::Pending {
                range: sub_range.clone(),
                mode,
              });
              bucket_li.push(StoreBatchEntry {
                slot_idx,
                meta: Rc::clone(&meta),
                peer,
                range: sub_range,
                mode,
              });
            }
          }
        }
      }
    }
    let mut round = RoundAcc {
      req,
      state,
      expanded_li: &mut expanded_li,
      retry_class: None,
      last_err: None,
    };
    let make_route = |entry_li: &[StoreBatchEntry]| {
      let mode = entry_li.first().map_or(req.read_mode, |entry| entry.mode);
      let mut route = ReadRoute::read(mode, req.start_ts);
      route.is_retry_request = attempt != 0;
      route
    };
    if store_group.len() <= 1 {
      for ((store_id, _), entry_li) in store_group {
        let route = make_route(&entry_li);
        let result = self
          .exec_one_store_batch(
            store_id,
            entry_li.as_slice(),
            req,
            route,
            state.lock_cache.as_ref(),
          )
          .await;
        self
          .apply_store_outcome(&mut round, store_id, &entry_li, result)
          .await?;
      }
    } else {
      let mut handle_li = JoinGuard::new();
      let mut inline_outcome_li = Vec::new();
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
          Err(_) => {
            let result = self
              .exec_one_store_batch(store_id, entry_li.as_slice(), req, route, &lock_cache)
              .await;
            inline_outcome_li.push((store_id, entry_li, result));
          }
        }
      }
      for (store_id, entry_li, result) in inline_outcome_li {
        self
          .apply_store_outcome(&mut round, store_id, &entry_li, result)
          .await?;
      }
      while let Some(joined) = handle_li.join_next().await {
        let (store_id, entry_li, result) = match joined {
          Ok(outcome) => outcome,
          Err(_) => {
            return Err((
              RetryClass::Fatal,
              KvError::RegionError("store batch task failed"),
            ));
          }
        };
        self
          .apply_store_outcome(&mut round, store_id, &entry_li, result)
          .await?;
      }
    }
    let RoundAcc {
      retry_class,
      last_err,
      ..
    } = round;
    let mut next_emit = 0_usize;
    {
      let mut out = state.out.borrow_mut();
      if let Err(error) = drain_ready_slot_li(&mut out, &mut expanded_li, &mut next_emit) {
        return Err((RetryClass::Fatal, error));
      }
    }
    expanded_li.drain(..next_emit);
    if expanded_li.is_empty() {
      return Ok(());
    }
    state.attempt.set(attempt.saturating_add(1));
    *state.slot_li.borrow_mut() = expanded_li;
    let class = retry_class.unwrap_or(RetryClass::ServerIsBusy { backoff_ms: 0 });
    let error = match last_err {
      Some(error) => error,
      None => terminal_region_error(class),
    };
    Err((class, error))
  }

  /// Records one store's batch response into its assigned slots in `expanded_li`.
  ///
  /// Completed tasks transition their slot to [`BatchSlot::Ready`]; failed or
  /// unacknowledged tasks stay [`BatchSlot::Pending`] for the next retry round.
  async fn apply_store_outcome(
    &self,
    round: &mut RoundAcc<'_>,
    store_id: u64,
    entry_li: &[StoreBatchEntry],
    result: KvResult<(coprocessor::Response, u64)>,
  ) -> Result<(), (RetryClass, KvError)> {
    let req = round.req;
    let (resp, used_store_id) = match result {
      Ok(pair) => pair,
      Err(error @ KvError::Grpc(GrpcError::Closed | GrpcError::Unavailable | GrpcError::Io(_))) => {
        round.retry_class = Some(RetryClass::TransientIo);
        round.last_err = Some(error);
        return Ok(());
      }
      Err(error) => return Err((RetryClass::Fatal, error)),
    };
    let window = self.window(if used_store_id != 0 {
      used_store_id
    } else {
      store_id
    });
    // One store batch is one RPC; report its measured latency once instead
    // of replaying the cumulative maximum of every earlier batch.
    let mut attempt_rtt = response_rtt(resp.exec_detail_v2.as_deref());
    let mut attempt_usage = RpcUsage::default();
    let source = Some(req.request_source.as_str());
    // The main request carries task 0; its failure must not discard the
    // responses of the other tasks already executed by the same store.
    let mut main_failed = false;
    // Tracks which tasks of this store batch were acknowledged. A busy
    // read pool may return the main region error with no per-task
    // responses, and unacknowledged tasks must be replayed, not dropped.
    let mut handled_li = vec![false; entry_li.len()];
    let attempt_next = round.state.attempt.get().saturating_add(1);
    if let Some(error) = resp.region_error.as_ref()
      && let Some(first) = entry_li.first()
    {
      let class = classify_region_error(error);
      let mapped = self.region_error(&first.meta, error.clone());
      let stale_switch = first.mode.is_stale()
        && class == RetryClass::DataIsNotReady
        && attempt_next < u32::try_from(first.meta.peer_li.len().max(1)).unwrap_or(u32::MAX);
      if !class.is_retryable() && !stale_switch {
        return Err((RetryClass::Fatal, mapped));
      }
      round.retry_class = Some(if stale_switch {
        RetryClass::LeaderChanged
      } else {
        class
      });
      round.last_err = Some(mapped);
      main_failed = true;
    }
    if !main_failed {
      if let Some(locked) = resp.locked.as_ref() {
        let lock = LockedKey::from_info(locked);
        if let Err(error) = self
          .resolve_locked(
            round.state.lock_cache.as_ref(),
            &lock,
            req.budget,
            Instant::now(),
          )
          .await
        {
          return Err((RetryClass::Fatal, error));
        }
        round.retry_class = Some(
          round
            .retry_class
            .unwrap_or(RetryClass::ServerIsBusy { backoff_ms: 0 }),
        );
      } else if !resp.other_error.is_empty() {
        return Err((
          RetryClass::Fatal,
          KvError::Coprocessor("tikv store batch failed"),
        ));
      } else {
        let detail = resp.exec_detail_v2.as_deref();
        attempt_usage.accumulate(source, detail);
        let mut slot_batch = empty_copr_batch(req);
        slot_batch.is_cache_hit |= resp.is_cache_hit;
        slot_batch.cache_last_version = resp.cache_last_version;
        slot_batch.usage.accumulate(source, detail);
        sample_rtt(&mut slot_batch, detail);
        if let Err(error) = decode_copr_payload(req, &mut slot_batch, resp.data) {
          return Err((RetryClass::Fatal, error));
        }
        if let Some(first) = entry_li.first()
          && let Some(slot) = round.expanded_li.get_mut(first.slot_idx)
        {
          *slot = BatchSlot::Ready(slot_batch);
        }
      }
    }
    if let Some(handled) = handled_li.first_mut() {
      *handled = true;
    }
    for batch_resp in resp.batch_response_li {
      let task_index = usize::try_from(batch_resp.task_id)
        .ok()
        .filter(|&idx| idx > 0);
      if let Some(handled) = task_index.and_then(|idx| handled_li.get_mut(idx)) {
        *handled = true;
      }
      let entry = task_index.and_then(|idx| entry_li.get(idx));
      if let Some(error) = batch_resp.region_error {
        let failing = entry
          .map(|entry| Rc::clone(&entry.meta))
          .or_else(|| self.transport.cache().borrow().by_id(batch_resp.task_id))
          .ok_or((RetryClass::Fatal, KvError::RegionError("region batch miss")))?;
        let class = classify_region_error(&error);
        let mapped = self.region_error(&failing, error);
        let stale_switch = entry.is_some_and(|e| e.mode.is_stale())
          && class == RetryClass::DataIsNotReady
          && attempt_next < u32::try_from(failing.peer_li.len().max(1)).unwrap_or(u32::MAX);
        if !class.is_retryable() && !stale_switch {
          return Err((RetryClass::Fatal, mapped));
        }
        round.retry_class = Some(if stale_switch {
          RetryClass::LeaderChanged
        } else {
          class
        });
        round.last_err = Some(mapped);
        continue;
      }
      if let Some(locked) = batch_resp.locked.as_ref() {
        let lock = LockedKey::from_info(locked);
        if let Err(error) = self
          .resolve_locked(
            round.state.lock_cache.as_ref(),
            &lock,
            req.budget,
            Instant::now(),
          )
          .await
        {
          return Err((RetryClass::Fatal, error));
        }
        round.retry_class = Some(
          round
            .retry_class
            .unwrap_or(RetryClass::ServerIsBusy { backoff_ms: 0 }),
        );
        continue;
      }
      if !batch_resp.other_error.is_empty() {
        return Err((
          RetryClass::Fatal,
          KvError::Coprocessor("tikv store batch task failed"),
        ));
      }
      let Some(entry) = entry else {
        return Err((RetryClass::Fatal, KvError::RegionError("region batch miss")));
      };
      let detail = batch_resp.exec_detail_v2.as_deref();
      attempt_usage.accumulate(source, detail);
      attempt_rtt = attempt_rtt.max(response_rtt(detail));
      let mut slot_batch = empty_copr_batch(req);
      slot_batch.usage.accumulate(source, detail);
      sample_rtt(&mut slot_batch, detail);
      if let Err(error) = decode_copr_payload(req, &mut slot_batch, batch_resp.data) {
        return Err((RetryClass::Fatal, error));
      }
      if let Some(slot) = round.expanded_li.get_mut(entry.slot_idx) {
        *slot = BatchSlot::Ready(slot_batch);
      }
    }
    // Any task without an explicit response was not executed (a busy read
    // pool returns only the main region error); replay it instead of
    // silently dropping its range.
    for handled in &handled_li {
      if *handled {
        continue;
      }
      round
        .retry_class
        .get_or_insert(RetryClass::ServerIsBusy { backoff_ms: 0 });
      round
        .last_err
        .get_or_insert_with(|| terminal_region_error(RetryClass::ServerIsBusy { backoff_ms: 0 }));
    }
    self.add_usage(attempt_usage);
    record_window(&window, attempt_rtt);
    Ok(())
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
    route: ReadRoute<'_>,
    lock_cache: &RefCell<ResolvedLockCache>,
  ) -> KvResult<(coprocessor::Response, u64)> {
    let Some(head) = entry_li.first() else {
      return Ok((coprocessor::Response::default(), store_id));
    };
    let send_batch = |target_store_id: u64, peer_override: Option<Vec<Peer>>, is_hedge: bool| async move {
      let task_li: Vec<coprocessor::StoreBatchTask> = entry_li
        .iter()
        .enumerate()
        .skip(1)
        .map(|(index, entry)| coprocessor::StoreBatchTask {
          region_id: entry.meta.id,
          region_epoch: Some(entry.meta.epoch),
          peer: peer_override
            .as_deref()
            .and_then(|list| list.get(index).copied())
            .or(entry.peer),
          range_li: copr_wire_range_li(entry.range.start.clone(), entry.range.end.clone()),
          task_id: u64::try_from(index).unwrap_or(u64::MAX),
        })
        .collect();
      let window = self.window(target_store_id);
      let at = Instant::now();
      let _permit = match window.acquire_permit(req.budget, at, None).await {
        Ok(permit) => permit,
        Err(err) => return Err(StoreBatchAttemptErr::Rpc(KvError::from(err))),
      };
      let head_peer = peer_override
        .as_deref()
        .and_then(|list| list.first().copied())
        .or(head.peer);
      let mut ctx = self
        .context(
          &head.meta,
          req.budget,
          at,
          ReadRoute {
            is_retry_request: route.is_retry_request || is_hedge,
            peer: head_peer,
            ..route
          },
          lock_cache,
        )
        .map_err(StoreBatchAttemptErr::Rpc)?;
      ctx.busy_threshold_ms = req.busy_threshold_ms;
      ctx.not_fill_cache = req.not_fill_cache;
      ctx.request_source = req.request_source.to_string();
      let request = coprocessor::Request {
        context: Some(ctx),
        tp: req.req_type,
        data: req.wire_dag_body(),
        range_li: copr_wire_range_li(head.range.start.clone(), head.range.end.clone()),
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
        .store_conn_within(target_store_id, req.budget)
        .await
        .map_err(StoreBatchAttemptErr::Rpc)?;
      match conn
        .channel
        .unary::<coprocessor::Request, coprocessor::Response>(
          path::tikv::COPROCESSOR,
          &request,
          req.budget,
          at,
        )
        .await
      {
        Ok(resp) => {
          let replica_reject = resp.region_error.as_ref().is_some_and(|err| {
            matches!(
              classify_region_error(err),
              RetryClass::DataIsNotReady
                | RetryClass::ServerIsBusy { .. }
                | RetryClass::MaxTimestampNotSynced
                | RetryClass::ReadIndexNotReady
            )
          });
          if route.mode.is_stale() && replica_reject {
            Err(StoreBatchAttemptErr::ReplicaReject(resp, target_store_id))
          } else {
            Ok((resp, target_store_id))
          }
        }
        Err(error) => {
          if is_conn_gone(&error) {
            self.transport.evict_store(target_store_id);
          }
          Err(StoreBatchAttemptErr::Rpc(error.into()))
        }
      }
    };

    if !route.mode.is_stale() {
      return match send_batch(store_id, None, false).await {
        Ok(pair) => Ok(pair),
        Err(StoreBatchAttemptErr::ReplicaReject(resp, used)) => Ok((resp, used)),
        Err(StoreBatchAttemptErr::Rpc(err)) => Err(err),
      };
    }

    let backup = find_stale_backup_batch(&self.transport, entry_li, store_id);
    let make_backup = backup.map(|(backup_store_id, backup_peer_li)| {
      move || async move { send_batch(backup_store_id, Some(backup_peer_li), true).await }
    });
    match run_stale_hedge(
      stale_hedge_delay(req.busy_threshold_ms),
      req.budget,
      Some(self.abort()),
      send_batch(store_id, None, false),
      make_backup,
      is_store_batch_hedge_fallback,
    )
    .await
    {
      Ok(pair) => Ok(pair),
      Err(StoreBatchAttemptErr::ReplicaReject(resp, used)) => Ok((resp, used)),
      Err(StoreBatchAttemptErr::Rpc(err)) => Err(err),
    }
  }
}

/// Internal outcome used to drive `StaleRead` hedging inside `exec_one_store_batch`.
enum StoreBatchAttemptErr {
  Rpc(KvError),
  ReplicaReject(coprocessor::Response, u64),
}

/// Whether a store-batch attempt failure should fall back to a backup replica store.
fn is_store_batch_hedge_fallback(err: &StoreBatchAttemptErr) -> bool {
  match err {
    StoreBatchAttemptErr::ReplicaReject(..) => true,
    StoreBatchAttemptErr::Rpc(KvError::Grpc(
      GrpcError::Closed | GrpcError::Unavailable | GrpcError::Io(_),
    )) => true,
    StoreBatchAttemptErr::Rpc(_) => false,
  }
}

/// Finds a backup store holding routable voter peers for every entry in `entry_li`.
fn find_stale_backup_batch(
  transport: &TiKvTransport,
  entry_li: &[StoreBatchEntry],
  primary_store_id: u64,
) -> Option<(u64, Vec<Peer>)> {
  let head = entry_li.first()?;
  let is_routable =
    |peer: &Peer| peer.store_id != 0 && !peer.is_witness && peer.role != PeerRole::Learner as i32;
  let leader_id = head.meta.leader.as_ref().map(|peer| peer.id);
  let mut candidate_li: Vec<Peer> = head
    .meta
    .peer_li
    .iter()
    .copied()
    .filter(|peer| is_routable(peer) && peer.store_id != primary_store_id)
    .collect();
  if let Some(leader) = head
    .meta
    .leader
    .filter(|peer| is_routable(peer) && peer.store_id != primary_store_id)
    && !candidate_li
      .iter()
      .any(|peer| peer.store_id == leader.store_id)
  {
    candidate_li.push(leader);
  }
  candidate_li.sort_by_key(|peer| {
    let score = transport.health_score(peer.store_id).unwrap_or(1);
    let is_slow = score > 1;
    let is_leader = Some(peer.id) == leader_id;
    (is_slow, is_leader, score)
  });
  for cand in candidate_li {
    let target_store = cand.store_id;
    let mut peer_li = Vec::with_capacity(entry_li.len());
    let mut all_covered = true;
    for entry in entry_li {
      let matched = entry
        .meta
        .peer_li
        .iter()
        .copied()
        .find(|peer| is_routable(peer) && peer.store_id == target_store)
        .or_else(|| {
          entry
            .meta
            .leader
            .filter(|peer| is_routable(peer) && peer.store_id == target_store)
        });
      let Some(peer) = matched else {
        all_covered = false;
        break;
      };
      peer_li.push(peer);
    }
    if all_covered {
      return Some((target_store, peer_li));
    }
  }
  None
}
