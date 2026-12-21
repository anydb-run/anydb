//! Point, batch and buffered region reads.

use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_grpc::sched::OLTP_GROUP;
use anydb_kv_proto::{kvrpcpb, tikvpb};
use hio::try_spawn_local_in;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  super::{
    BATCH_GET_REGION_CONCURRENCY, TiKvClient,
    retry_mode::RequestRound,
    route::{KvRoute, pick_batch_get, pick_buffer_batch_get, pick_get, with_source},
    step_regroup,
  },
  budget::{KeyProj, PairProj},
};
use crate::{
  backend::{BufferGetReq, GetReq, KeyLi, PairLi, ScanReq, ValueLi},
  error::{KvError, KvResult, LockedKey},
  join::JoinGuard,
  lock::ResolvedLockCache,
  region::RegionMeta,
  txn::ReadMode,
  usage::is_internal,
};

/// Key/value pairs returned by one region read.
type RegionPairLi = Vec<(Vec<u8>, Vec<u8>)>;

/// One concurrent region read of a multi-region `BatchGet`.
struct BatchGetTask {
  /// Region serving the keys.
  meta: Rc<RegionMeta>,
  /// Physical keys of the region.
  key_li: Vec<Vec<u8>>,
  /// Snapshot timestamp.
  ts: u64,
  /// Read routing mode.
  mode: ReadMode,
  /// Remaining statement budget.
  budget: TimeoutBudget,
  /// Metrics label of the request source.
  request_source: Option<LocalHipStr<'static>>,
}

impl TiKvClient {
  /// Adds logical read bytes only when the request belongs to an org bill.
  pub(super) fn record_billed_read_byte(&self, request_source: Option<&str>, byte_cnt: u64) {
    if byte_cnt == 0 || is_internal(request_source) {
      return;
    }
    let mut usage = self.usage.get();
    usage.processed_byte_cnt = usage.processed_byte_cnt.saturating_add(byte_cnt);
    self.usage.set(usage);
  }

  /// Reads one batch of keys in the caller-selected routing mode.
  ///
  /// A replica that is not ready surfaces [`KvError::DataNotReady`] to the
  /// caller; the read never silently changes its mode to the leader, because
  /// that would turn a configured follower or `RcCheckTs` read into an
  /// unrelated consistency level.
  pub(in super::super) async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    self.get_mode(&req, req.mode).await
  }

  /// Scans one range in the caller-selected routing mode.
  ///
  /// An unready replica is propagated instead of being retried on the leader.
  pub(in super::super) async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.scan_mode::<PairProj>(&req, req.mode).await
  }

  /// Scans one range in descending order in the caller-selected routing mode.
  ///
  /// An unready replica is propagated instead of being retried on the leader.
  pub(in super::super) async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.scan_mode_reverse::<PairProj>(&req, req.mode).await
  }

  /// Scans one range returning only keys in the caller-selected routing mode.
  pub(in super::super) async fn scan_key(&self, req: ScanReq) -> KvResult<KeyLi> {
    self.scan_mode::<KeyProj>(&req, req.mode).await
  }

  /// Scans one descending range returning only keys.
  pub(in super::super) async fn scan_key_reverse(&self, req: ScanReq) -> KvResult<KeyLi> {
    self.scan_mode_reverse::<KeyProj>(&req, req.mode).await
  }

  /// Reads one region's key batch, resolving blocking locks.
  async fn batch_get_region(&self, task: &BatchGetTask) -> KvResult<RegionPairLi> {
    let meta = Rc::clone(&task.meta);
    let key_li = &task.key_li;
    let ts = task.ts;
    let mode = task.mode;
    let budget = task.budget;
    let request_source = task.request_source.as_deref();
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let mut round = RequestRound::new(task.budget, self.abort());
    loop {
      let resp: kvrpcpb::BatchGetResponse = self
        .kv_retry(
          KvRoute::new(&meta, ts, mode)
            .regroup()
            .at(key_li.first().map_or(&[][..], |k| k.as_slice())),
          budget,
          |ctx| {
            let req = kvrpcpb::BatchGetRequest {
              context: Some(with_source(ctx, request_source)),
              key_li: key_li.clone(),
              version: ts,
            };
            tikvpb::batch_req::Cmd::BatchGet(req)
          },
          pick_batch_get,
          &lock_cache,
        )
        .await?;
      if let Some(error) = resp.region_error {
        return Err(self.region_error(&meta, error));
      }
      let detail = resp.exec_detail_v2;
      self.record_usage(request_source, detail.as_deref());
      // One round resolves every locked key of the reply before the batch is
      // reissued, instead of resolving one key and resending for each.
      let mut resolve_li: Vec<LockedKey> = Vec::new();
      if let Some(error) = resp.error {
        match Self::key_error(error) {
          KvError::KeyLocked(lock) => resolve_li.push(*lock),
          other => return Err(other),
        }
      }
      let mut pair_li = Vec::with_capacity(resp.pair_li.len());
      let mut fallback_byte = 0_u64;
      if resolve_li.is_empty() {
        for pair in resp.pair_li {
          let kvrpcpb::KvPair { error, key, value } = pair;
          if let Some(error) = error {
            match Self::key_error(error) {
              KvError::KeyLocked(lock) => resolve_li.push(*lock),
              other => return Err(other),
            }
            continue;
          }
          fallback_byte = fallback_byte.saturating_add(
            u64::try_from(key.len().saturating_add(value.len())).unwrap_or(u64::MAX),
          );
          pair_li.push((key, value));
        }
      }
      if resolve_li.is_empty() {
        if detail
          .as_deref()
          .is_none_or(|detail| detail.scan_detail_v2.is_none())
        {
          self.record_billed_read_byte(request_source, fallback_byte);
        }
        self.record_extra_read_rows(
          request_source,
          detail.as_deref(),
          0,
          u64::try_from(pair_li.len()).unwrap_or(u64::MAX),
        );
        return Ok(pair_li);
      }
      // Never pass the `u64::MAX` bypass-TSO sentinel to `CheckTxnStatus`;
      // surface the lock so the caller fetches a real timestamp and retries.
      if ts == u64::MAX
        && let Some(first_lock) = resolve_li.first()
      {
        return Err(KvError::KeyLocked(Box::new(first_lock.clone())));
      }
      for lock in &resolve_li {
        self
          .resolve_locked(&lock_cache, lock, budget, Instant::now())
          .await?;
      }
      let Some(first_lock) = resolve_li.first() else {
        return Ok(pair_li);
      };
      if !round.advance() {
        return Err(KvError::KeyLocked(Box::new(first_lock.clone())));
      }
      round.pause().await?;
    }
  }

  /// Runs one read round with the requested routing mode.
  pub(in super::super) async fn get_mode(&self, req: &GetReq, mode: ReadMode) -> KvResult<ValueLi> {
    match req.key_li.as_slice() {
      [] => Ok(Vec::new()),
      [key] => Ok(vec![self.get_one(key, req, mode).await?]),
      key_li => self.get_many(key_li, req, mode).await,
    }
  }

  /// Reads one logical key without the batch bookkeeping of the multi-key path.
  ///
  /// A hot primary-key point read packs one physical key and sends one `Get`;
  /// the multi-key grouping map and the done set are never allocated.
  pub(in super::super) async fn get_one(
    &self,
    logical_key: &[u8],
    req: &GetReq,
    mode: ReadMode,
  ) -> KvResult<Option<Vec<u8>>> {
    let key = self.keyspace.pack_key(logical_key);
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let mut regrouped = 0_u32;
    let mut round = RequestRound::new(req.budget, self.abort());
    'regroup: loop {
      let meta = self.region_for_async_with(&key, req.budget).await?;
      loop {
        let resp: kvrpcpb::GetResponse = match self
          .kv_retry(
            KvRoute::new(&meta, req.ts, mode).regroup().at(&key),
            req.budget,
            |ctx| {
              let attempt = kvrpcpb::GetRequest {
                context: Some(with_source(ctx, req.request_source.as_deref())),
                key: key.clone(),
                version: req.ts,
              };
              tikvpb::batch_req::Cmd::Get(attempt)
            },
            pick_get,
            &lock_cache,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            step_regroup(error, &mut regrouped)?;
            continue 'regroup;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          continue 'regroup;
        }
        if let Some(error) = resp.error {
          match Self::key_error(error) {
            KvError::KeyLocked(lock) => {
              // Never pass the `u64::MAX` bypass-TSO sentinel to
              // `CheckTxnStatus`; return the lock so the caller fetches a real
              // timestamp and retries with normal lock resolution.
              if req.ts == u64::MAX {
                return Err(KvError::KeyLocked(lock));
              }
              let lock = *lock;
              self
                .resolve_locked(&lock_cache, &lock, req.budget, Instant::now())
                .await?;
              if !round.advance() {
                return Err(KvError::KeyLocked(Box::new(lock)));
              }
              round.pause().await?;
              continue;
            }
            other => return Err(other),
          }
        }
        let detail = resp.exec_detail_v2.as_deref();
        self.record_usage(req.request_source.as_deref(), detail);
        if detail.is_none_or(|detail| detail.scan_detail_v2.is_none()) {
          let value_byte = if resp.not_found { 0 } else { resp.value.len() };
          self.record_billed_read_byte(
            req.request_source.as_deref(),
            u64::try_from(key.len().saturating_add(value_byte)).unwrap_or(u64::MAX),
          );
        }
        let fallback_rows = u64::from(!resp.not_found);
        self.record_extra_read_rows(req.request_source.as_deref(), detail, 0, fallback_rows);
        return Ok((!resp.not_found).then_some(resp.value));
      }
    }
  }

  /// Reads several logical keys, resolving every key once and fanning the
  /// resulting `BatchGet` requests out per region concurrently.
  pub(in super::super) async fn get_many(
    &self,
    logical_li: &[Vec<u8>],
    req: &GetReq,
    mode: ReadMode,
  ) -> KvResult<ValueLi> {
    let physical_li: Vec<Vec<u8>> = logical_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let mut value_by_key: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    'regroup: loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        break;
      }
      let region_map = self.group_by_region_with(remaining, req.budget).await?;
      let mut task_li: Vec<Rc<BatchGetTask>> = Vec::with_capacity(region_map.len());
      for (_, (meta, key_li)) in region_map {
        task_li.push(Rc::new(BatchGetTask {
          meta,
          key_li,
          ts: req.ts,
          mode,
          budget: req.budget,
          request_source: req.request_source.clone(),
        }));
      }
      let mut region_err = None;
      // Bound the number of regions in flight at once. A wide multi-key read
      // over thousands of regions would otherwise spawn one local task per
      // region and exhaust the executor's queue, so each window is drained
      // before the next one is admitted.
      'window: for (window_idx, window) in task_li.chunks(BATCH_GET_REGION_CONCURRENCY).enumerate()
      {
        let mut handle_li = JoinGuard::<(usize, KvResult<RegionPairLi>)>::new();
        let mut result_li: Vec<(usize, KvResult<RegionPairLi>)> = Vec::with_capacity(window.len());
        for (offset, task) in window.iter().enumerate() {
          let position = window_idx
            .saturating_mul(BATCH_GET_REGION_CONCURRENCY)
            .saturating_add(offset);
          let client = self.clone();
          let spawn_task = Rc::clone(task);
          match try_spawn_local_in(OLTP_GROUP, async move {
            (position, client.batch_get_region(&spawn_task).await)
          }) {
            Ok(handle) => handle_li.push(handle),
            // No local executor: run this region on the calling task.
            Err(_) => result_li.push((position, self.batch_get_region(task).await)),
          }
        }
        // Every still-pending handle is aborted on an early return.
        while let Some(joined) = handle_li.join_next().await {
          match joined {
            Ok(completed) => result_li.push(completed),
            Err(_) => result_li.push((
              usize::MAX,
              Err(KvError::RegionError("batch get task failed")),
            )),
          }
        }
        for (position, result) in result_li {
          match result {
            Ok(pair_li) => {
              for (key, value) in pair_li {
                value_by_key.insert(key, value);
              }
              if let Some(task) = task_li.get(position) {
                done_set.extend(task.key_li.iter().cloned());
              }
            }
            Err(error @ KvError::RegionError(_)) if region_err.is_none() => {
              // A split invalidates the region map of every later window, so
              // regroup before admitting another one.
              region_err = Some(error);
              break 'window;
            }
            Err(error) => return Err(error),
          }
        }
      }
      if let Some(error) = region_err {
        step_regroup(error, &mut regrouped)?;
        continue 'regroup;
      }
      break;
    }
    Ok(
      physical_li
        .iter()
        .map(|key| value_by_key.get(key).cloned())
        .collect(),
    )
  }

  pub(in super::super) async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let mut value_by_key: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    'regroup: loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        break;
      }
      let group = self.group_by_region_with(remaining, req.budget).await?;
      for (_, (meta, key_li)) in group {
        let sent_li = key_li.clone();
        let call = kvrpcpb::BufferBatchGetRequest {
          context: None,
          key_li,
          version: req.start_ts,
        };
        let resp: kvrpcpb::BufferBatchGetResponse = match self
          .kv_retry(
            KvRoute::new(&meta, req.start_ts, ReadMode::Leader)
              .regroup()
              .at(sent_li.first().map_or(&[][..], |k| k.as_slice())),
            req.budget,
            |ctx| {
              let mut attempt = call.clone();
              attempt.context = Some(with_source(ctx, req.request_source.as_deref()));
              tikvpb::batch_req::Cmd::BufferBatchGet(attempt)
            },
            pick_buffer_batch_get,
            &lock_cache,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            step_regroup(error, &mut regrouped)?;
            continue 'regroup;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          continue 'regroup;
        }
        if let Some(error) = resp.error {
          return Err(Self::key_error(error));
        }
        let detail = resp.exec_detail_v2;
        self.record_usage(req.request_source.as_deref(), detail.as_deref());
        let fallback_rows = u64::try_from(resp.pair_li.len()).unwrap_or(u64::MAX);
        let mut fallback_byte = 0_u64;
        if detail
          .as_deref()
          .is_none_or(|detail| detail.scan_detail_v2.is_none())
        {
          for pair in &resp.pair_li {
            if pair.error.is_none() {
              fallback_byte = fallback_byte.saturating_add(
                u64::try_from(pair.key.len().saturating_add(pair.value.len())).unwrap_or(u64::MAX),
              );
            }
          }
          self.record_billed_read_byte(req.request_source.as_deref(), fallback_byte);
        }
        for pair in resp.pair_li {
          if let Some(error) = pair.error {
            return Err(Self::key_error(error));
          }
          let logical = self.keyspace.strip_key(&pair.key)?;
          value_by_key.insert(logical.to_vec(), pair.value);
        }
        self.record_extra_read_rows(
          req.request_source.as_deref(),
          detail.as_deref(),
          0,
          fallback_rows,
        );
        done_set.extend(sent_li);
      }
      break;
    }
    Ok(
      req
        .key_li
        .iter()
        .map(|key| value_by_key.get(key).cloned())
        .collect(),
    )
  }
}
