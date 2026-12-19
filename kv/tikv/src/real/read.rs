//! Point and range reads, scans, lock probes, heartbeats and safe-ts queries.

use std::{cell::RefCell, mem::take, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget, next_key};
use anydb_grpc::{GrpcError, sched::OLTP_GROUP};
use anydb_kv_proto::{kvrpcpb, path, tikvpb};
use hio::try_spawn_local_in;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  BATCH_GET_REGION_CONCURRENCY, TiKvClient, clamp_region_end,
  retry_mode::RequestRound,
  route::{
    KvRoute, ReadRoute, pick_batch_get, pick_buffer_batch_get, pick_get, pick_scan,
    pick_txn_heartbeat, with_source,
  },
  step_regroup,
  support::select_stale_peer_pair,
};
use crate::{
  backend::{BufferGetReq, GetReq, HeartbeatReq, KeyLi, PairLi, ScanReq, ValueLi},
  copr::CoprBatch,
  error::{KvError, KvResult, LockedKey},
  join::JoinGuard,
  keyspace::KeyspaceCodec,
  lock::ResolvedLockCache,
  region::RegionMeta,
  transport::is_conn_gone,
  txn::ReadMode,
};

/// Key/value pairs returned by one region read.
type RegionPairLi = Vec<(Vec<u8>, Vec<u8>)>;

/// Output projection of one scan row.
///
/// The projection controls the wire `key_only` flag and converts each raw
/// physical row, so key-only and value scans share routing, retry, accounting
/// and boundary advancement without sharing a result type.
pub(super) trait ScanProjection {
  /// Wire `key_only` request flag.
  const KEY_ONLY: bool;
  /// Proven upper bound of one physical row width, or `None` when the
  /// projection carries unbounded values.
  const ROW_BYTE_MAX: Option<usize>;
  /// One projected row.
  type Out;

  /// Converts one physical row into its logical output.
  fn convert(keyspace: &KeyspaceCodec, key: &[u8], value: Vec<u8>) -> KvResult<Self::Out>;

  /// Logical key of one projected row.
  fn out_key(out: &Self::Out) -> &[u8];

  /// Payload bytes of one projected row.
  fn out_byte(out: &Self::Out) -> usize;
}

/// Projection keeping full values, where an empty vector is a stored value.
pub(super) struct PairProj;

impl ScanProjection for PairProj {
  const KEY_ONLY: bool = false;
  const ROW_BYTE_MAX: Option<usize> = None;
  type Out = (Vec<u8>, Vec<u8>);

  fn convert(keyspace: &KeyspaceCodec, key: &[u8], value: Vec<u8>) -> KvResult<Self::Out> {
    Ok((keyspace.strip_key(key)?.to_vec(), value))
  }

  fn out_key(out: &Self::Out) -> &[u8] {
    &out.0
  }

  fn out_byte(out: &Self::Out) -> usize {
    out.0.len().saturating_add(out.1.len())
  }
}

/// Projection keeping only keys.
pub(super) struct KeyProj;

impl ScanProjection for KeyProj {
  const KEY_ONLY: bool = true;
  const ROW_BYTE_MAX: Option<usize> = Some(SCAN_KEY_BYTE_MAX);
  type Out = Vec<u8>;

  fn convert(keyspace: &KeyspaceCodec, key: &[u8], _value: Vec<u8>) -> KvResult<Self::Out> {
    Ok(keyspace.strip_key(key)?.to_vec())
  }

  fn out_key(out: &Self::Out) -> &[u8] {
    out
  }

  fn out_byte(out: &Self::Out) -> usize {
    out.len()
  }
}

/// Largest number of rows issued by one region scan request.
///
/// The caller's `ScanReq::limit` is the logical result size; one region RPC
/// must stay bounded independently so an unbounded directory request never
/// asks a single region for billions of slots.
pub(super) const SCAN_REQ_ROW_MAX: u32 = 256;
/// Key and value byte budget observed by one region scan request.
pub(super) const SCAN_REQ_BYTE_MAX: usize = 1_usize << 20;
/// gRPC status code for a rejected oversized message.
const STATUS_RESOURCE_EXHAUSTED: i32 = 8;
/// Explicit failure when one single-row scan response still exceeds the
/// gRPC message limit.
pub(super) const SCAN_RESPONSE_TOO_LARGE: &str =
  "scan response exceeds the gRPC message size limit at one row";
/// TiKV's default `storage.max_key_size`, the proven physical key width
/// ceiling enforced on every stored key.
const SCAN_KEY_BYTE_MAX: usize = 8 * 1024;
/// Conservative framing bytes reserved for the response envelope itself.
const SCAN_RESP_PROTO_OVERHEAD: usize = 4 * 1024;
/// Conservative protobuf framing bytes per key/value row.
const SCAN_ROW_PROTO_OVERHEAD: usize = 64;
/// Largest number of scan commands one store batch carries.
const SCAN_MULTI_CMD_MAX: usize = 64;
/// Largest number of store batches in flight for one multi-range scan.
const SCAN_MULTI_BATCH_CONCURRENCY: usize = 16;

/// Computes the row count of one region scan request within `byte_max` bytes.
///
/// The count comes from the projection's proven row width ceiling plus fixed
/// protocol overhead, never from previously observed rows. A projection with
/// an unbounded value uses the fixed batch [`SCAN_REQ_ROW_MAX`]: its page bytes
/// are truncated by the caller and an oversized response shrinks the request
/// limit on the next attempt.
pub(super) fn scan_req_limit<P: ScanProjection>(remaining: u32, byte_max: usize) -> u32 {
  let row_cap = match P::ROW_BYTE_MAX {
    None => SCAN_REQ_ROW_MAX,
    Some(row_byte_max) => {
      let usable = byte_max
        .min(SCAN_REQ_BYTE_MAX)
        .saturating_sub(SCAN_RESP_PROTO_OVERHEAD);
      let row_byte = row_byte_max.saturating_add(SCAN_ROW_PROTO_OVERHEAD);
      let fit = usable / row_byte.max(1);
      u32::try_from(fit).map_or(SCAN_REQ_ROW_MAX, |cnt| cnt.min(SCAN_REQ_ROW_MAX))
    }
  };
  remaining.min(row_cap).max(1)
}

/// Whether a transport failure reports that one gRPC message exceeded the
/// configured size limit.
pub(super) fn is_message_too_large(error: &KvError) -> bool {
  match error {
    KvError::Grpc(GrpcError::Protocol(msg)) => matches!(
      *msg,
      "response frame exceeds max_decode_byte_cnt"
        | "decompressed response exceeds max_decode_byte_cnt"
        | "message too large"
        | "frame exceeds maximum size"
    ),
    KvError::Grpc(GrpcError::Status(status)) => {
      if status.code != STATUS_RESOURCE_EXHAUSTED {
        return false;
      }
      let message = status.message.to_ascii_lowercase();
      message.is_empty()
        || message.contains("large")
        || message.contains("exceed")
        || message.contains("length")
        || message.contains("size")
    }
    _ => false,
  }
}

/// Builds the explicit failure for a one-row scan response that still exceeds
/// the gRPC message limit.
pub(super) fn scan_response_too_large() -> KvError {
  KvError::Grpc(GrpcError::Protocol(SCAN_RESPONSE_TOO_LARGE))
}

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
  /// Reads one batch of keys in the caller-selected routing mode.
  ///
  /// A replica that is not ready surfaces [`KvError::DataNotReady`] to the
  /// caller; the read never silently changes its mode to the leader, because
  /// that would turn a configured follower or `RcCheckTs` read into an
  /// unrelated consistency level.
  pub(super) async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    self.get_mode(&req, req.mode).await
  }

  /// Scans one range in the caller-selected routing mode.
  ///
  /// An unready replica is propagated instead of being retried on the leader.
  pub(super) async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.scan_mode::<PairProj>(&req, req.mode).await
  }

  /// Scans one range in descending order in the caller-selected routing mode.
  ///
  /// An unready replica is propagated instead of being retried on the leader.
  pub(super) async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.scan_mode_reverse::<PairProj>(&req, req.mode).await
  }

  /// Scans one range returning only keys in the caller-selected routing mode.
  pub(super) async fn scan_key(&self, req: ScanReq) -> KvResult<KeyLi> {
    self.scan_mode::<KeyProj>(&req, req.mode).await
  }

  /// Scans one descending range returning only keys.
  pub(super) async fn scan_key_reverse(&self, req: ScanReq) -> KvResult<KeyLi> {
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
      self.record_usage(request_source, resp.exec_detail_v2.as_deref());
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
          pair_li.push((key, value));
        }
      }
      if resolve_li.is_empty() {
        return Ok(pair_li);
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
  pub(super) async fn get_mode(&self, req: &GetReq, mode: ReadMode) -> KvResult<ValueLi> {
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
  pub(super) async fn get_one(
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
        self.record_usage(
          req.request_source.as_deref(),
          resp.exec_detail_v2.as_deref(),
        );
        return Ok((!resp.not_found).then_some(resp.value));
      }
    }
  }

  /// Reads several logical keys, resolving every key once and fanning the
  /// resulting `BatchGet` requests out per region concurrently.
  pub(super) async fn get_many(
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

  pub(super) async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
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
        self.record_usage(
          req.request_source.as_deref(),
          resp.exec_detail_v2.as_deref(),
        );
        for pair in resp.pair_li {
          if let Some(error) = pair.error {
            return Err(Self::key_error(error));
          }
          let logical = self.keyspace.strip_key(&pair.key)?;
          value_by_key.insert(logical.to_vec(), pair.value);
        }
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

  pub(super) async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    let conn = self.transport.store_conn_within(store_id, budget).await?;
    // Always scope the query to the caller's keyspace: an unbounded safe-ts
    // request would leak the cross-keyspace minimum into this handle.
    let packed = self.keyspace.pack_range(start, end);
    let range = Some(kvrpcpb::KeyRange {
      start_key: packed.start,
      end_key: packed.end,
    });
    let req = kvrpcpb::StoreSafeTsRequest { key_range: range };
    let resp: kvrpcpb::StoreSafeTsResponse = match conn
      .channel
      .unary(path::tikv::GET_STORE_SAFE_TS, &req, budget, now)
      .await
    {
      Ok(resp) => resp,
      Err(error) => {
        if is_conn_gone(&error) {
          self.transport.evict_store(store_id);
        }
        return Err(error.into());
      }
    };
    Ok(resp.safe_ts)
  }

  /// Scans several ranges at one snapshot with per-store batched requests.
  ///
  /// Ranges of the same store share one bounded `BatchCommands` round trip.
  /// A range that hits a region or lock error is retried by the ordinary scan
  /// path from its own cursor, so completed ranges keep their results.
  pub(super) async fn scan_multi(&self, req_li: Vec<ScanReq>) -> KvResult<Vec<PairLi>> {
    if req_li.is_empty() {
      return Ok(Vec::new());
    }
    if req_li.len() == 1 {
      let req = req_li.into_iter().next().expect("single scan request");
      return Ok(vec![self.scan_mode::<PairProj>(&req, req.mode).await?]);
    }
    let base = &req_li[0];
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
            self.record_usage(Some(source.as_str()), None);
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
              if state.out.len() >= usize::try_from(state.limit).unwrap_or(usize::MAX) {
                state.done = true;
                break;
              }
            }
            if let Some(error) = fatal {
              state.done = true;
              err_li[range_idx] = Some(error);
              continue;
            }
            if retry {
              fallback_li.push(range_idx);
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

  /// Scans one range under an explicit routing mode.
  ///
  /// Regions are resolved one at a time from the cursor, so a range spanning
  /// more regions than the cache capacity still completes instead of failing
  /// the `split_range` whole-range check.
  pub(super) async fn scan_mode<P: ScanProjection>(
    &self,
    req: &ScanReq,
    mode: ReadMode,
  ) -> KvResult<Vec<P::Out>> {
    if req.limit == 0 {
      return Ok(Vec::new());
    }
    let range = self.keyspace.pack_range(&req.begin, &req.end);
    let mut out = Vec::new();
    let mut cursor = range.start.clone();
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let mut regrouped = 0_u32;
    let mut round = RequestRound::new(req.budget, self.abort());
    let mut row_cap = SCAN_REQ_ROW_MAX;
    'region: while cursor < range.end {
      if out.len() >= req.limit as usize {
        break;
      }
      let meta = self.region_for_async_with(&cursor, req.budget).await?;
      let region_end = clamp_region_end(&meta.end_key, &range.end);
      if region_end <= cursor {
        break;
      }
      let mut region_cursor = cursor.clone();
      loop {
        let mut progressed = false;
        let taken = u32::try_from(out.len()).unwrap_or(u32::MAX);
        let remaining_limit = req.limit.saturating_sub(taken);
        if remaining_limit == 0 {
          break 'region;
        }
        let issued_limit = scan_req_limit::<P>(remaining_limit, SCAN_REQ_BYTE_MAX).min(row_cap);
        let resp: kvrpcpb::ScanResponse = match self
          .kv_retry(
            KvRoute::new(&meta, req.ts, mode)
              .regroup()
              .at(&region_cursor)
              .busy_threshold_ms(req.busy_threshold_ms),
            req.budget,
            |ctx| {
              let mut ctx = ctx;
              ctx.busy_threshold_ms = req.busy_threshold_ms;
              ctx.not_fill_cache = req.not_fill_cache;
              ctx.request_source = req.request_source.to_string();
              tikvpb::batch_req::Cmd::Scan(kvrpcpb::ScanRequest {
                context: Some(ctx),
                start_key: region_cursor.clone(),
                limit: issued_limit,
                version: req.ts,
                key_only: P::KEY_ONLY,
                reverse: false,
                end_key: region_end.clone(),
                sample_step: 0,
              })
            },
            pick_scan,
            &lock_cache,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            if is_message_too_large(&error) {
              if issued_limit <= 1 {
                return Err(scan_response_too_large());
              }
              row_cap = (issued_limit / 2).max(1);
              continue;
            }
            step_regroup(error, &mut regrouped)?;
            // Keep the rows already read: restart from the last scanned key
            // instead of rescanning the whole region head.
            cursor = region_cursor.clone();
            continue 'region;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          cursor = region_cursor.clone();
          continue 'region;
        }
        if let Some(error) = resp.error {
          match Self::key_error(error) {
            KvError::KeyLocked(lock) => {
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
        // `ScanResponse` carries no execution details in the TiKV 9 KV
        // protocol, so a scan only contributes its request source.
        self.record_usage(Some(req.request_source.as_str()), None);
        let mut retry = false;
        let pair_cnt = resp.pair_li.len();
        for pair in resp.pair_li {
          if let Some(error) = pair.error {
            match Self::key_error(error) {
              KvError::KeyLocked(lock) => {
                let lock = *lock;
                self
                  .resolve_locked(&lock_cache, &lock, req.budget, Instant::now())
                  .await?;
                if !round.advance() {
                  return Err(KvError::KeyLocked(Box::new(lock)));
                }
                round.pause().await?;
                retry = true;
                break;
              }
              other => return Err(other),
            }
          }
          region_cursor = next_key(&pair.key);
          out.push(P::convert(&self.keyspace, &pair.key, pair.value)?);
          progressed = true;
        }
        if progressed {
          round = RequestRound::new(req.budget, self.abort());
          regrouped = 0;
        }
        if retry {
          continue;
        }
        if out.len() >= req.limit as usize {
          break 'region;
        }
        if (pair_cnt as u32) < issued_limit || region_cursor >= region_end {
          break;
        }
      }
      if region_end >= range.end {
        break;
      }
      cursor = region_end;
      round = RequestRound::new(req.budget, self.abort());
      regrouped = 0;
    }
    Ok(out)
  }

  /// Scans one range in descending key order under an explicit routing mode.
  ///
  /// The upper region is located through `find_before` and every following
  /// step walks one region down, keeping only one region resident at a time.
  pub(super) async fn scan_mode_reverse<P: ScanProjection>(
    &self,
    req: &ScanReq,
    mode: ReadMode,
  ) -> KvResult<Vec<P::Out>> {
    if req.limit == 0 {
      return Ok(Vec::new());
    }
    let range = self.keyspace.pack_range(&req.begin, &req.end);
    if range.start >= range.end {
      return Ok(Vec::new());
    }
    let mut upper = range.end.clone();
    let mut out = Vec::new();
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let mut regrouped = 0_u32;
    let mut round = RequestRound::new(req.budget, self.abort());
    let mut row_cap = SCAN_REQ_ROW_MAX;
    'region: while range.start < upper {
      if out.len() >= req.limit as usize {
        break;
      }
      let meta = self
        .region_before_async_with(&upper, &range.start, req.budget)
        .await?;
      let region_lower = meta.start_key.clone().max(range.start.clone());
      // Route metadata may cross the keyspace bounds; the read itself stays
      // clipped to the requested keyspace range.
      let mut region_upper = upper.clone();
      if region_upper <= region_lower {
        return Err(KvError::RegionError(
          "reverse scan region does not cover upper bound",
        ));
      }
      loop {
        let mut progressed = false;
        let taken = u32::try_from(out.len()).unwrap_or(u32::MAX);
        let remaining_limit = req.limit.saturating_sub(taken);
        if remaining_limit == 0 {
          break 'region;
        }
        let issued_limit = scan_req_limit::<P>(remaining_limit, SCAN_REQ_BYTE_MAX).min(row_cap);
        let resp: kvrpcpb::ScanResponse = match self
          .kv_retry(
            KvRoute::new(&meta, req.ts, mode)
              .regroup()
              // `region_upper` is exclusive and may equal the next region's
              // start; route by an in-range key so a split retry lands on the
              // region actually holding the requested rows.
              .at(&region_lower)
              .busy_threshold_ms(req.busy_threshold_ms),
            req.budget,
            |ctx| {
              let mut ctx = ctx;
              ctx.busy_threshold_ms = req.busy_threshold_ms;
              ctx.not_fill_cache = req.not_fill_cache;
              ctx.request_source = req.request_source.to_string();
              tikvpb::batch_req::Cmd::Scan(kvrpcpb::ScanRequest {
                context: Some(ctx),
                start_key: region_upper.clone(),
                limit: issued_limit,
                version: req.ts,
                key_only: P::KEY_ONLY,
                reverse: true,
                end_key: region_lower.clone(),
                sample_step: 0,
              })
            },
            pick_scan,
            &lock_cache,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            if is_message_too_large(&error) {
              if issued_limit <= 1 {
                return Err(scan_response_too_large());
              }
              row_cap = (issued_limit / 2).max(1);
              continue;
            }
            step_regroup(error, &mut regrouped)?;
            // Descending scan: the next attempt resumes below the last row.
            upper = region_upper.clone();
            continue 'region;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          upper = region_upper.clone();
          continue 'region;
        }
        if let Some(error) = resp.error {
          match Self::key_error(error) {
            KvError::KeyLocked(lock) => {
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
        // `ScanResponse` carries no execution details in the TiKV 9 KV
        // protocol, so a scan only contributes its request source.
        self.record_usage(Some(req.request_source.as_str()), None);
        let mut retry = false;
        let pair_cnt = resp.pair_li.len();
        for pair in resp.pair_li {
          if let Some(error) = pair.error {
            match Self::key_error(error) {
              KvError::KeyLocked(lock) => {
                let lock = *lock;
                self
                  .resolve_locked(&lock_cache, &lock, req.budget, Instant::now())
                  .await?;
                if !round.advance() {
                  return Err(KvError::KeyLocked(Box::new(lock)));
                }
                round.pause().await?;
                retry = true;
                break;
              }
              other => return Err(other),
            }
          }
          region_upper = pair.key.to_vec();
          out.push(P::convert(&self.keyspace, &pair.key, pair.value)?);
          progressed = true;
        }
        if progressed {
          round = RequestRound::new(req.budget, self.abort());
          regrouped = 0;
        }
        if retry {
          continue;
        }
        if out.len() >= req.limit as usize {
          break 'region;
        }
        if (pair_cnt as u32) < issued_limit || region_upper <= region_lower {
          break;
        }
      }
      upper = region_lower;
      round = RequestRound::new(req.budget, self.abort());
      regrouped = 0;
    }
    Ok(out)
  }

  pub(super) async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    let primary = self.keyspace.pack_key(&req.primary);
    let meta = self.region_for_async_with(&primary, req.budget).await?;
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let call = kvrpcpb::TxnHeartBeatRequest {
      context: None,
      primary_lock: primary,
      start_version: req.start_ts,
      advise_lock_ttl: req.ttl,
      min_commit_ts: 0,
      is_txn_file: false,
    };
    let resp: kvrpcpb::TxnHeartBeatResponse = self
      .kv_retry(
        KvRoute::new(&meta, 0, ReadMode::Leader).at(&call.primary_lock),
        req.budget,
        |ctx| {
          let mut attempt = call.clone();
          attempt.context = Some(ctx);
          tikvpb::batch_req::Cmd::TxnHeartBeat(attempt)
        },
        pick_txn_heartbeat,
        &lock_cache,
      )
      .await?;
    if let Some(error) = resp.region_error {
      return Err(self.region_error(&meta, error));
    }
    if let Some(error) = resp.error {
      return Err(Self::key_error(error));
    }
    Ok(resp.lock_ttl)
  }
}

/// Copies RTT and usage counters from one response.
pub(super) fn sample_detail(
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
pub(super) fn sample_rtt(out: &mut CoprBatch, detail: Option<&kvrpcpb::ExecDetailsV2>) {
  out.rtt_us = out.rtt_us.max(response_rtt(detail));
}

/// Measured wall-clock round trip of one response, in microseconds.
pub(super) fn response_rtt(detail: Option<&kvrpcpb::ExecDetailsV2>) -> u64 {
  detail
    .and_then(|detail| detail.time_detail_v2.as_ref())
    .map_or(0, |time| time.total_rpc_wall_time_ns / 1_000)
}

/// Applies one RTT sample from the response details.
///
/// Slow-node backoff is driven by `BatchCmdMux` health feedback alone, so the
/// coprocessor path never replays a cached slow score into the window. The
/// sample is the latency of the RPC that just completed, not the cumulative
/// maximum of the whole dispatch.
pub(super) fn record_window(window: &AdaptiveWindow, rtt_us: u64) {
  window.record_feedback(None, 1, rtt_us);
}
