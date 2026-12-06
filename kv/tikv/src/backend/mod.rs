//! Backend abstraction shared by the real TiKV client and the mock cluster.

mod req;

use core::{future::Future, pin::Pin};
use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_flow::{AdaptiveWindow, WindowCfg};
use enum_dispatch::enum_dispatch;
use ihash::HashSet;
pub use req::*;

use crate::{
  copr::CoprBatch,
  error::KvResult,
  keyspace::KeyspaceCodec,
  mock::MockTiKvClient,
  real::TiKvClient,
  region::{RegionMeta, RegionSplitLi},
  txn::MutationEntry,
};

/// Encoded key/value pair list.
pub type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

/// Optional value list aligned with a key list.
pub type ValueLi = Vec<Option<Vec<u8>>>;

/// Appends the routes of one region piece, split at its bucket boundaries.
///
/// Large regions are split at their bucket boundaries so each coprocessor task
/// stays small and can be scheduled independently.
pub(crate) fn push_route_li(out: &mut Vec<Route>, meta: &RegionMeta, begin: Vec<u8>, end: Vec<u8>) {
  match meta.bucket.as_ref() {
    Some(bucket) if !bucket.key_li.is_empty() => {
      for (start, end) in bucket.sub_range_li(&begin, &end) {
        out.push(Route {
          start,
          end,
          region_id: meta.id,
          store_id: meta.store_id,
        });
      }
    }
    _ => out.push(Route {
      start: begin,
      end,
      region_id: meta.id,
      store_id: meta.store_id,
    }),
  }
}

/// Converts one region split into routes in ascending order.
pub(crate) fn route_li_from_split(split_li: RegionSplitLi) -> Vec<Route> {
  let mut out = Vec::new();
  for (meta, start, end) in split_li {
    push_route_li(&mut out, &meta, start, end);
  }
  out
}

/// Builds and boxes one client future on a transient helper frame.
///
/// A concrete client can return a generator hundreds of kilobytes deep. When
/// an async body constructs such a future inline, the debug layout reserves
/// that slot in the caller's poll frame and keeps it live across the await.
/// Routing the construction through this non-inlined helper moves the large
/// temporary onto a frame that is popped once the future is boxed, so the
/// transaction state machines only retain an eight-byte pointer.
#[inline(never)]
pub(crate) fn boxed_fut<F, Fut>(make: F) -> Pin<Box<Fut>>
where
  F: FnOnce() -> Fut,
  Fut: Future,
{
  Box::pin(make())
}

/// Identity and routing facts shared by every backend.
#[enum_dispatch]
pub trait KvIdentity {
  /// Configured API v2 keyspace.
  fn keyspace(&self) -> &KeyspaceCodec;
  /// Cluster identifier reported by PD.
  fn cluster_id(&self) -> u64;
}

/// Raw two-phase-commit RPCs driven only by the transaction kernel.
///
/// Keeping the Percolator surface out of [`KvClient`] means the coprocessor,
/// CDC and executor layers that never own a transaction cannot accidentally
/// reach it. A client is a cheap single-core handle: transactions clone it to
/// drive background heartbeats and phase-two requests, so every implementation
/// is `Clone` and owns no borrowed state.
pub trait KvTxnRpc: KvIdentity + Clone + 'static {
  /// Prewrites every buffered mutation.
  fn prewrite(&self, req: PrewriteReq) -> impl Future<Output = KvResult<PrewriteResp>>;

  /// Commits one batch of keys.
  fn commit(&self, req: CommitReq) -> impl Future<Output = KvResult<CommitResp>>;

  /// Rolls back one batch of keys.
  fn rollback(&self, req: RollbackReq) -> impl Future<Output = KvResult<()>>;

  /// Acquires pessimistic locks.
  fn pessimistic_lock(
    &self,
    req: PessimisticReq,
  ) -> impl Future<Output = KvResult<PessimisticResp>>;

  /// Rolls back pessimistic locks.
  fn pessimistic_rollback(&self, req: RollbackReq) -> impl Future<Output = KvResult<()>>;

  /// Probes the secondary locks of an async-commit transaction.
  fn check_secondary_lock(
    &self,
    req: CheckSecondaryReq,
  ) -> impl Future<Output = KvResult<CheckSecondaryResp>>;

  /// Reads the status of one transaction through its primary key.
  fn check_txn_status(
    &self,
    req: CheckTxnStatusReq,
  ) -> impl Future<Output = KvResult<CheckTxnStatusResp>>;

  /// Resolves the locks of one transaction.
  fn resolve_lock(&self, req: ResolveLockReq) -> impl Future<Output = KvResult<()>>;

  /// Renews a transaction lease.
  fn heartbeat(&self, req: HeartbeatReq) -> impl Future<Output = KvResult<u64>>;

  /// Persists one pipelined DML chunk.
  fn flush(&self, req: FlushReq) -> impl Future<Output = KvResult<()>>;

  /// Reads values already flushed by the transaction.
  fn buffer_get(&self, req: BufferGetReq) -> impl Future<Output = KvResult<ValueLi>>;
}

/// Every non-transactional operation the coprocessor and CDC layers need.
pub trait KvClient: KvIdentity + KvTxnRpc {
  /// Allocates one timestamp.
  fn tso(&self) -> impl Future<Output = KvResult<u64>>;

  /// Reads one batch of keys.
  fn get(&self, req: GetReq) -> impl Future<Output = KvResult<ValueLi>>;

  /// Scans one range.
  fn scan(&self, req: ScanReq) -> impl Future<Output = KvResult<PairLi>>;

  /// Scans one range in descending key order.
  fn scan_reverse(&self, req: ScanReq) -> impl Future<Output = KvResult<PairLi>>;

  /// Queries the minimal resolved safe timestamp of one store over `[start, end)`.
  fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> impl Future<Output = KvResult<u64>>;

  /// Runs one coprocessor request.
  fn coprocessor(&self, req: CoprReq) -> impl Future<Output = KvResult<CoprBatch>>;

  /// Destroys one guarded physical range.
  fn destroy_range(&self, req: DestroyReq) -> impl Future<Output = KvResult<()>>;

  /// Splits one physical range across the region cache.
  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route>;

  /// Adaptive concurrency window of one store.
  ///
  /// A real transport shares the window with its `BatchCmdMux` feedback, so
  /// the coprocessor and KV paths throttle one store with one estimator. A
  /// backend without a shared transport gets a private window.
  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    let _ = store_id;
    Rc::new(AdaptiveWindow::new(WindowCfg::new()))
  }

  /// Whether a coprocessor request needs the protobuf-encoded plan.
  ///
  /// The in-memory simulator executes the Rust-level plan and never reads
  /// `CoprReq::dag_data`, so encoding it there is pure overhead on the hot
  /// path.
  #[inline]
  fn uses_encoded_plan(&self) -> bool {
    true
  }

  /// Routes the contiguous covered prefix of `[start, end)`.
  ///
  /// The default backend routes the whole range synchronously and truncates
  /// the result to the first `max_region` contiguous pieces, so a mock whose
  /// routing is complete by construction needs no override.
  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    let mut out = Vec::new();
    let mut cursor = start.to_vec();
    for route in self.route(start, end) {
      if route.start.as_slice() != cursor.as_slice() {
        break;
      }
      cursor = route.end.clone();
      out.push(route);
      if out.len() >= max_region {
        break;
      }
    }
    out
  }

  /// Routes the contiguous covered suffix of `[lower, upper)` in descending
  /// region order.
  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    let mut out = Vec::new();
    let mut cursor = upper.to_vec();
    for route in self.route(lower, upper).into_iter().rev() {
      if route.end.as_slice() != cursor.as_slice() {
        break;
      }
      cursor = route.start.clone();
      out.push(route);
      if out.len() >= max_region {
        break;
      }
    }
    out
  }

  /// Warms routing metadata for the covered prefix of `[start, end)`.
  ///
  /// The default backend is complete by construction, so this is a no-op.
  fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
  ) -> impl Future<Output = KvResult<()>> {
    let _ = (start, end, max_region);
    async { Ok(()) }
  }

  /// Warms routing metadata for the covered suffix of `[lower, upper)`.
  ///
  /// The default backend is complete by construction, so this is a no-op.
  fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
  ) -> impl Future<Output = KvResult<()>> {
    let _ = (lower, upper, max_region);
    async { Ok(()) }
  }

  /// Number of distinct regions covering the routing probe.
  ///
  /// The probe is keyed by logical mutations, so the default packs every key
  /// and counts the regions the backend routes the whole range through.
  /// Returns `usize::MAX` when routing is unknown so the caller can warm it
  /// through PD first. A backend with an authoritative cache overrides the
  /// walk to answer in one pass.
  fn region_cnt(&self, route_li: &[MutationEntry]) -> usize {
    if route_li.is_empty() {
      return usize::MAX;
    }
    let mut begin: Option<Vec<u8>> = None;
    let mut end: Option<Vec<u8>> = None;
    for entry in route_li {
      let physical = self.keyspace().pack_key(&entry.key);
      if begin.as_ref().is_none_or(|cur| physical < *cur) {
        begin = Some(physical.clone());
      }
      if end.as_ref().is_none_or(|cur| physical >= *cur) {
        end = Some(physical);
      }
    }
    let (Some(begin), Some(mut end)) = (begin, end) else {
      return usize::MAX;
    };
    end.push(0);
    let id_set: HashSet<u64> = self
      .route(&begin, &end)
      .into_iter()
      .map(|route| route.region_id)
      .collect();
    if id_set.is_empty() {
      usize::MAX
    } else {
      id_set.len().max(1)
    }
  }

  /// Warms routing metadata for the probe and reports the region count.
  ///
  /// The default backend is complete by construction, so it answers directly;
  /// clients that resolve regions through PD override the walk.
  fn warm_region_cnt(&self, route_li: &[MutationEntry]) -> impl Future<Output = KvResult<usize>> {
    let cnt = self.region_cnt(route_li);
    async move { Ok(cnt) }
  }
}

/// Backend selected at connect time.
#[derive(Clone)]
#[enum_dispatch(KvIdentity)]
pub enum KvBackend {
  /// Real TiKV cluster over gRPC.
  TiKv(TiKvClient),
  /// Deterministic in-memory simulator.
  Mock(MockTiKvClient),
}

/// Dispatches one async backend call through a boxed client future.
///
/// The concrete real and mock client futures are large, deeply nested
/// generators. Awaiting them unboxed would embed that union in every caller
/// state machine and in every spawned task that touches the backend, so the
/// transaction kernel, the SQL executor and the heartbeat task would each carry
/// hundreds of kilobytes of stack. Boxing right here keeps every downstream
/// future bounded without changing the client contract.
macro_rules! dispatch_boxed {
  ($backend:expr, |$client:ident| $call:expr) => {
    match $backend {
      KvBackend::TiKv($client) => Box::pin($call).await,
      KvBackend::Mock($client) => Box::pin($call).await,
    }
  };
}

impl KvTxnRpc for KvBackend {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    dispatch_boxed!(self, |client| client.prewrite(req))
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    dispatch_boxed!(self, |client| client.commit(req))
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    dispatch_boxed!(self, |client| client.rollback(req))
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    dispatch_boxed!(self, |client| client.pessimistic_lock(req))
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    dispatch_boxed!(self, |client| client.pessimistic_rollback(req))
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    dispatch_boxed!(self, |client| client.check_secondary_lock(req))
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    dispatch_boxed!(self, |client| client.check_txn_status(req))
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    dispatch_boxed!(self, |client| client.resolve_lock(req))
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    dispatch_boxed!(self, |client| client.heartbeat(req))
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    dispatch_boxed!(self, |client| client.flush(req))
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    dispatch_boxed!(self, |client| client.buffer_get(req))
  }
}

impl KvClient for KvBackend {
  async fn tso(&self) -> KvResult<u64> {
    dispatch_boxed!(self, |client| client.tso())
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    dispatch_boxed!(self, |client| client.get(req))
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    dispatch_boxed!(self, |client| client.scan(req))
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    dispatch_boxed!(self, |client| client.scan_reverse(req))
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    dispatch_boxed!(self, |client| client
      .get_store_safe_ts(store_id, start, end, budget, now))
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    dispatch_boxed!(self, |client| client.coprocessor(req))
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    dispatch_boxed!(self, |client| client.destroy_range(req))
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    match self {
      Self::TiKv(client) => client.route(start, end),
      Self::Mock(client) => client.route(start, end),
    }
  }

  fn uses_encoded_plan(&self) -> bool {
    match self {
      Self::TiKv(client) => client.uses_encoded_plan(),
      Self::Mock(client) => client.uses_encoded_plan(),
    }
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    match self {
      Self::TiKv(client) => client.window(store_id),
      Self::Mock(client) => client.window(store_id),
    }
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    match self {
      Self::TiKv(client) => client.route_prefix(start, end, max_region),
      Self::Mock(client) => client.route_prefix(start, end, max_region),
    }
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    match self {
      Self::TiKv(client) => client.route_suffix(lower, upper, max_region),
      Self::Mock(client) => client.route_suffix(lower, upper, max_region),
    }
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> KvResult<()> {
    dispatch_boxed!(self, |client| client.warm_prefix(start, end, max_region))
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> KvResult<()> {
    dispatch_boxed!(self, |client| client.warm_suffix(lower, upper, max_region))
  }

  fn region_cnt(&self, route_li: &[MutationEntry]) -> usize {
    match self {
      Self::TiKv(client) => client.region_cnt(route_li),
      Self::Mock(client) => client.region_cnt(route_li),
    }
  }

  async fn warm_region_cnt(&self, route_li: &[MutationEntry]) -> KvResult<usize> {
    dispatch_boxed!(self, |client| client.warm_region_cnt(route_li))
  }
}
