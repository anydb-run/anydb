//! Backend abstraction shared by the real TiKV client and the mock cluster.

mod req;

use core::{future::Future, pin::Pin};
use std::{rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget, WindowCfg};
use enum_dispatch::enum_dispatch;
use ihash::HashSet;
pub use req::*;

use crate::{
  cdc::{CdcSource, GrpcCdcSource},
  copr::CoprBatch,
  error::KvResult,
  keyspace::{KeyspaceCodec, KeyspaceSource},
  pd::{GcPd, PdClient},
  real::TiKvClient,
  region::RegionMeta,
};
#[cfg(feature = "mock")]
use crate::{
  mock::{MockCluster, MockTiKvClient},
  region::RegionSplitLi,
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
#[cfg(feature = "mock")]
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

  /// Whether the server still holds one pessimistic lock of `start_ts`.
  ///
  /// A real cluster detects lock loss through its transaction state and
  /// returns `None`, so the caller falls back to the local lock set. The
  /// in-memory simulator consults its authoritative lock table and answers
  /// `Some(false)` once the lock is gone.
  fn server_holds_lock(&self, key: &[u8], start_ts: u64) -> Option<bool> {
    let _ = (key, start_ts);
    None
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
  fn region_cnt(&self, key_li: &[&[u8]]) -> usize {
    if key_li.is_empty() {
      return usize::MAX;
    }
    let mut begin: Option<Vec<u8>> = None;
    let mut end: Option<Vec<u8>> = None;
    for key in key_li {
      let physical = self.keyspace().pack_key(key);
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
  fn warm_region_cnt(&self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<usize>> {
    let cnt = self.region_cnt(key_li);
    async move { Ok(cnt) }
  }
}

/// Zero-overhead static description of one cluster backend.
///
/// The associated types name the concrete client, keyspace source, GC control
/// plane and CDC source of one deployment. Every consumer binds them as static
/// generics, so the engine keeps monomorphised calls and never allocates a
/// `dyn` vtable.
pub trait ClusterBackend: Clone + 'static {
  /// Transaction and coprocessor client.
  type Kv: KvClient;
  /// PD keyspace resolution source.
  type Keyspace: KeyspaceSource;
  /// PD GC control plane.
  type Gc: GcPd;
  /// Change-data-capture source.
  type Cdc: CdcSource;
}

/// Production cluster backend: TiKV 9, PD 9 and the gRPC CDC stream.
#[derive(Clone, Copy, Debug, Default)]
pub struct TikvCluster;

impl ClusterBackend for TikvCluster {
  type Kv = TiKvClient;
  type Keyspace = PdClient;
  type Gc = PdClient;
  type Cdc = GrpcCdcSource;
}

/// Backend selected at connect time.
#[derive(Clone)]
#[enum_dispatch(KvIdentity)]
pub enum KvBackend {
  /// Real TiKV cluster over gRPC.
  TiKv(TiKvClient),
  /// Deterministic in-memory simulator.
  #[cfg(feature = "mock")]
  Mock(MockTiKvClient),
}

impl KvBackend {
  /// Real TiKV client when this backend is cluster-backed.
  ///
  /// Crates that only depend on `anydb_kv` cannot match the enum exhaustively:
  /// `anydb_kv/mock` is additive and feature unification can enable it without
  /// enabling their own mock feature. These accessors keep every match inside
  /// the crate that owns the feature gate.
  pub fn tikv_client(&self) -> Option<&TiKvClient> {
    match self {
      Self::TiKv(client) => Some(client),
      #[cfg(feature = "mock")]
      Self::Mock(_) => None,
    }
  }

  /// Simulator client when this backend is mock-backed.
  ///
  /// Upstream crates that do not own the `mock` feature cannot match the enum
  /// directly: feature unification may add the `Mock` variant while their own
  /// feature gate stays off. This accessor answers `None` on a real backend
  /// instead of exposing the variant.
  #[cfg(feature = "mock")]
  pub fn mock_client(&self) -> Option<&MockTiKvClient> {
    match self {
      Self::Mock(client) => Some(client),
      Self::TiKv(_) => None,
    }
  }

  /// Simulator cluster when this backend is mock-backed.
  #[cfg(feature = "mock")]
  pub fn mock_cluster(&self) -> Option<&MockCluster> {
    match self {
      Self::Mock(client) => Some(client.cluster()),
      Self::TiKv(_) => None,
    }
  }
}

/// Dispatches one backend call to the concrete client.
///
/// The enum is matched directly instead of routing every future through
/// `Box::pin`: the transaction kernel already boxes the few deeply nested
/// futures it awaits inline, so the uncontended RPC path pays no allocation.
impl KvTxnRpc for KvBackend {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    match self {
      Self::TiKv(client) => client.prewrite(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.prewrite(req).await,
    }
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    match self {
      Self::TiKv(client) => client.commit(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.commit(req).await,
    }
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.rollback(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.rollback(req).await,
    }
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    match self {
      Self::TiKv(client) => client.pessimistic_lock(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.pessimistic_lock(req).await,
    }
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.pessimistic_rollback(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.pessimistic_rollback(req).await,
    }
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    match self {
      Self::TiKv(client) => client.check_secondary_lock(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.check_secondary_lock(req).await,
    }
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    match self {
      Self::TiKv(client) => client.check_txn_status(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.check_txn_status(req).await,
    }
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.resolve_lock(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.resolve_lock(req).await,
    }
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    match self {
      Self::TiKv(client) => client.heartbeat(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.heartbeat(req).await,
    }
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.flush(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.flush(req).await,
    }
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    match self {
      Self::TiKv(client) => client.buffer_get(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.buffer_get(req).await,
    }
  }
}

impl KvClient for KvBackend {
  async fn tso(&self) -> KvResult<u64> {
    match self {
      Self::TiKv(client) => client.tso().await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.tso().await,
    }
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    match self {
      Self::TiKv(client) => client.get(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.get(req).await,
    }
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    match self {
      Self::TiKv(client) => client.scan(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.scan(req).await,
    }
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    match self {
      Self::TiKv(client) => client.scan_reverse(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.scan_reverse(req).await,
    }
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    match self {
      Self::TiKv(client) => {
        client
          .get_store_safe_ts(store_id, start, end, budget, now)
          .await
      }
      #[cfg(feature = "mock")]
      Self::Mock(client) => {
        client
          .get_store_safe_ts(store_id, start, end, budget, now)
          .await
      }
    }
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    match self {
      Self::TiKv(client) => client.coprocessor(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.coprocessor(req).await,
    }
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.destroy_range(req).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.destroy_range(req).await,
    }
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    match self {
      Self::TiKv(client) => client.route(start, end),
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.route(start, end),
    }
  }

  fn uses_encoded_plan(&self) -> bool {
    match self {
      Self::TiKv(client) => client.uses_encoded_plan(),
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.uses_encoded_plan(),
    }
  }

  fn server_holds_lock(&self, key: &[u8], start_ts: u64) -> Option<bool> {
    match self {
      Self::TiKv(client) => client.server_holds_lock(key, start_ts),
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.server_holds_lock(key, start_ts),
    }
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    match self {
      Self::TiKv(client) => client.window(store_id),
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.window(store_id),
    }
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    match self {
      Self::TiKv(client) => client.route_prefix(start, end, max_region),
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.route_prefix(start, end, max_region),
    }
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    match self {
      Self::TiKv(client) => client.route_suffix(lower, upper, max_region),
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.route_suffix(lower, upper, max_region),
    }
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.warm_prefix(start, end, max_region).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.warm_prefix(start, end, max_region).await,
    }
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.warm_suffix(lower, upper, max_region).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.warm_suffix(lower, upper, max_region).await,
    }
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> usize {
    match self {
      Self::TiKv(client) => client.region_cnt(key_li),
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.region_cnt(key_li),
    }
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    match self {
      Self::TiKv(client) => client.warm_region_cnt(key_li).await,
      #[cfg(feature = "mock")]
      Self::Mock(client) => client.warm_region_cnt(key_li).await,
    }
  }
}
