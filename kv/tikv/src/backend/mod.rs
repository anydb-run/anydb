//! Backend abstraction shared by the real TiKV client and the mock cluster.

mod req;

use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_flow::{AdaptiveWindow, WindowCfg};
use enum_dispatch::enum_dispatch;
use ihash::HashSet;
pub use req::*;

use crate::{
  copr::CoprBatch, error::KvResult, keyspace::KeyspaceCodec, mock::MockTiKvClient,
  real::TiKvClient, txn::MutationEntry,
};

/// Encoded key/value pair list.
pub type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

/// Optional value list aligned with a key list.
pub type ValueLi = Vec<Option<Vec<u8>>>;

/// Identity and routing facts shared by every backend.
#[enum_dispatch]
pub trait KvIdentity {
  /// Configured API v2 keyspace.
  fn keyspace(&self) -> &KeyspaceCodec;
  /// Cluster identifier reported by PD.
  fn cluster_id(&self) -> u64;
}

/// Every operation the transaction, coprocessor and CDC layers need.
///
/// A client is a cheap single-core handle: transactions clone it to drive
/// background heartbeats and phase-two requests, so every implementation is
/// `Clone` and owns no borrowed state.
pub trait KvClient: KvIdentity + Clone + 'static {
  /// Allocates one timestamp.
  fn tso(&self) -> impl Future<Output = KvResult<u64>>;

  /// Reads one batch of keys.
  fn get(&self, req: GetReq) -> impl Future<Output = KvResult<ValueLi>>;

  /// Scans one range.
  fn scan(&self, req: ScanReq) -> impl Future<Output = KvResult<PairLi>>;

  /// Scans one range in descending key order.
  fn scan_reverse(&self, req: ScanReq) -> impl Future<Output = KvResult<PairLi>>;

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

  /// Ensures the routing cache covers `[start, end)` before a coprocessor
  /// dispatch. The default is a no-op for backends whose routing is complete
  /// by construction.
  fn warm_range(&self, start: &[u8], end: &[u8]) -> impl Future<Output = KvResult<()>> {
    let _ = (start, end);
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

impl KvClient for KvBackend {
  async fn tso(&self) -> KvResult<u64> {
    match self {
      Self::TiKv(client) => client.tso().await,
      Self::Mock(client) => client.tso().await,
    }
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    match self {
      Self::TiKv(client) => client.get(req).await,
      Self::Mock(client) => client.get(req).await,
    }
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    match self {
      Self::TiKv(client) => client.scan(req).await,
      Self::Mock(client) => client.scan(req).await,
    }
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    match self {
      Self::TiKv(client) => client.scan_reverse(req).await,
      Self::Mock(client) => client.scan_reverse(req).await,
    }
  }

  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    match self {
      Self::TiKv(client) => client.prewrite(req).await,
      Self::Mock(client) => client.prewrite(req).await,
    }
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    match self {
      Self::TiKv(client) => client.commit(req).await,
      Self::Mock(client) => client.commit(req).await,
    }
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.rollback(req).await,
      Self::Mock(client) => client.rollback(req).await,
    }
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    match self {
      Self::TiKv(client) => client.pessimistic_lock(req).await,
      Self::Mock(client) => client.pessimistic_lock(req).await,
    }
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.pessimistic_rollback(req).await,
      Self::Mock(client) => client.pessimistic_rollback(req).await,
    }
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    match self {
      Self::TiKv(client) => client.check_secondary_lock(req).await,
      Self::Mock(client) => client.check_secondary_lock(req).await,
    }
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    match self {
      Self::TiKv(client) => client.check_txn_status(req).await,
      Self::Mock(client) => client.check_txn_status(req).await,
    }
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.resolve_lock(req).await,
      Self::Mock(client) => client.resolve_lock(req).await,
    }
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    match self {
      Self::TiKv(client) => client.heartbeat(req).await,
      Self::Mock(client) => client.heartbeat(req).await,
    }
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.flush(req).await,
      Self::Mock(client) => client.flush(req).await,
    }
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    match self {
      Self::TiKv(client) => client.buffer_get(req).await,
      Self::Mock(client) => client.buffer_get(req).await,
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
      Self::Mock(client) => client.coprocessor(req).await,
    }
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.destroy_range(req).await,
      Self::Mock(client) => client.destroy_range(req).await,
    }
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

  async fn warm_range(&self, start: &[u8], end: &[u8]) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.warm_range(start, end).await,
      Self::Mock(client) => client.warm_range(start, end).await,
    }
  }

  fn region_cnt(&self, route_li: &[MutationEntry]) -> usize {
    match self {
      Self::TiKv(client) => client.region_cnt(route_li),
      Self::Mock(client) => client.region_cnt(route_li),
    }
  }

  async fn warm_region_cnt(&self, route_li: &[MutationEntry]) -> KvResult<usize> {
    match self {
      Self::TiKv(client) => client.warm_region_cnt(route_li).await,
      Self::Mock(client) => client.warm_region_cnt(route_li).await,
    }
  }
}
