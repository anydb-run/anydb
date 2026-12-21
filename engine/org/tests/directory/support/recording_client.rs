//! Scripted client that counts node lease reads issued by quota reservation.

use core::cell::{Cell, RefCell};
use std::{rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget};
use anydb_catalog::node_lease_prefix;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::ResourceGroupClient;

/// Node lease reads observed through [`RecordingClient`].
#[derive(Clone, Default)]
pub struct LeaseReadStat {
  node_key_cnt: Rc<Cell<u64>>,
  node_batch_cnt: Rc<Cell<u64>>,
  get_call_cnt: Rc<Cell<u64>>,
  round_cnt: Rc<Cell<u64>>,
}

/// Mock client that records how reservation reads the node lease table.
///
/// A reservation round starts with one `tso` call. Node lease reads arrive
/// either as point `get` requests or, for the old whole-table implementation,
/// as forward scans whose begin key is the node lease prefix.
#[derive(Clone)]
pub struct RecordingClient {
  inner: MockTiKvClient,
  stat: LeaseReadStat,
  resource_group: Rc<RefCell<Option<String>>>,
}

impl RecordingClient {
  /// Wraps one mock cluster and keyspace.
  pub fn new(cluster: MockCluster, codec: KeyspaceCodec) -> Self {
    Self {
      inner: MockTiKvClient::new(cluster, codec),
      stat: LeaseReadStat::default(),
      resource_group: Rc::new(RefCell::new(None)),
    }
  }

  /// Resource group applied to this client, shared by every clone.
  pub fn applied_resource_group(&self) -> Option<String> {
    self.resource_group.borrow().clone()
  }

  /// Total point/batch `get` RPC calls recorded since creation.
  pub fn get_call_cnt(&self) -> u64 {
    self.stat.get_call_cnt.get()
  }

  /// Node lease keys read since the last reset.
  pub fn node_lease_read_cnt(&self) -> u64 {
    self.stat.node_key_cnt.get()
  }

  /// Backend requests that carried node lease keys since the last reset.
  pub fn node_lease_batch_cnt(&self) -> u64 {
    self.stat.node_batch_cnt.get()
  }

  /// Reservation rounds started since the last reset.
  pub fn lease_round_cnt(&self) -> u64 {
    self.stat.round_cnt.get()
  }

  /// Clears every recorded counter.
  pub fn reset_lease_read_cnt(&self) {
    self.stat.node_key_cnt.set(0);
    self.stat.node_batch_cnt.set(0);
    self.stat.round_cnt.set(0);
  }

  fn record_get(&self, req: &GetReq) {
    self
      .stat
      .get_call_cnt
      .set(self.stat.get_call_cnt.get().saturating_add(1));
    let prefix = node_lease_prefix();
    let count = req
      .key_li
      .iter()
      .filter(|key| key.starts_with(&prefix))
      .count();
    if count == 0 {
      return;
    }
    self
      .stat
      .node_key_cnt
      .set(self.stat.node_key_cnt.get().saturating_add(count as u64));
    self
      .stat
      .node_batch_cnt
      .set(self.stat.node_batch_cnt.get().saturating_add(1));
  }

  fn record_scan(&self, begin: &[u8], pair_cnt: usize) {
    if !begin.starts_with(&node_lease_prefix()) {
      return;
    }
    self
      .stat
      .node_key_cnt
      .set(self.stat.node_key_cnt.get().saturating_add(pair_cnt as u64));
    self
      .stat
      .node_batch_cnt
      .set(self.stat.node_batch_cnt.get().saturating_add(1));
  }
}

impl ResourceGroupClient for RecordingClient {
  fn with_resource_group(self, resource_group: &str) -> Self {
    *self.resource_group.borrow_mut() = Some(resource_group.to_owned());
    self
  }
}

impl KvIdentity for RecordingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for RecordingClient {
  async fn tso(&self) -> KvResult<u64> {
    self
      .stat
      .round_cnt
      .set(self.stat.round_cnt.get().saturating_add(1));
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.record_get(&req);
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let begin = req.begin.clone();
    let pair_li = self.inner.scan(req).await?;
    self.record_scan(&begin, pair_li.len());
    Ok(pair_li)
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .inner
      .warm_suffix(lower, upper, max_region, budget)
      .await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

impl KvTxnRpc for RecordingClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}
