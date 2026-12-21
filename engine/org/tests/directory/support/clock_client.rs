//! Org-test client whose PD TSO physical clock is independent of wall time.

use core::cell::Cell;
use std::{rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TSO_LOGICAL_BIT, TimeoutBudget, Tso};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::MockTiKvClient;
use hio::time::try_set_wall_clock_us;
const HOUR_MS: u64 = 3_600_000;

thread_local! {
  /// Synthetic TSO physical millisecond of the current test thread.
  static CLOCK: Cell<u64> = const { Cell::new(1_000_000) };
  /// Number of live clients sharing [`CLOCK`] in the current test.
  static LIVE: Cell<usize> = const { Cell::new(0) };
}

/// Restores the synthetic TSO clock to a fresh cluster default.
pub fn reset_clock() {
  CLOCK.with(|clock| clock.set(1_000_000));
}

/// Moves the synthetic PD TSO clock to the given hour, never backwards.
///
/// The local wall clock can still be moved independently with
/// `try_set_wall_clock_us` to exercise a skewed node clock.
pub fn clock_hour(hour: u64) {
  CLOCK.with(|clock| {
    let target = hour.saturating_mul(HOUR_MS);
    clock.set(clock.get().max(target));
  });
  let _ = try_set_wall_clock_us(hour.saturating_mul(HOUR_MS).saturating_mul(1_000));
}

fn compose_tso(physical: u64, logical: u64) -> u64 {
  Tso::compose(physical, logical)
    .map(Tso::get)
    .unwrap_or_else(|_| (physical << TSO_LOGICAL_BIT) | logical)
}

/// Mock client that allocates TSO from the synthetic test clock.
pub struct ClockClient {
  inner: MockTiKvClient,
}

impl Clone for ClockClient {
  fn clone(&self) -> Self {
    LIVE.with(|live| live.set(live.get().saturating_add(1)));
    Self {
      inner: self.inner.clone(),
    }
  }
}

impl Drop for ClockClient {
  fn drop(&mut self) {
    LIVE.with(|live| live.set(live.get().saturating_sub(1)));
  }
}

impl ClockClient {
  /// Binds a clock-controlled client to one keyspace and resets a fresh test clock.
  pub fn new(cluster: anydb_kv_mock::MockCluster, codec: KeyspaceCodec) -> Self {
    LIVE.with(|live| {
      if live.get() == 0 {
        reset_clock();
      }
      live.set(live.get().saturating_add(1));
    });
    Self {
      inner: MockTiKvClient::new(cluster, codec),
    }
  }
}

impl KvIdentity for ClockClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for ClockClient {
  async fn tso(&self) -> KvResult<u64> {
    // Advance the simulator's shared logical counter so client and server
    // timestamps never collide, then replace only the physical component.
    let cluster_ts = self.inner.tso().await?;
    let logical = cluster_ts & ((1_u64 << TSO_LOGICAL_BIT) - 1);
    let physical = CLOCK.with(Cell::get);
    Ok(compose_tso(physical, logical))
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn scan_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_byte(req, byte_max).await
  }

  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    self.inner.scan_lock(req).await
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

impl KvTxnRpc for ClockClient {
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
