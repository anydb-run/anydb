//! Mock cluster region split, clear invalidation and fan-out cancellation
//! regression coverage.

use std::{
  cell::Cell,
  error,
  future::Future,
  rc::Rc,
  task::{Context, Waker},
  time::Instant,
};

use anydb_base::{AdaptiveWindow, TimeoutBudget};
use anydb_kv::{
  CoprBatch, CoprClient, CoprOpt, CoprReq, CoprRow, CoprRun, CoprValue, DagPlan, DestroyReq,
  GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::{MockRuntime, yield_now};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Number of stores the fake routing shards a request across.
const FAN_OUT_CNT: usize = 3;

#[test]
fn mock_client_refreshes_route_cache_after_region_split_and_clear() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let row_li = vec![
      CoprRow::new(b"a-1".to_vec(), vec![CoprValue::Int(1)]),
      CoprRow::new(b"b-2".to_vec(), vec![CoprValue::Int(2)]),
      CoprRow::new(b"z-3".to_vec(), vec![CoprValue::Int(3)]),
    ];
    cluster.seed_table(1024, row_li);

    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(1024, Vec::new());

    let before = copr
      .execute(CoprRun {
        plan: &plan,
        begin: b"",
        end: b"",
        opt: CoprOpt::new(),
        start_ts: 10,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        out_field_li: Vec::new(),
      })
      .await?;
    assert_eq!(before.region_cnt, 1);
    assert_eq!(before.row_cnt(), 3);

    let split_key = codec.pack_key(b"m");
    assert!(cluster.split_region(&split_key).is_some());

    let after = copr
      .execute(CoprRun {
        plan: &plan,
        begin: b"",
        end: b"",
        opt: CoprOpt::new(),
        start_ts: 11,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        out_field_li: Vec::new(),
      })
      .await?;
    assert!(after.region_cnt >= 2);
    assert_eq!(after.row_cnt(), 3);

    cluster.clear_region();
    let cleared = copr
      .execute(CoprRun {
        plan: &plan,
        begin: b"",
        end: b"",
        opt: CoprOpt::new(),
        start_ts: 12,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        out_field_li: Vec::new(),
      })
      .await;
    assert!(matches!(cleared, Err(KvError::Coprocessor(_))));

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cancelling_a_copr_fan_out_aborts_every_in_flight_store_task() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.seed_table(
      1024,
      vec![CoprRow::new(b"a-1".to_vec(), vec![CoprValue::Int(1)])],
    );
    let (client, log) = FanOutClient::new(cluster.clone(), codec);
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(1024, Vec::new());
    let run = CoprRun {
      plan: &plan,
      begin: b"",
      end: b"",
      opt: CoprOpt::new(),
      start_ts: 10,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      out_field_li: Vec::new(),
    };

    // One poll routes the range, spawns every store task and suspends on the
    // first one; the siblings are queued but have not run yet.
    let mut execute = Box::pin(copr.execute(run));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(execute.as_mut().poll(&mut cx).is_pending());

    // Dropping the parent drops the guard, which must abort the in-flight task
    // together with every queued sibling instead of detaching them.
    drop(execute);
    for _ in 0..FAN_OUT_CNT {
      yield_now().await;
    }
    assert_eq!(
      log.enter_cnt.get(),
      0,
      "a cancelled fan-out leaked a store task"
    );

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Coprocessor calls that actually reached the backend.
#[derive(Clone, Default)]
struct FanOutLog {
  enter_cnt: Rc<Cell<usize>>,
}

/// Mock client that pins every routed shard to its own store.
///
/// The mock cluster keeps every region on one store, so the dispatcher would
/// otherwise take its sequential path. Sharding across stores forces the
/// concurrent fan-out that `JoinGuard` protects.
struct FanOutClient {
  inner: MockTiKvClient,
  log: FanOutLog,
}

impl FanOutClient {
  fn new(cluster: MockCluster, keyspace: KeyspaceCodec) -> (Self, FanOutLog) {
    let log = FanOutLog::default();
    (
      Self {
        inner: MockTiKvClient::new(cluster, keyspace),
        log: log.clone(),
      },
      log,
    )
  }
}

impl Clone for FanOutClient {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      log: self.log.clone(),
    }
  }
}

impl KvIdentity for FanOutClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for FanOutClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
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
    self
      .log
      .enter_cnt
      .set(self.log.enter_cnt.get().saturating_add(1));
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    shard_route_li(start, end, FAN_OUT_CNT.min(max_region.max(1)))
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

impl KvTxnRpc for FanOutClient {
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

/// Splits `[start, end)` into `shard_cnt` contiguous routes on distinct stores.
fn shard_route_li(start: &[u8], end: &[u8], shard_cnt: usize) -> Vec<Route> {
  let mut out = Vec::with_capacity(shard_cnt);
  let mut shard_start = start.to_vec();
  for index in 0..shard_cnt {
    let last = index + 1 == shard_cnt;
    let shard_end = if last {
      end.to_vec()
    } else {
      let rem = end.len().saturating_sub(shard_start.len());
      let take = (rem / (shard_cnt - index)).max(1);
      end[..(shard_start.len() + take).min(end.len())].to_vec()
    };
    out.push(Route {
      start: shard_start.clone(),
      end: shard_end.clone(),
      region_id: index as u64 + 1,
      store_id: index as u64 + 1,
    });
    shard_start = shard_end;
  }
  out
}
