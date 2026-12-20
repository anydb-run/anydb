//! r18u1 acceptance tests: node-exclusive cumulative blind overwrites,
//! large-batch concurrent 1PC writes, zero BatchGet, restart isolation,
//! lazy hour-boundary TSO calibration, and 1M active-org deduplication.

#[path = "support/clock_client.rs"]
mod clock_client;

use core::cell::Cell;
use std::{rc::Rc, time::Instant};

use anydb_base::{
  AdaptiveWindow, DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, UsageSlice, UserId,
};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::MockCluster;
use anydb_usage::{
  DEFAULT_ACTIVE_SEEN_CAP, HOUR_MS, Result, SETTLE_GRACE_MS, StorageObject, StoragePeriod,
  StorageTransition, StorageUsage, TiKvUsageStore, UsageOwner, UsagePeriod, UsageRollup,
  UsageTarget, WRITE_BATCH_CNT, channel_with_id, settleable_hour_from_ms,
};
use clock_client::{ClockClient, clock_hour};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

#[derive(Clone)]
struct CountingClient {
  inner: ClockClient,
  get_cnt: Rc<Cell<u64>>,
  tso_cnt: Rc<Cell<u64>>,
  prewrite_cnt: Rc<Cell<u64>>,
}

impl CountingClient {
  fn new(inner: ClockClient) -> Self {
    Self {
      inner,
      get_cnt: Rc::new(Cell::new(0)),
      tso_cnt: Rc::new(Cell::new(0)),
      prewrite_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl KvIdentity for CountingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for CountingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.tso_cnt.set(self.tso_cnt.get() + 1);
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.get_cnt.set(self.get_cnt.get() + 1);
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
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

impl KvTxnRpc for CountingClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.prewrite_cnt.set(self.prewrite_cnt.get() + 1);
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

fn setup() -> (MockCluster, CountingClient, CountingClient, TiKvUsageStore<CountingClient>) {
  let cluster = MockCluster::new();
  cluster.add_keyspace("anydb_sys");
  cluster.add_keyspace("anydb_pg");
  let sys = CountingClient::new(ClockClient::new(
    cluster.clone(),
    cluster.codec("anydb_sys").expect("sys codec"),
  ));
  let pg = CountingClient::new(ClockClient::new(
    cluster.clone(),
    cluster.codec("anydb_pg").expect("pg codec"),
  ));
  let store = TiKvUsageStore::new(sys.clone()).with_engine(EngineKind::Pg, pg.clone());
  (cluster, sys, pg, store)
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  (TimeoutBudget::empty(), AbortSource::new().token())
}

#[test]
fn fifty_thousand_tenants_flush_with_zero_batch_get_and_large_batches() -> Result<()> {
  const TENANT_CNT: u64 = 50_000;
  MockRuntime::new().expect("runtime").block_on(async {
    let (_cluster, sys, pg, store) = setup();
    let (budget, abort) = budget_and_abort();
    clock_hour(10);
    let (_sink, collector) = channel_with_id(8, 1, 100);
    let mut collector = collector.billing_only();

    for org in 1..=TENANT_CNT {
      let mut s = UsageSlice::new(
        EngineKind::Pg,
        1,
        OrgId::new(org),
        DatabaseId::new(1),
        RoleId::new(1),
      );
      s.user_id = 1;
      s.cpu_ns = 100;
      s.window_start_ms = 10 * HOUR_MS;
      collector.ingest(s);
      let owner = UsageOwner {
        org_id: OrgId::new(org),
        engine: EngineKind::Pg,
        db_id: DatabaseId::new(1),
        user_id: Some(UserId::new(1)),
      };
      collector.storage.record(StorageTransition {
        at_ms: 10 * HOUR_MS,
        before: None,
        after: Some(StorageObject { owner, byte: 1024 }),
      })?;
    }

    let get_before = pg.get_cnt.get() + sys.get_cnt.get();
    let written = collector.flush(&store, budget, &abort).await?;
    assert_eq!(written, usize::try_from(TENANT_CNT * 3).expect("rows"));
    assert_eq!(pg.get_cnt.get() + sys.get_cnt.get(), get_before, "zero BatchGet on flush");

    // 100,000 engine rows in 512-row chunks -> 196 prewrites (vs 6,250 at 16/chunk = 31.8x reduction).
    let old_txns = (TENANT_CNT * 2).div_ceil(16);
    let pg_txns = pg.prewrite_cnt.get();
    assert!(
      pg_txns <= (TENANT_CNT * 2).div_ceil(WRITE_BATCH_CNT as u64),
      "expected batched writes, got {pg_txns}"
    );
    assert!(
      old_txns / pg_txns >= 16,
      "expected >=16x txn reduction (old={old_txns}, new={pg_txns})"
    );
    Ok(())
  })
}

#[test]
fn mid_hour_restart_preserves_old_epoch_and_sums_on_read() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let (_cluster, _sys, _pg, store) = setup();
    let (budget, abort) = budget_and_abort();
    clock_hour(5);
    let owner = UsageOwner {
      org_id: OrgId::new(42),
      engine: EngineKind::Pg,
      db_id: DatabaseId::new(7),
      user_id: Some(UserId::new(9)),
    };

    // Process 1 writes boot_epoch=1001.
    let (_s1, mut c1) = channel_with_id(8, 3, 1001);
    let mut s1 = UsageSlice::new(EngineKind::Pg, 3, owner.org_id, owner.db_id, RoleId::new(1));
    s1.user_id = 9;
    s1.cpu_ns = 1_500;
    s1.window_start_ms = 5 * HOUR_MS;
    c1.ingest(s1);
    c1.storage.record(StorageTransition {
      at_ms: 5 * HOUR_MS,
      before: None,
      after: Some(StorageObject { owner, byte: 500 }),
    })?;
    c1.flush(&store, budget, &abort).await?;

    // Process 2 restarts on the SAME node_id=3 with new boot_epoch=1002.
    let (_s2, mut c2) = channel_with_id(8, 3, 1002);
    let mut s2 = UsageSlice::new(EngineKind::Pg, 3, owner.org_id, owner.db_id, RoleId::new(1));
    s2.user_id = 9;
    s2.cpu_ns = 2_500;
    s2.window_start_ms = 5 * HOUR_MS + 10_000;
    c2.ingest(s2);
    c2.storage.record(StorageTransition {
      at_ms: 5 * HOUR_MS + 10_000,
      before: None,
      after: Some(StorageObject { owner, byte: 300 }),
    })?;
    c2.flush(&store, budget, &abort).await?;

    let cpu_period = UsagePeriod {
      org_id: owner.org_id,
      engine: owner.engine,
      db_id: owner.db_id,
      begin_hour: 5,
      end_hour: 6,
      confirmed_until_hour: 6,
    };
    let cpu = store.cpu_usage(cpu_period, budget, &abort).await?;
    assert_eq!(cpu[&Some(UserId::new(9))], 4_000);

    let storage_period = StoragePeriod {
      begin_hour: 5,
      end_hour: 6,
      confirmed_until_hour: 6,
    };
    let st = store
      .storage_usage(owner, storage_period, budget, &abort)
      .await?;
    assert_eq!(
      st,
      StorageUsage {
        closing_byte: 800,
        byte_ms: u128::from(500 * HOUR_MS + 300 * (HOUR_MS - 10_000)),
      }
    );
    Ok(())
  })
}

#[test]
fn mid_hour_flush_metered_skips_extra_pd_tso_calls() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let (_cluster, sys, _pg, store) = setup();
    let (budget, abort) = budget_and_abort();
    clock_hour(8);
    let (_sink, collector) = channel_with_id(8, 1, 77);
    let mut collector = collector.billing_only();

    let mut s = UsageSlice::new(EngineKind::Pg, 1, OrgId::new(1), DatabaseId::new(1), RoleId::new(1));
    s.user_id = 1;
    s.cpu_ns = 10;
    s.window_start_ms = 8 * HOUR_MS;
    collector.ingest(s);

    collector.flush_metered(&store, budget, &abort, |_| {}).await?;
    let after_first = sys.tso_cnt.get();
    assert!(after_first >= 1, "initial flush calibrates once");

    // Second mid-hour flush must NOT call sys.tso() again for clock calibration.
    s.cpu_ns = 20;
    collector.ingest(s);
    collector.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert_eq!(
      sys.tso_cnt.get(),
      after_first,
      "mid-hour flush must reuse local clock anchor without extra PD tso()"
    );
    let _ = (DEFAULT_ACTIVE_SEEN_CAP, SETTLE_GRACE_MS, settleable_hour_from_ms(8 * HOUR_MS, SETTLE_GRACE_MS));
    let _ = UsageTarget::Sys;
    Ok(())
  })
}

#[test]
fn active_seen_deduplicates_beyond_65536_orgs_and_rotates_on_hour() {
  let mut rollup = UsageRollup::new();
  for org in 1..=70_000_u64 {
    let mut s = UsageSlice::new(
      EngineKind::Pg,
      1,
      OrgId::new(org),
      DatabaseId::new(1),
      RoleId::new(1),
    );
    s.sql_cpu_us = 1;
    s.window_start_ms = 10 * HOUR_MS;
    rollup.ingest(s);
  }
  rollup.commit_target(UsageTarget::Sys);
  assert_eq!(rollup.active_cnt(), 0);

  // Re-ingesting the same 70,000 orgs in hour 10 emits ZERO duplicate markers.
  for org in 1..=70_000_u64 {
    let mut s = UsageSlice::new(
      EngineKind::Pg,
      1,
      OrgId::new(org),
      DatabaseId::new(1),
      RoleId::new(1),
    );
    s.sql_cpu_us = 1;
    s.window_start_ms = 10 * HOUR_MS;
    rollup.ingest(s);
  }
  assert_eq!(rollup.active_cnt(), 0, "no churn above 65,536 active orgs");

  // Crossing to hour 11 rotates the seen set so org 1 announces once in hour 11.
  let mut next_hour = UsageSlice::new(
    EngineKind::Pg,
    1,
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(1),
  );
  next_hour.sql_cpu_us = 1;
  next_hour.window_start_ms = 11 * HOUR_MS;
  rollup.ingest(next_hour);
  assert_eq!(rollup.active_cnt(), 1);
  rollup.commit_target(UsageTarget::Sys);

  // Late slice for previous hour (10) still deduplicates via active_seen_prev.
  let mut late_prev = next_hour;
  late_prev.window_start_ms = 10 * HOUR_MS;
  rollup.ingest(late_prev);
  assert_eq!(rollup.active_cnt(), 0);
}
