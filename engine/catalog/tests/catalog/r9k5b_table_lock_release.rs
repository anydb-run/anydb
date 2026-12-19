//! r9k5b: post-commit table-lock recheck uses fresh TSO physical time and
//! propagates rollback release failures instead of leaking a durable holder.

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{
  Catalog, TableLockAcquire, TableLockHolderId, TableLockScope, table_lock_guard_key,
  table_lock_holder_key,
};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  Route, ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_kv_proto::kvrpcpb::Op;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Suffix byte that keeps active statement lock keys apart from CAS guards.
const TABLE_LOCK_ACTIVE_TAG: u8 = 0xA2;

fn owner(byte: u8) -> LeaseOwnerId {
  LeaseOwnerId::new([byte; 16])
}

fn holder(holder_id: u64, owner_byte: u8) -> TableLockHolderId {
  TableLockHolderId {
    holder_id,
    owner_id: owner(owner_byte),
  }
}

fn scope() -> TableLockScope {
  TableLockScope {
    org_id: 1,
    db_id: 2,
    table_id: 4,
  }
}

/// Active-statement lock key for one weak mode.
fn active_key(scope: TableLockScope, mode: u8) -> Vec<u8> {
  let mut key = table_lock_guard_key(scope.org_id, scope.db_id, scope.table_id);
  key.push(TABLE_LOCK_ACTIVE_TAG);
  key.push(mode);
  key
}

fn holder_key(scope: TableLockScope, holder: TableLockHolderId, mode: u8) -> Vec<u8> {
  table_lock_holder_key(
    scope.org_id,
    scope.db_id,
    scope.table_id,
    holder.owner_id,
    holder.holder_id,
    mode,
  )
}

/// Mock client with targeted weak-lock insertion and release failure hooks.
#[derive(Clone)]
struct HookClient {
  inner: MockTiKvClient,
  cluster: MockCluster,
  active_key: Rc<Vec<u8>>,
  seed_ts: Rc<Cell<u64>>,
  ttl_ms: u64,
  insert_on_scan: Rc<Cell<bool>>,
  advance_on_insert_ms: Rc<Cell<u64>>,
  scan_lock_cnt: Rc<Cell<u32>>,
  insert_on_scan_lock_at: Rc<Cell<u32>>,
  arm_fail_on_insert: Rc<Cell<bool>>,
  fail_release: Rc<Cell<bool>>,
  fail_key: Rc<Vec<u8>>,
}

impl HookClient {
  fn new(
    cluster: &MockCluster,
    active_key: Vec<u8>,
    seed_ts: u64,
    fail_key: Vec<u8>,
  ) -> Result<Self, Box<dyn error::Error>> {
    Ok(Self {
      inner: MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?),
      cluster: cluster.clone(),
      active_key: Rc::new(active_key),
      seed_ts: Rc::new(Cell::new(seed_ts)),
      ttl_ms: 60_000,
      insert_on_scan: Rc::new(Cell::new(false)),
      advance_on_insert_ms: Rc::new(Cell::new(0)),
      scan_lock_cnt: Rc::new(Cell::new(0)),
      insert_on_scan_lock_at: Rc::new(Cell::new(0)),
      arm_fail_on_insert: Rc::new(Cell::new(false)),
      fail_release: Rc::new(Cell::new(false)),
      fail_key: Rc::new(fail_key),
    })
  }

  fn seed_active_lock(&self) {
    self.inner.seed_lock(
      self.active_key.as_slice(),
      self.active_key.as_slice(),
      self.seed_ts.get(),
      self.ttl_ms,
      Op::SharedLock,
    );
  }
}

impl KvIdentity for HookClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for HookClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    if self.fail_release.get()
      && req
        .key_li
        .iter()
        .any(|key| key.as_slice() == self.fail_key.as_slice())
    {
      self.fail_release.set(false);
      return Err(KvError::RegionError("injected table-lock release failure"));
    }
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if self.insert_on_scan.replace(false) {
      self.seed_active_lock();
      let advance = self.advance_on_insert_ms.get();
      if advance > 0 {
        self.cluster.advance_physical_ms(advance);
      }
    }
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    let target = self.insert_on_scan_lock_at.get();
    if target > 0 {
      let cnt = self.scan_lock_cnt.get().saturating_add(1);
      self.scan_lock_cnt.set(cnt);
      if cnt == target {
        self.seed_active_lock();
        if self.arm_fail_on_insert.get() {
          self.fail_release.set(true);
        }
        self.insert_on_scan_lock_at.set(0);
      }
    }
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

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

impl KvTxnRpc for HookClient {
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

#[test]
fn r9k5b_recheck_uses_fresh_tso_time() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let active = active_key(scope, 0);
    let held = holder(61, 7);
    // Seed timestamp physical is 1_000_000, so the 60s lease expires at 1_060_000.
    let seed_ts = cluster.tso_one();
    // Advance to 1_050_000: still live at acquisition start, expired after commit.
    cluster.advance_physical_ms(50_000);
    let client = HookClient::new(&cluster, active, seed_ts, Vec::new())?;
    client.insert_on_scan.set(true);
    client.advance_on_insert_ms.set(20_000);
    let catalog = Catalog::new(client)?;
    let acquired = catalog.acquire_table_lock(scope, held, 7, budget).await?;
    assert_eq!(
      acquired,
      TableLockAcquire::Acquired,
      "the post-commit recheck must observe the weak lock expired at 1_070_000"
    );
    assert_eq!(
      catalog
        .check_table_lock_conflict(scope, holder(62, 8), 7, budget)
        .await?,
      TableLockAcquire::Conflict,
      "the durable exclusive holder must remain after the fresh-time recheck"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9k5b_post_commit_conflict_releases_holder() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let active = active_key(scope, 0);
    let held = holder(71, 7);
    let seed_ts = cluster.tso_one();
    let client = HookClient::new(&cluster, active, seed_ts, holder_key(scope, held, 7))?;
    // Mode 7 pre-checks weak modes 0..=2 with three scan_lock calls; seed the
    // first post-commit scan_lock call so the recheck conflicts.
    client.insert_on_scan_lock_at.set(4);
    let catalog = Catalog::new(client)?;
    let outcome = catalog.acquire_table_lock(scope, held, 7, budget).await?;
    assert_eq!(outcome, TableLockAcquire::Conflict);
    assert_eq!(
      catalog
        .check_table_lock_conflict(scope, holder(72, 8), 7, budget)
        .await?,
      TableLockAcquire::Acquired,
      "rollback must delete the durable holder row"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9k5b_release_failure_propagates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let budget = TimeoutBudget::empty();
    let scope = scope();
    let active = active_key(scope, 0);
    let held = holder(81, 7);
    let seed_ts = cluster.tso_one();
    let client = HookClient::new(&cluster, active, seed_ts, holder_key(scope, held, 7))?;
    client.insert_on_scan_lock_at.set(4);
    client.arm_fail_on_insert.set(true);
    let catalog = Catalog::new(client)?;
    let Err(err) = catalog.acquire_table_lock(scope, held, 7, budget).await else {
      return Err("release failure must propagate out of acquire_table_lock".into());
    };
    assert!(
      err
        .to_string()
        .contains("injected table-lock release failure"),
      "unexpected error: {err}"
    );
    assert_eq!(
      catalog
        .check_table_lock_conflict(scope, holder(82, 8), 7, budget)
        .await?,
      TableLockAcquire::Acquired,
      "the queued cleanup removes the leaked holder on the next table-lock operation"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
