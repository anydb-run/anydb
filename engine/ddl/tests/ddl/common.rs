//! Shared fixtures of the DDL integration tests.

use core::{cell::RefCell, fmt};
use std::{cell::Cell, io::Error as IoError, rc::Rc, time::Instant};

use anydb_base::{
  AdaptiveWindow, ColId, DatabaseId, LeaseOwnerId, NodeId, OrgId, OwnedDatum, RoleId, SchemaId,
  ScopeId, SqlType, TableId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  Catalog, ColumnMeta, DatabaseMeta, Error as CatalogError, FIRST_NORMAL_TXID, FIRST_USER_OID, GcLease,
  ReplicaIdentity, TableMeta, advisory_owner_raw, db_key, gc_lease_key, schema_key,
};
use anydb_ddl::{
  DdlCall, Error as DdlError, GcAdvance, GcDrain, GcQueue, GcRoute, GcRun, GcTask, SafePointReq,
  table_range,
};
use anydb_index::Error as IndexError;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GcBarrier, GcBound, GcCoordinator, GcLeaseStamp, GcPd, GcState,
  GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult, Route, ScanReq,
  TxnSafePointAdvance,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{Error as StoreError, SqlTxn, SqlTxnCfg};
use hio_sync::{AbortSource, AbortToken};

/// Database every fixture table belongs to.
pub const DB_ID: u64 = 2;
/// Schema every fixture table belongs to.
pub const SCHEMA_ID: u64 = 3;

/// Concrete test failure without a dynamic error object.
#[derive(Debug)]
pub struct TestError(String);

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl From<&str> for TestError {
  fn from(value: &str) -> Self {
    Self(value.to_owned())
  }
}

impl From<String> for TestError {
  fn from(value: String) -> Self {
    Self(value)
  }
}

impl From<DdlError> for TestError {
  fn from(value: DdlError) -> Self {
    Self(value.to_string())
  }
}

impl From<StoreError> for TestError {
  fn from(value: StoreError) -> Self {
    Self(value.to_string())
  }
}

impl From<KvError> for TestError {
  fn from(value: KvError) -> Self {
    Self(value.to_string())
  }
}

impl From<CatalogError> for TestError {
  fn from(value: CatalogError) -> Self {
    Self(value.to_string())
  }
}

impl From<IndexError> for TestError {
  fn from(value: IndexError) -> Self {
    Self(value.to_string())
  }
}

impl From<IoError> for TestError {
  fn from(value: IoError) -> Self {
    Self(value.to_string())
  }
}

/// Failure type shared by the DDL suite.
pub type TestResult<T = ()> = Result<T, TestError>;

/// Fresh never-aborted token for one test.
pub fn abort_token() -> AbortToken {
  AbortSource::new().token()
}

pub fn call(abort: &AbortToken) -> DdlCall<'_> {
  DdlCall {
    budget: TimeoutBudget::empty(),
    abort,
  }
}

/// Binds one request to the PD handle that pins history for it.
pub fn pd_req<'a, 'c, R>(pd: &'a RecordingPd<'c>, req: R) -> SafePointReq<'a, R, RecordingPd<'c>> {
  SafePointReq { pd, req }
}

/// Owner nonce of the default leak-free test GC lease.
const TEST_GC_OWNER: [u8; 16] = [0x51; 16];
/// Epoch of the default leak-free test GC lease.
const TEST_GC_EPOCH: u64 = 1;

/// Builds the caller-held GC lease stamp of one test keyspace.
pub fn test_stamp(keyspace_id: u32) -> GcLeaseStamp {
  GcLeaseStamp {
    keyspace_id,
    owner_id: TEST_GC_OWNER,
    lease_epoch: TEST_GC_EPOCH,
  }
}

/// Installs a live `SYS_GC_LEASE` row matching `stamp` on `kv`.
pub async fn install_gc_lease<B: KvClient + Clone>(kv: &B, stamp: GcLeaseStamp) -> TestResult {
  let catalog = Catalog::new(kv.clone())?;
  let lease = GcLease {
    owner_id: LeaseOwnerId::new(stamp.owner_id),
    lease_epoch: stamp.lease_epoch,
    expire_ts_ms: u64::MAX,
  };
  catalog
    .put_raw(
      &gc_lease_key(stamp.keyspace_id),
      &lease.encode(),
      TimeoutBudget::empty(),
    )
    .await?;
  Ok(())
}

/// Installs and returns a live test lease stamp for `keyspace_id`.
pub async fn arm_gc_lease<B: KvClient + Clone>(
  kv: &B,
  keyspace_id: u32,
) -> TestResult<GcLeaseStamp> {
  let stamp = test_stamp(keyspace_id);
  install_gc_lease(kv, stamp).await?;
  Ok(stamp)
}

pub fn gc_run(stamp: GcLeaseStamp, abort: &AbortToken) -> GcRun<'_> {
  GcRun {
    policy: GcAdvance {
      stamp,
      candidate: 0,
      ttl: 600,
    },
    budget: TimeoutBudget::empty(),
    abort,
  }
}

pub fn drain_run(stamp: GcLeaseStamp, abort: &AbortToken) -> GcDrain<'_> {
  GcDrain {
    stamp,
    budget: TimeoutBudget::empty(),
    abort,
  }
}

/// A finalized SQL task covering its own physical table.
pub fn table_gc_task(id: u64, phys: i64, drop_ts: u64) -> GcTask {
  let mut task = GcTask::new(id, 1, 1_000, phys, None, vec![table_range(phys)]);
  task.drop_ts = drop_ts;
  task
}

/// Publish both safe points for a mock keyspace, respecting the transaction bound.
pub async fn advance_gc(
  cluster: &MockCluster,
  coordinator: &GcCoordinator,
  target: u64,
  abort: &AbortToken,
) -> TestResult<GcBound> {
  let mut bound = coordinator
    .advance(cluster, target, 600, TimeoutBudget::empty(), Some(abort))
    .await?;
  bound.gc_safe_point =
    cluster.advance_gc_safe_point(coordinator.keyspace().id().get(), bound.txn_safe_point)?;
  Ok(bound)
}

/// Drains the queue at `safe_point` as the lease holder with the empty
/// routing and returns the count of retired tasks.
pub async fn drained(
  queue: &mut GcQueue,
  coordinator: &GcCoordinator,
  cluster: &MockCluster,
  kv: &MockTiKvClient,
  safe_point: GcBound,
  abort: &AbortToken,
) -> TestResult<usize> {
  let stamp = arm_gc_lease(kv, coordinator.keyspace().id().get()).await?;
  let destroyed = queue
    .drain_routed(
      GcRoute {
        target_li: &[],
        pd: cluster,
      },
      coordinator,
      kv,
      safe_point,
      drain_run(stamp, abort),
    )
    .await?;
  Ok(destroyed)
}

/// Descriptor shared by most fixtures.
pub fn table_meta(org: u64, table_id: u64, phys: i64, scope: Option<u64>) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(org),
    db_id: DatabaseId::new(DB_ID),
    schema_id: SchemaId::new(SCHEMA_ID),
    table_id: TableId::new(table_id),
    name: "t".into(),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id).unwrap_or(u32::MAX),
    phys_table_id: phys,
    scope_id: scope.map(ScopeId::new),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

/// Node-owned durable lock owner encoded for table-lock liveness checks.
pub fn node_lock_owner(node_id: u64) -> TestResult<LeaseOwnerId> {
  let node_id = NodeId::new(node_id).ok_or("invalid node id")?;
  Ok(advisory_owner_raw(node_id, 0))
}

/// One row with an `alpha` name.
pub fn row_a() -> Vec<(ColId, OwnedDatum)> {
  row_n(1, "alpha")
}

/// One row with the requested handle and name.
pub fn row_n(handle: i64, name: &'static str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(handle)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

/// Starts one mock transaction.
pub async fn begin(cluster: &MockCluster) -> TestResult<SqlTxn<MockTiKvClient>> {
  let mut txn = SqlTxn::begin(backend(cluster)?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

/// Builds one mock storage client.
pub fn backend(cluster: &MockCluster) -> TestResult<MockTiKvClient> {
  Ok(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))
}

/// Publishes the parent database and schema rows of one org.
///
/// The executor locks both rows when it creates a table, so every fixture must
/// make them visible first.
pub async fn seed_parent(cluster: &MockCluster, org: u64) -> TestResult {
  let catalog = Catalog::new(backend(cluster)?)?;
  let budget = TimeoutBudget::empty();
  let database = DatabaseMeta {
    db_id: DatabaseId::new(DB_ID),
    name: "db".into(),
    ..DatabaseMeta::default()
  };
  catalog
    .put_raw(&db_key(org, DB_ID), &database.encode()?, budget)
    .await?;

  catalog
    .put_raw(&schema_key(org, DB_ID, SCHEMA_ID), b"schema", budget)
    .await?;
  Ok(())
}

/// GC control plane that records every barrier install and removal.
pub struct RecordingPd<'a> {
  inner: &'a MockCluster,
  pub set_li: RefCell<Vec<String>>,
  pub del_li: RefCell<Vec<String>>,
}

impl<'a> RecordingPd<'a> {
  pub fn new(inner: &'a MockCluster) -> Self {
    Self {
      inner,
      set_li: RefCell::new(Vec::new()),
      del_li: RefCell::new(Vec::new()),
    }
  }

  pub fn armed(&self) -> bool {
    !self.set_li.borrow().is_empty()
  }

  pub fn released(&self) -> bool {
    !self.del_li.borrow().is_empty()
  }
}

impl GcPd for RecordingPd<'_> {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    self.inner.get_gc_state(keyspace_id).await
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    self.inner.advance_txn_safe_point(keyspace_id, target).await
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    self.set_li.borrow_mut().push(barrier_id.to_owned());
    self
      .inner
      .set_gc_barrier(keyspace_id, barrier_id, barrier_ts, ttl_second)
      .await
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    self.del_li.borrow_mut().push(barrier_id.to_owned());
    self.inner.delete_gc_barrier(keyspace_id, barrier_id).await
  }
}

/// Client wrapper that aborts the token on the Nth scan call.
#[derive(Clone)]
pub struct AbortAfterScan {
  inner: MockTiKvClient,
  source: Rc<AbortSource>,
  remaining: Rc<Cell<u32>>,
  scan_cap: u32,
}

impl AbortAfterScan {
  /// Wraps `inner` so the returned token aborts during scan number `after`.
  pub fn new(inner: MockTiKvClient, after: u32) -> (Self, AbortToken) {
    let source = Rc::new(AbortSource::new());
    let token = source.token();
    (
      Self {
        inner,
        source,
        remaining: Rc::new(Cell::new(after)),
        scan_cap: 0,
      },
      token,
    )
  }

  /// Caps every forwarded scan page to `scan_cap` rows when nonzero.
  pub fn with_scan_cap(mut self, scan_cap: u32) -> Self {
    self.scan_cap = scan_cap;
    self
  }
}

impl KvIdentity for AbortAfterScan {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for AbortAfterScan {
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

impl KvClient for AbortAfterScan {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, mut req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if self.scan_cap > 0 {
      req.limit = req.limit.min(self.scan_cap);
    }
    let left = self.remaining.get();
    if left > 0 {
      self.remaining.set(left - 1);
      if left == 1 {
        self.source.abort();
      }
    }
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
