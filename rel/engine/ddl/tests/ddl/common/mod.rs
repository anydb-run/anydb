//! Shared fixtures of the DDL integration tests.

mod cluster;

use core::{
  cell::RefCell,
  fmt::{Display, Formatter, Result as FmtResult},
};
use std::{io::Error as IoError, time::Instant};

use anydb_base::{
  ColId, DatabaseId, Error as BaseError, LeaseOwnerId, NodeId, OrgId, OwnedDatum, RoleId, SchemaId,
  TableId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  Catalog, CatalogMutation, ColumnMeta, DatabaseMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, GcLease,
  NodeLease, ReplicaIdentity, TableMeta, advisory_owner_raw, commit_mutation_li, db_key,
  gc_lease_key, node_lease_key, schema_key,
};
use anydb_cdc::Error as CdcError;
use anydb_ddl::{
  DdlCall, Error as DdlError, GcAdvance, GcBound, GcDrain, GcLeaseStamp, GcQueue, GcRoute, GcRun,
  GcTask, SafePointPlane, SafePointReq, table_range,
};
use anydb_index::Error as IndexError;
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_type::{KeyspaceCodec, SqlType};
use anydb_store::{Error as StoreError, SqlTxn, SqlTxnCfg};
pub use cluster::{AbortAfterScan, ConflictOnceStore, TestCluster, TestStore, TestTxn};
use hio_sync::{AbortSource, AbortToken};

/// Database every fixture table belongs to.
pub const DB_ID: u64 = 2;
/// Schema every fixture table belongs to.
pub const SCHEMA_ID: u64 = 3;

/// Concrete test failure without a dynamic error object.
#[derive(Debug)]
pub struct TestError(String);

impl Display for TestError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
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

impl From<BaseError> for TestError {
  fn from(value: BaseError) -> Self {
    Self(value.to_string())
  }
}

impl From<StoreError> for TestError {
  fn from(value: StoreError) -> Self {
    Self(value.to_string())
  }
}

impl From<KvErr> for TestError {
  fn from(value: KvErr) -> Self {
    Self(value.to_string())
  }
}

impl From<CatalogErrorFallback> for TestError {
  fn from(value: CatalogErrorFallback) -> Self {
    Self(value.0)
  }
}

/// Helper alias preserving `From<anydb_catalog::Error>` below.
pub struct CatalogErrorFallback(String);

impl From<anydb_catalog::Error> for TestError {
  fn from(value: anydb_catalog::Error) -> Self {
    Self(value.to_string())
  }
}

impl From<IndexError> for TestError {
  fn from(value: IndexError) -> Self {
    Self(value.to_string())
  }
}

impl From<CdcError> for TestError {
  fn from(value: CdcError) -> Self {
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

/// Binds one request to the safe-point recorder that pins history for it.
pub fn safe_point_req<'a, 'c, R>(
  safe_point: &'a RecordingSafePoint<'c>,
  req: R,
) -> SafePointReq<'a, R, RecordingSafePoint<'c>> {
  SafePointReq { safe_point, req }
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
pub async fn install_gc_lease<B: KvStore + Clone>(kv: &B, stamp: GcLeaseStamp) -> TestResult {
  let lease = GcLease {
    owner_id: LeaseOwnerId::new(stamp.owner_id),
    lease_epoch: stamp.lease_epoch,
    expire_ts_ms: u64::MAX,
  };
  commit_mutation_li(
    kv,
    vec![CatalogMutation::put(
      &gc_lease_key(stamp.keyspace_id),
      &lease.encode(),
    )],
    TimeoutBudget::empty(),
  )
  .await?;
  Ok(())
}

/// Installs and returns a live test lease stamp for `keyspace_id`.
pub async fn arm_gc_lease<B: KvStore + Clone>(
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
  let mut task = GcTask::new(id, 1, 1_000, phys, vec![table_range(phys)]);
  task.drop_ts = drop_ts;
  task
}

/// Publishes both safe points for a mock keyspace, respecting the transaction bound.
pub async fn advance_gc(
  cluster: &TestCluster,
  codec: &KeyspaceCodec,
  target: u64,
  _abort: &AbortToken,
) -> TestResult<GcBound> {
  let ks = codec.id().get();
  let txn_safe_point = cluster.advance_txn_safe_point_sync(ks, target)?;
  let gc_safe_point = cluster.advance_gc_safe_point_sync(ks, txn_safe_point)?;
  Ok(GcBound {
    txn_safe_point,
    gc_safe_point,
  })
}

/// Drains the queue at `safe_point` as the lease holder with the empty
/// routing and returns the count of retired tasks.
pub async fn drained(
  queue: &mut GcQueue,
  codec: &KeyspaceCodec,
  cluster: &TestCluster,
  kv: &TestStore,
  safe_point: GcBound,
  abort: &AbortToken,
) -> TestResult<usize> {
  let stamp = arm_gc_lease(kv, codec.id().get()).await?;
  let destroyed = queue
    .drain_routed(
      GcRoute {
        target_li: &[],
        safe_point: cluster,
      },
      codec,
      kv,
      safe_point,
      drain_run(stamp, abort),
    )
    .await?;
  Ok(destroyed)
}

/// Descriptor shared by most fixtures.
pub fn table_meta(org: u64, table_id: u64, phys: i64) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(org),
    db_id: DatabaseId::new(DB_ID),
    schema_id: SchemaId::new(SCHEMA_ID),
    table_id: TableId::new(table_id),
    name: "t".into(),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id).unwrap_or(u32::MAX),
    phys_table_id: phys,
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

/// Installs a non-expiring live `NodeLease` row for `node_id` on `kv`.
pub async fn seed_node_lease<B: KvStore + Clone>(kv: &B, node_id: u64) -> TestResult {
  let node = NodeId::new(node_id).ok_or("invalid node id")?;
  let owner_id = advisory_owner_raw(node, 0);
  let lease = NodeLease {
    node_id: node,
    owner_id,
    expire_ts_ms: u64::MAX,
    applied_control_ts: 0,
    oldest_active_start_ts: 0,
  };
  Catalog::new(kv.clone())?
    .put_raw(
      &node_lease_key(node.get()),
      &lease.encode(),
      TimeoutBudget::empty(),
    )
    .await?;
  Ok(())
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

/// Starts one mock SQL transaction.
pub async fn begin(cluster: &TestCluster) -> TestResult<SqlTxn<TestStore>> {
  let mut txn = SqlTxn::begin(backend(cluster)?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

/// Builds one mock storage client on the default `"anydb"` keyspace.
pub fn backend(cluster: &TestCluster) -> TestResult<TestStore> {
  Ok(cluster.scoped(cluster.codec("anydb")?))
}

/// Publishes the parent database and schema rows of one org.
///
/// The executor locks both rows when it creates a table, so every fixture must
/// make them visible first.
pub async fn seed_parent(cluster: &TestCluster, org: u64) -> TestResult {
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
pub struct RecordingSafePoint<'a> {
  inner: &'a TestCluster,
  pub set_li: RefCell<Vec<String>>,
  pub del_li: RefCell<Vec<String>>,
}

impl<'a> RecordingSafePoint<'a> {
  pub fn new(inner: &'a TestCluster) -> Self {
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

impl SafePointPlane for RecordingSafePoint<'_> {
  fn gc_bound(&self, keyspace_id: u32) -> anydb_ddl::Result<GcBound> {
    self.inner.gc_bound(keyspace_id)
  }

  fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
    now: Instant,
  ) -> anydb_ddl::Result<u64> {
    self.inner.advance_txn_safe_point(keyspace_id, target, now)
  }

  fn advance_gc_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
    now: Instant,
  ) -> anydb_ddl::Result<u64> {
    self.inner.advance_gc_safe_point(keyspace_id, target, now)
  }

  fn set_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_s: i64,
    now: Instant,
  ) -> anydb_ddl::Result<u64> {
    self.set_li.borrow_mut().push(barrier_id.to_owned());
    self
      .inner
      .set_barrier(keyspace_id, barrier_id, barrier_ts, ttl_s, now)
  }

  fn delete_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    now: Instant,
  ) -> anydb_ddl::Result<Option<u64>> {
    self.del_li.borrow_mut().push(barrier_id.to_owned());
    self.inner.delete_barrier(keyspace_id, barrier_id, now)
  }
}
