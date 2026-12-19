//! Commit-time descriptor fence shared with online DDL.

use std::{cell::Cell, error::Error as StdError, rc::Rc, time::Instant};

use anydb_base::{
  AdaptiveWindow, ColId, DatabaseId, LeaseOwnerId, NodeId, OrgId, RoleId, SchemaId, SqlType,
  TableId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, Error as CatalogError, FIRST_USER_OID, NodeLease, ReplicaIdentity, SchemaFence,
  SchemaValidator, TableMeta, obj_key,
};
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
use anydb_store::{Error, SqlTxn, SqlTxnCfg, TxnDdlPolicy};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn StdError>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(2);
const SCHEMA_ID: SchemaId = SchemaId::new(3);
const TABLE_ID: TableId = TableId::new(4);
const SECOND_TABLE_ID: TableId = TableId::new(5);

fn table_meta(table_id: TableId, version: u64) -> TableMeta {
  TableMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id,
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024 + table_id.get() as i64,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: version,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn fence(table_id: TableId, version: u64) -> SchemaFence {
  SchemaFence {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id,
    version,
  }
}

async fn begin(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
) -> Result<SqlTxn<MockTiKvClient>, Error> {
  SqlTxn::begin(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    SqlTxnCfg::new().with_budget(TimeoutBudget::empty()),
  )
  .await
}

async fn seed_table(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  table_id: TableId,
  version: u64,
) -> Result<(), Error> {
  let mut txn = begin(cluster, codec).await?;
  let key = obj_key(ORG_ID.get(), DB_ID.get(), SCHEMA_ID.get(), table_id.get());
  txn.put(&key, &table_meta(table_id, version).encode(0)?)?;
  txn.commit().await?;
  Ok(())
}

#[test]
fn matching_fence_commits_and_stale_fence_rejects() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    seed_table(&cluster, &codec, TABLE_ID, 2).await?;

    let mut current = begin(&cluster, &codec).await?;
    current.set_schema_fence(fence(TABLE_ID, 2));
    current.put(b"k-current", b"v")?;
    current.commit().await?;

    let mut stale = begin(&cluster, &codec).await?;
    stale.set_schema_fence(fence(TABLE_ID, 1));
    stale.put(b"k-stale", b"v")?;
    let err = stale.commit().await.expect_err("stale fence must fail");
    assert!(matches!(
      err,
      Error::Catalog(CatalogError::SchemaFence {
        expected: 1,
        actual: 2,
        ..
      })
    ));
    Ok(())
  })
}

#[test]
fn every_table_fence_is_validated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    seed_table(&cluster, &codec, TABLE_ID, 2).await?;
    seed_table(&cluster, &codec, SECOND_TABLE_ID, 3).await?;

    let mut matching = begin(&cluster, &codec).await?;
    matching.set_schema_fence(fence(TABLE_ID, 2));
    matching.set_schema_fence(fence(SECOND_TABLE_ID, 3));
    matching.put(b"k-matching", b"v")?;
    matching.commit().await?;

    let mut mixed = begin(&cluster, &codec).await?;
    mixed.set_schema_fence(fence(TABLE_ID, 2));
    mixed.set_schema_fence(fence(SECOND_TABLE_ID, 2));
    mixed.put(b"k-mixed", b"v")?;
    let err = mixed
      .commit()
      .await
      .expect_err("second fence must be checked");
    assert!(matches!(
      err,
      Error::Catalog(CatalogError::SchemaFence {
        table_id,
        expected: 2,
        actual: 3,
      }) if table_id == SECOND_TABLE_ID
    ));
    Ok(())
  })
}

#[test]
fn implicit_commit_ddl_restart_clears_pre_ddl_fences() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    seed_table(&cluster, &codec, TABLE_ID, 2).await?;

    let mut txn = begin(&cluster, &codec).await?;
    txn.put(b"k-before-ddl", b"v")?;
    txn.commit().await?;

    // A fence left by the previous statement is stale once the implicit commit
    // starts a fresh transaction; it must not re-fence the post-DDL commit.
    txn.set_schema_fence(fence(TABLE_ID, 1));
    assert!(
      txn
        .ddl_pre_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
        .await?
        .is_none(),
      "an idle transaction restarts without a committed outcome"
    );

    txn.put(b"k-ddl", b"v")?;
    txn
      .ddl_post_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
      .await?;
    Ok(())
  })
}

#[test]
fn local_validator_skips_the_catalog_round_trip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    // No descriptor row exists: only the local lease proof can accept the
    // commit without a catalog read.
    let owner = LeaseOwnerId::new([7_u8; 16]);
    let node = NodeId::new(1).ok_or("node id must be non-zero")?;
    let validator = Rc::new(SchemaValidator::new(node, owner));
    validator.observe_lease(
      &NodeLease {
        node_id: node,
        owner_id: owner,
        expire_ts_ms: u64::MAX,
        applied_control_ts: 1,
        oldest_active_start_ts: 0,
      },
      1,
    );
    // The local shortcut proves one table descriptor version, not a node-wide
    // watermark, so the proof of this exact version must have been recorded.
    assert!(validator.record_table_verified(owner, &fence(TABLE_ID, 1), 1, u64::MAX));
    let mut txn = begin(&cluster, &codec).await?;
    txn.attach_schema_validator(validator);
    txn.set_schema_fence(fence(TABLE_ID, 1));
    txn.put(b"k-local", b"v")?;
    txn.commit().await?;
    Ok(())
  })
}

#[test]
fn fence_rejects_a_missing_descriptor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut txn = begin(&cluster, &codec).await?;
    txn.set_schema_fence(fence(TABLE_ID, 1));
    txn.put(b"k", b"v")?;
    let err = txn.commit().await.expect_err("missing table must fail");
    assert!(matches!(
      err,
      Error::Catalog(CatalogError::FenceTableMissing(tid)) if tid == TABLE_ID
    ));
    Ok(())
  })
}

#[derive(Clone)]
struct FenceCountClient {
  inner: MockTiKvClient,
  tso_cnt: Rc<Cell<usize>>,
  get_cnt: Rc<Cell<usize>>,
  last_get_key_li: Rc<Cell<usize>>,
}

impl KvIdentity for FenceCountClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for FenceCountClient {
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

impl KvClient for FenceCountClient {
  async fn tso(&self) -> KvResult<u64> {
    self.tso_cnt.set(self.tso_cnt.get().saturating_add(1));
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.get_cnt.set(self.get_cnt.get().saturating_add(1));
    self.last_get_key_li.set(req.key_li.len());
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

#[test]
fn multiple_uncached_fences_batch_into_one_tso_and_get() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let third_table = TableId::new(6);
    seed_table(&cluster, &codec, TABLE_ID, 2).await?;
    seed_table(&cluster, &codec, SECOND_TABLE_ID, 3).await?;
    seed_table(&cluster, &codec, third_table, 4).await?;

    let tso_cnt = Rc::new(Cell::new(0));
    let get_cnt = Rc::new(Cell::new(0));
    let last_get_key_li = Rc::new(Cell::new(0));
    let client = FenceCountClient {
      inner: MockTiKvClient::new(cluster.clone(), codec),
      tso_cnt: Rc::clone(&tso_cnt),
      get_cnt: Rc::clone(&get_cnt),
      last_get_key_li: Rc::clone(&last_get_key_li),
    };
    let mut txn =
      SqlTxn::begin(client, SqlTxnCfg::new().with_budget(TimeoutBudget::empty())).await?;
    txn.set_schema_fence(fence(TABLE_ID, 2));
    txn.set_schema_fence(fence(SECOND_TABLE_ID, 3));
    txn.set_schema_fence(fence(third_table, 4));

    tso_cnt.set(0);
    get_cnt.set(0);
    last_get_key_li.set(0);
    txn.commit().await?;

    // One TSO + one batched `get` for all 3 fences, plus 1 TSO for read-only/commit.
    assert_eq!(get_cnt.get(), 1);
    assert_eq!(last_get_key_li.get(), 3);
    assert_eq!(tso_cnt.get(), 1);
    Ok(())
  })
}
