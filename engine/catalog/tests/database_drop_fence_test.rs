//! Database deletion must never erase a same-name database recreated while the
//! tail of the previous deletion is still sweeping child rows.

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{
  ColId, DatabaseId, RoleId, SchemaId, SqlType, TableId, TenantId, TierPolicy, TimeoutBudget,
  TimeoutCeiling,
};
use anydb_catalog::{
  Catalog, ColumnMeta, DatabaseMeta, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, MetaObject,
  ReplicaIdentity, TableExtList, TableMeta, db_key,
};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult,
  MockCluster, MockTiKvClient, Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Mock client whose first read of one key reports the key as absent.
///
/// It models the delete path reading the database row at a snapshot taken
/// before a concurrent same-name recreation committed.
struct StaleReadClient {
  inner: MockTiKvClient,
  armed: Rc<Cell<bool>>,
  probe: Vec<u8>,
}

impl Clone for StaleReadClient {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      armed: Rc::clone(&self.armed),
      probe: self.probe.clone(),
    }
  }
}

impl KvIdentity for StaleReadClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for StaleReadClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    let hit = self.armed.replace(false)
      && req
        .key_li
        .iter()
        .any(|key| key.as_slice() == self.probe.as_slice());
    if hit {
      return Ok(req.key_li.iter().map(|_| None).collect());
    }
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

  fn uses_encoded_plan(&self) -> bool {
    self.inner.uses_encoded_plan()
  }
}

impl KvTxnRpc for StaleReadClient {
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

fn database_meta(db_id: DatabaseId) -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: FIRST_USER_OID,
    db_id,
    owner_role_id: RoleId::new(1),
    name: "app".into(),
    datlocale: "C".into(),
    datlocprovider: 'c',
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    timeout_ceiling: TimeoutCeiling::default(),
    max_conn: 0,
    is_template: false,
    allow_connections: true,
  }
}

fn public_schema(tenant_id: TenantId, db_id: DatabaseId) -> MetaObject {
  MetaObject {
    tenant_id,
    db_id,
    schema_id: SchemaId::new(1),
    object_id: 1,
    name: "public".into(),
    pg_oid: 0,
    version: 1,
    payload: Vec::new(),
  }
}

fn table_meta(tenant_id: TenantId, db_id: DatabaseId) -> TableMeta {
  TableMeta {
    tenant_id,
    db_id,
    schema_id: SchemaId::new(1),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: FIRST_USER_PHYS_TABLE_ID,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    identity_col: Some(ColId::new(1)),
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

#[test]
fn tail_sweep_stops_when_the_database_reappears() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let armed = Rc::new(Cell::new(false));
    let tenant_id = TenantId::new(1);
    let db_id = DatabaseId::new(2);
    let client = StaleReadClient {
      inner: MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?),
      armed: Rc::clone(&armed),
      probe: db_key(tenant_id.get(), db_id.get()),
    };
    let catalog = Catalog::new(client)?;
    let budget = TimeoutBudget::empty();
    catalog
      .register_database(tenant_id, &database_meta(db_id), None, budget)
      .await?;
    catalog
      .register_schema(&public_schema(tenant_id, db_id), budget)
      .await?;
    catalog
      .register_table_with_ext(
        &table_meta(tenant_id, db_id),
        1,
        &TableExtList::default(),
        budget,
      )
      .await?;

    // The delete observes the row as absent while the recreated generation is
    // already committed, exactly like a read taken before the recreate commit.
    armed.set(true);
    let drop_ts = catalog.delete_database_ts(tenant_id, db_id, budget).await?;
    assert!(
      !armed.get(),
      "the delete must have performed the stale read"
    );
    assert!(drop_ts.get() > 0);

    assert!(
      catalog
        .get_database(tenant_id, db_id, budget)
        .await?
        .is_some(),
      "recreated database row must survive the tail of the previous delete"
    );
    assert_eq!(
      catalog
        .list_schema_li(tenant_id, db_id, budget)
        .await?
        .len(),
      1,
      "recreated public schema must not be swept"
    );
    assert_eq!(
      catalog
        .list_table_with_ext_li(tenant_id, db_id, budget)
        .await?
        .len(),
      1,
      "recreated table must not be swept"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
